/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Cross-platform Node file endpoint backend.
 *
 * This module owns file bytes only: identity still comes from the worker. A sink
 * never touches its target at open; it writes a unique same-directory partial and
 * publishes it atomically at commit. A cancel or a failed commit leaves that
 * partial in place and reports the exact proved byte count.
 */

import { randomBytes } from 'node:crypto';
import {
  link,
  open as openFile,
  rename,
  stat as statPath,
  unlink,
} from 'node:fs/promises';
import { performance } from 'node:perf_hooks';
import path from 'node:path';

import type {
  FileCleanupObservation,
  FileEndpointBackend,
  FileEndpointCapabilities,
  FileHandleIdentity,
  FileReadOutcome,
  FileSinkCommit,
  FileSinkHandle,
  FileSourceHandle,
} from './endpoint-contract.js';
import type { WriteOutcome } from './process-contract.js';
import type { ExactU64, OperationError } from './types.js';

/** The narrow slice of a Node file handle this backend uses. */
export interface NodeFileHandle {
  read(
    buffer: Uint8Array,
    offset: number,
    length: number,
    position: number,
  ): Promise<{ bytesRead: number }>;
  write(
    buffer: Uint8Array,
    offset: number,
    length: number,
    position: number,
  ): Promise<{ bytesWritten: number }>;
  stat(options: { bigint: true }): Promise<{ dev: bigint; ino: bigint }>;
  close(): Promise<void>;
}

export interface NodeFileBackendOptions {
  /** Monotonic clock on the same scale as `deadlineNativeMs`. */
  readonly nowMs?: () => number;
  /** Internal publication seams; production uses `node:fs/promises`. */
  readonly renameFile?: (from: string, to: string) => Promise<void>;
  readonly linkFile?: (from: string, to: string) => Promise<void>;
  readonly unlinkFile?: (path: string) => Promise<void>;
  /** Internal open seam; production uses `node:fs/promises`. */
  readonly openHandle?: (
    path: string,
    flags: string,
  ) => Promise<NodeFileHandle>;
  /** Internal token seam so partial names stay dynamic and collision-safe. */
  readonly randomToken?: () => string;
  /** Internal stat seam; production uses stat(2) with bigint identity. */
  readonly statFile?: (path: string) => Promise<{ dev: bigint; ino: bigint }>;
}

type Settled<T> =
  | { readonly kind: 'done'; readonly value: T }
  | { readonly kind: 'error'; readonly error: unknown }
  | { readonly kind: 'timeout' }
  | { readonly kind: 'aborted' };

const MAX_PARTIAL_ATTEMPTS = 8;

function fileError(
  code: OperationError['code'],
  phase: OperationError['phase'],
  message: string,
  extra: Partial<OperationError> = {},
): OperationError {
  return { code, phase, message, retryable: false, ...extra };
}

function fsError(
  error: unknown,
  phase: OperationError['phase'],
  what: string,
): OperationError {
  const code = (error as NodeJS.ErrnoException | undefined)?.code;
  const common = { certainty: 'proved' as const };
  switch (code) {
    case 'ENOENT':
    case 'ENOTDIR':
      return fileError(
        'FILE_NOT_FOUND',
        phase,
        `${what}: the path does not exist`,
        common,
      );
    case 'EEXIST':
      return fileError(
        'FILE_EXISTS',
        phase,
        `${what}: the destination already exists`,
        common,
      );
    case 'EACCES':
    case 'EPERM':
      return fileError(
        'FILE_PERMISSION',
        phase,
        `${what}: the path cannot be accessed`,
        common,
      );
    case 'ENOSPC':
    case 'EDQUOT':
      return fileError(
        'DISK_FULL',
        phase,
        `${what}: the destination volume is full`,
        common,
      );
    case 'EISDIR':
      return fileError(
        'FILE_PERMISSION',
        phase,
        `${what}: the path is a directory`,
        common,
      );
    case 'EINVAL':
    case 'ENAMETOOLONG':
      return fileError(
        'ARGUMENT_INVALID',
        phase,
        `${what}: the path is not usable`,
        common,
      );
    default:
      return fileError(
        'INTERNAL',
        phase,
        `${what}: ${error instanceof Error ? error.message : String(error)}`,
        { certainty: 'uncertain' },
      );
  }
}

function deadlineError(phase: OperationError['phase']): OperationError {
  return fileError(
    'DEADLINE_EXPIRED',
    phase,
    'the deadline elapsed before the operation finished',
    {
      certainty: 'uncertain',
    },
  );
}

function abortError(phase: OperationError['phase']): OperationError {
  return fileError('SESSION_RESET', phase, 'the endpoint was revoked', {
    certainty: 'proved',
  });
}

function settleWithin<T>(
  promise: Promise<T>,
  deadlineNativeMs: number,
  signal: AbortSignal,
  nowMs: () => number,
): Promise<Settled<T>> {
  return new Promise((resolve) => {
    let settled = false;
    let timer: ReturnType<typeof setTimeout> | null = null;
    function finish(result: Settled<T>): void {
      if (settled) return;
      settled = true;
      if (timer !== null) clearTimeout(timer);
      signal.removeEventListener('abort', onAbort);
      resolve(result);
    }
    function onAbort(): void {
      finish({ kind: 'aborted' });
    }
    // Attach before any early return: an abandoned open or write must never
    // become an unhandled rejection.
    promise.then(
      (value) => finish({ kind: 'done', value }),
      (error) => finish({ kind: 'error', error }),
    );
    if (signal.aborted) {
      finish({ kind: 'aborted' });
      return;
    }
    const remaining = deadlineNativeMs - nowMs();
    if (Number.isNaN(remaining) || remaining <= 0) {
      finish({ kind: 'timeout' });
      return;
    }
    if (remaining !== Number.POSITIVE_INFINITY) {
      timer = setTimeout(() => finish({ kind: 'timeout' }), remaining);
      (timer as { unref?: () => void }).unref?.();
    }
    signal.addEventListener('abort', onAbort, { once: true });
  });
}

function precheck(
  deadlineNativeMs: number,
  signal: AbortSignal,
  nowMs: () => number,
  phase: OperationError['phase'],
): OperationError | null {
  if (signal.aborted) return abortError(phase);
  if (Number.isNaN(deadlineNativeMs)) return deadlineError(phase);
  if (
    deadlineNativeMs !== Number.POSITIVE_INFINITY &&
    nowMs() >= deadlineNativeMs
  ) {
    return deadlineError(phase);
  }
  return null;
}

function exactOffset(value: number): boolean {
  return Number.isSafeInteger(value) && value >= 0;
}

/**
 * A path reaches the OS as bytes. An unpaired UTF-16 surrogate cannot be
 * encoded back to the same name, so it has no lossless native token.
 */
function isLosslessPathName(value: string): boolean {
  for (let index = 0; index < value.length; index += 1) {
    const unit = value.charCodeAt(index);
    if (unit >= 0xd800 && unit <= 0xdbff) {
      const next = value.charCodeAt(index + 1);
      if (!(next >= 0xdc00 && next <= 0xdfff)) return false;
      index += 1;
    } else if (unit >= 0xdc00 && unit <= 0xdfff) {
      return false;
    }
  }
  return true;
}

function resolveTarget(cwd: string, target: string): string {
  if (typeof cwd !== 'string' || cwd.length === 0) {
    throw fileError(
      'ARGUMENT_INVALID',
      'admission',
      'the captured cwd is missing',
    );
  }
  if (
    typeof target !== 'string' ||
    target.length === 0 ||
    target.includes('\0')
  ) {
    throw fileError(
      'ARGUMENT_INVALID',
      'admission',
      'the path is empty or contains NUL',
    );
  }
  if (!isLosslessPathName(target)) {
    throw fileError(
      'PATH_UNSUPPORTED_NAME',
      'admission',
      'the path contains an unpaired surrogate and cannot be represented losslessly',
    );
  }
  return path.resolve(cwd, target);
}

function identityFromStats(stats: {
  dev: bigint;
  ino: bigint;
}): FileHandleIdentity {
  if (stats.ino === 0n) {
    return { kind: 'unknown' };
  }
  if (process.platform === 'win32') {
    return {
      kind: 'windows',
      volumeSerial: stats.dev.toString(),
      fileId: stats.ino.toString(),
    };
  }
  return {
    kind: 'posix',
    device: stats.dev.toString(),
    inode: stats.ino.toString(),
  };
}

async function readIdentity(
  handle: NodeFileHandle,
  deadlineNativeMs: number,
  signal: AbortSignal,
  nowMs: () => number,
): Promise<{ identity: FileHandleIdentity; expired: boolean }> {
  const settled = await settleWithin(
    handle.stat({ bigint: true }),
    deadlineNativeMs,
    signal,
    nowMs,
  );
  if (settled.kind !== 'done') {
    // The deadline or revocation interrupted the observation: the open must not
    // be reported ready even if the clock sample has not advanced.
    return { identity: { kind: 'unknown' }, expired: true };
  }
  return { identity: identityFromStats(settled.value), expired: false };
}

interface PendingOpen {
  readonly endpointId: string;
  readonly path: string;
  readonly partialPath: string | null;
  readonly opening: Promise<NodeFileHandle>;
  handle: NodeFileHandle | null;
  closing: Promise<void> | null;
}

const NEVER_ABORTED = new AbortController().signal;
const LATE_CLEANUP_MS = 5_000;

function withPendingDetails(
  error: OperationError,
  endpointId: string,
  partialPath: string | null,
): OperationError {
  error.endpointId = endpointId;
  if (partialPath !== null) {
    error.message = `${error.message}; retained partial ${partialPath}`;
  }
  return error;
}

function abortOrDeadline(
  signal: AbortSignal,
  deadlineNativeMs: number,
  nowMs: () => number,
): OperationError {
  return signal.aborted || nowMs() >= deadlineNativeMs
    ? abortError('admission')
    : deadlineError('admission');
}

export class NodeFileEndpointBackend implements FileEndpointBackend {
  private readonly nowMs: () => number;
  private readonly openHandle: (
    path: string,
    flags: string,
  ) => Promise<NodeFileHandle>;
  private readonly randomToken: () => string;
  private readonly publishFs: {
    readonly rename: (from: string, to: string) => Promise<void>;
    readonly link: (from: string, to: string) => Promise<void>;
    readonly unlink: (path: string) => Promise<void>;
  };
  private readonly statFile: (
    path: string,
  ) => Promise<{ dev: bigint; ino: bigint }>;
  private readonly pendingOpens = new Map<string, PendingOpen>();

  constructor(options: NodeFileBackendOptions = {}) {
    this.nowMs = options.nowMs ?? (() => performance.now());
    this.openHandle =
      options.openHandle ??
      (async (target, flags) =>
        (await openFile(target, flags)) as unknown as NodeFileHandle);
    this.randomToken =
      options.randomToken ?? (() => randomBytes(8).toString('hex'));
    this.publishFs = {
      rename: options.renameFile ?? rename,
      link: options.linkFile ?? link,
      unlink: options.unlinkFile ?? unlink,
    };
    this.statFile =
      options.statFile ??
      (async (target) => {
        const stats = await statPath(target, { bigint: true });
        return { dev: stats.dev, ino: stats.ino };
      });
  }

  capabilities(): FileEndpointCapabilities {
    return { fileSource: true, fileSink: true, detail: null };
  }

  async targetIdentity(input: {
    readonly cwd: string;
    readonly path: string;
    readonly deadlineNativeMs: number;
    readonly signal: AbortSignal;
  }): Promise<FileHandleIdentity | null> {
    const target = resolveTarget(input.cwd, input.path);
    const stopped = precheck(
      input.deadlineNativeMs,
      input.signal,
      this.nowMs,
      'admission',
    );
    if (stopped !== null) throw stopped;
    const probing = this.statFile(target);
    const settled = await settleWithin(
      probing,
      input.deadlineNativeMs,
      input.signal,
      this.nowMs,
    );
    if (settled.kind === 'error') {
      const code = (settled.error as NodeJS.ErrnoException).code;
      if (code === 'ENOENT' || code === 'ENOTDIR') return null;
      throw fsError(settled.error, 'admission', 'inspect target identity');
    }
    if (settled.kind !== 'done') {
      throw abortOrDeadline(input.signal, input.deadlineNativeMs, this.nowMs);
    }
    return identityFromStats(settled.value);
  }

  async openSource(input: {
    readonly cwd: string;
    readonly path: string;
    readonly endpointId?: string;
    readonly deadlineNativeMs: number;
    readonly signal: AbortSignal;
  }): Promise<FileSourceHandle> {
    const target = resolveTarget(input.cwd, input.path);
    const stopped = precheck(
      input.deadlineNativeMs,
      input.signal,
      this.nowMs,
      'admission',
    );
    if (stopped !== null) throw stopped;
    const endpointId = input.endpointId ?? target;
    const opened = await this.openWithin(
      target,
      'r',
      input.deadlineNativeMs,
      input.signal,
    );
    if (opened.kind === 'pending') {
      this.trackPendingOpen(endpointId, target, null, opened.opening);
      throw withPendingDetails(
        abortOrDeadline(input.signal, input.deadlineNativeMs, this.nowMs),
        endpointId,
        null,
      );
    }
    const observed = await readIdentity(
      opened.handle,
      input.deadlineNativeMs,
      input.signal,
      this.nowMs,
    );
    const exhausted = observed.expired
      ? abortOrDeadline(input.signal, input.deadlineNativeMs, this.nowMs)
      : precheck(input.deadlineNativeMs, input.signal, this.nowMs, 'admission');
    if (exhausted !== null) {
      this.trackPendingOpen(
        endpointId,
        target,
        null,
        Promise.resolve(opened.handle),
      );
      throw withPendingDetails(exhausted, endpointId, null);
    }
    this.pendingOpens.delete(endpointId);
    return new NodeSourceHandle(
      target,
      opened.handle,
      observed.identity,
      this.nowMs,
    );
  }

  async openSink(input: {
    readonly cwd: string;
    readonly path: string;
    readonly endpointId?: string;
    readonly overwrite: boolean;
    readonly deadlineNativeMs: number;
    readonly signal: AbortSignal;
    readonly onWriteProgress?: (facts: {
      readonly writtenBytes: ExactU64;
      readonly discardedBytes: ExactU64;
    }) => void;
  }): Promise<FileSinkHandle> {
    const target = resolveTarget(input.cwd, input.path);
    const stopped = precheck(
      input.deadlineNativeMs,
      input.signal,
      this.nowMs,
      'admission',
    );
    if (stopped !== null) throw stopped;
    const endpointId = input.endpointId ?? target;

    if (!input.overwrite) {
      const probing = this.statFile(target);
      const settled = await settleWithin(
        probing,
        input.deadlineNativeMs,
        input.signal,
        this.nowMs,
      );
      if (settled.kind === 'error') {
        if ((settled.error as NodeJS.ErrnoException).code !== 'ENOENT') {
          throw fsError(settled.error, 'admission', 'inspect sink target');
        }
      } else if (settled.kind !== 'done') {
        // Refuse before any partial exists.
        throw withPendingDetails(
          abortOrDeadline(input.signal, input.deadlineNativeMs, this.nowMs),
          endpointId,
          null,
        );
      } else {
        throw fileError(
          'FILE_EXISTS',
          'admission',
          'the destination exists and overwrite was not requested',
          { certainty: 'proved' },
        );
      }
    }

    let partialPath: string | null = null;
    let opened: NodeFileHandle | null = null;
    for (
      let attempt = 0;
      attempt < MAX_PARTIAL_ATTEMPTS && opened === null;
      attempt += 1
    ) {
      const candidate = partialPathFor(target, this.randomToken());
      try {
        const attemptResult = await this.openWithin(
          candidate,
          'wx',
          input.deadlineNativeMs,
          input.signal,
        );
        if (attemptResult.kind === 'pending') {
          this.trackPendingOpen(
            endpointId,
            target,
            candidate,
            attemptResult.opening,
          );
          throw withPendingDetails(
            abortOrDeadline(input.signal, input.deadlineNativeMs, this.nowMs),
            endpointId,
            candidate,
          );
        }
        opened = attemptResult.handle;
        partialPath = candidate;
      } catch (error) {
        if ((error as OperationError).code === 'FILE_EXISTS') continue;
        throw error;
      }
    }
    if (opened === null || partialPath === null) {
      throw fileError(
        'FILE_EXISTS',
        'admission',
        'a unique partial file could not be created',
        { certainty: 'proved' },
      );
    }
    const observed = await readIdentity(
      opened,
      input.deadlineNativeMs,
      input.signal,
      this.nowMs,
    );
    const exhausted = observed.expired
      ? abortOrDeadline(input.signal, input.deadlineNativeMs, this.nowMs)
      : precheck(input.deadlineNativeMs, input.signal, this.nowMs, 'admission');
    if (exhausted !== null) {
      this.trackPendingOpen(
        endpointId,
        target,
        partialPath,
        Promise.resolve(opened),
      );
      throw withPendingDetails(exhausted, endpointId, partialPath);
    }
    this.pendingOpens.delete(endpointId);
    return new NodeSinkHandle(
      target,
      partialPath,
      opened,
      observed.identity,
      input.overwrite,
      input.onWriteProgress,
      this.nowMs,
      this.publishFs,
    );
  }

  /**
   * Bounded observation of a file handle whose open outlived its caller's
   * deadline. The endpoint stays counted until the late handle is closed or the
   * observation proves it is still open.
   */
  async cleanupOpen(input: {
    readonly endpointId: string;
    readonly deadlineNativeMs: number;
  }): Promise<FileCleanupObservation> {
    const entry = this.pendingOpens.get(input.endpointId);
    if (entry === undefined) {
      return { complete: true, certainty: 'proved', pending: [] };
    }
    if (entry.handle === null) {
      const settled = await settleWithin(
        entry.opening,
        input.deadlineNativeMs,
        NEVER_ABORTED,
        this.nowMs,
      );
      if (settled.kind === 'timeout') {
        return {
          complete: false,
          certainty: 'uncertain',
          pending: ['open:' + input.endpointId],
        };
      }
      const current = this.pendingOpens.get(input.endpointId);
      if (current === undefined) {
        return { complete: true, certainty: 'proved', pending: [] };
      }
      if (current.handle === null) {
        // The open settled without a handle; the late handler already removed
        // the entry, but a late failure is still a proved release.
        this.pendingOpens.delete(input.endpointId);
        return { complete: true, certainty: 'proved', pending: [] };
      }
      return this.closePendingEntry(current, input.deadlineNativeMs);
    }
    return this.closePendingEntry(entry, input.deadlineNativeMs);
  }

  /** Diagnostic only: the path and retained partial of a pending open. */
  pendingOpen(
    endpointId: string,
  ): { path: string; partialPath: string | null } | null {
    const entry = this.pendingOpens.get(endpointId);
    return entry === undefined
      ? null
      : { path: entry.path, partialPath: entry.partialPath };
  }

  private trackPendingOpen(
    endpointId: string,
    target: string,
    partialPath: string | null,
    opening: Promise<NodeFileHandle>,
  ): void {
    const entry: PendingOpen = {
      endpointId,
      path: target,
      partialPath,
      opening,
      handle: null,
      closing: null,
    };
    this.pendingOpens.set(endpointId, entry);
    void opening.then(
      (handle) => {
        entry.handle = handle;
        void this.autoClosePending(endpointId);
      },
      () => {
        if (this.pendingOpens.get(endpointId) === entry) {
          this.pendingOpens.delete(endpointId);
        }
      },
    );
  }

  private async autoClosePending(endpointId: string): Promise<void> {
    const entry = this.pendingOpens.get(endpointId);
    if (entry === undefined || entry.handle === null) return;
    await this.closePendingEntry(entry, this.nowMs() + LATE_CLEANUP_MS);
  }

  private async closePendingEntry(
    entry: PendingOpen,
    deadlineNativeMs: number,
  ): Promise<FileCleanupObservation> {
    const pendingKey = 'open:' + entry.endpointId;
    if (entry.handle === null) {
      return { complete: false, certainty: 'uncertain', pending: [pendingKey] };
    }
    let closing = entry.closing;
    if (closing === null) {
      closing = entry.handle.close();
      entry.closing = closing;
      void closing.then(
        () => {
          if (this.pendingOpens.get(entry.endpointId) === entry) {
            this.pendingOpens.delete(entry.endpointId);
          }
        },
        () => {
          entry.closing = null;
        },
      );
    }
    const settled = await settleWithin(
      closing,
      deadlineNativeMs,
      NEVER_ABORTED,
      this.nowMs,
    );
    if (settled.kind === 'done') {
      this.pendingOpens.delete(entry.endpointId);
      return { complete: true, certainty: 'proved', pending: [] };
    }
    if (settled.kind === 'error') {
      entry.closing = null;
    }
    return { complete: false, certainty: 'uncertain', pending: [pendingKey] };
  }

  private async openWithin(
    target: string,
    flags: string,
    deadlineNativeMs: number,
    signal: AbortSignal,
  ): Promise<
    | { readonly kind: 'opened'; readonly handle: NodeFileHandle }
    | { readonly kind: 'pending'; readonly opening: Promise<NodeFileHandle> }
  > {
    const opening = this.openHandle(target, flags);
    const settled = await settleWithin(
      opening,
      deadlineNativeMs,
      signal,
      this.nowMs,
    );
    if (settled.kind === 'error') {
      throw fsError(settled.error, 'admission', 'open endpoint file');
    }
    if (settled.kind === 'done') {
      return { kind: 'opened', handle: settled.value };
    }
    return { kind: 'pending', opening };
  }
}

function partialPathFor(target: string, token: string): string {
  const directory = path.dirname(target);
  const base = path.basename(target);
  return path.join(directory, `.${base}.${token}.partial`);
}

class NodeSourceHandle implements FileSourceHandle {
  private closed = false;
  private closeRequested = false;
  private closing: Promise<void> | null = null;
  /** Every OS read still owned by this handle; never overwritten by a retry. */
  private readonly pendingReads = new Set<Promise<unknown>>();

  constructor(
    readonly path: string,
    private readonly handle: NodeFileHandle,
    readonly identity: FileHandleIdentity,
    private readonly nowMs: () => number,
  ) {}

  async read(input: {
    readonly cursor: ExactU64;
    readonly maxBytes: number;
    readonly deadlineNativeMs: number;
    readonly signal: AbortSignal;
  }): Promise<FileReadOutcome> {
    if (this.closed || this.closeRequested) {
      throw fileError('OPERATION_TERMINAL', 'read', 'the source is closed');
    }
    if (!exactOffset(input.cursor)) {
      throw fileError(
        'ARGUMENT_INVALID',
        'read',
        'the cursor is not an exact non-negative integer',
      );
    }
    if (!Number.isSafeInteger(input.maxBytes) || input.maxBytes <= 0) {
      throw fileError(
        'ARGUMENT_INVALID',
        'read',
        'maxBytes must be a positive exact integer',
      );
    }
    const stopped = precheck(
      input.deadlineNativeMs,
      input.signal,
      this.nowMs,
      'read',
    );
    if (stopped !== null) throw stopped;

    // One OS read at a time. A timed-out read stays owned; a retry waits for it
    // instead of starting a second read and losing the first promise.
    while (this.pendingReads.size > 0) {
      const prior = [...this.pendingReads];
      const settled = await settleWithin(
        Promise.allSettled(prior),
        input.deadlineNativeMs,
        input.signal,
        this.nowMs,
      );
      if (settled.kind !== 'done') {
        throw settled.kind === 'aborted'
          ? abortError('read')
          : deadlineError('read');
      }
    }
    if (this.closeRequested) {
      throw fileError('OPERATION_TERMINAL', 'read', 'the source is closing');
    }

    const buffer = new Uint8Array(input.maxBytes);
    const reading = this.handle.read(buffer, 0, input.maxBytes, input.cursor);
    this.pendingReads.add(reading);
    const clear = () => {
      this.pendingReads.delete(reading);
    };
    void reading.then(clear, clear);
    const settled = await settleWithin(
      reading,
      input.deadlineNativeMs,
      input.signal,
      this.nowMs,
    );
    if (settled.kind === 'error') {
      throw fsError(settled.error, 'read', 'read source');
    }
    if (settled.kind !== 'done') {
      void reading.then(
        () => undefined,
        () => undefined,
      );
      throw settled.kind === 'aborted'
        ? abortError('read')
        : deadlineError('read');
    }
    return {
      bytes: buffer.subarray(0, settled.value.bytesRead),
      eof: settled.value.bytesRead === 0,
    };
  }

  async settleIo(input: {
    readonly deadlineNativeMs: number;
  }): Promise<FileCleanupObservation> {
    const pending = [...this.pendingReads];
    if (pending.length === 0) {
      return { complete: true, certainty: 'proved', pending: [] };
    }
    const settled = await settleWithin(
      Promise.allSettled(pending),
      input.deadlineNativeMs,
      NEVER_ABORTED,
      this.nowMs,
    );
    if (settled.kind === 'done' && this.pendingReads.size === 0) {
      return { complete: true, certainty: 'proved', pending: [] };
    }
    // Never clear a read that arrived after this observation started.
    return {
      complete: false,
      certainty: 'uncertain',
      pending: ['source:' + this.path],
    };
  }

  async close(input: {
    readonly deadlineNativeMs: number;
    readonly signal: AbortSignal;
  }): Promise<FileCleanupObservation> {
    this.closeRequested = true;
    // Outstanding reads stay owned; the handle is not closed under them.
    const reads = await this.settleIo({
      deadlineNativeMs: input.deadlineNativeMs,
    });
    if (!reads.complete) return reads;
    return closeHandle(
      this.handle,
      () => this.closed,
      (closed) => {
        this.closed = closed;
      },
      () => this.closing,
      (closing) => {
        this.closing = closing;
      },
      input.deadlineNativeMs,
      input.signal,
      this.nowMs,
      `source:${this.path}`,
      'close',
    );
  }
}

class NodeSinkHandle implements FileSinkHandle {
  private writtenProved = 0;
  private inflight: Promise<{ bytesWritten: number }> | null = null;
  private phase:
    | 'open'
    | 'committing'
    | 'publishing'
    | 'committed'
    | 'cancelled' = 'open';
  private commitPromise: Promise<FileSinkCommit> | null = null;
  /** Retained once publication starts; never replaced by a second publish. */
  private publication: Promise<void> | null = null;
  private publicationError: OperationError | null = null;
  private publicationPartialPath: string | null = null;
  private closed = false;
  private closing: Promise<void> | null = null;

  constructor(
    readonly path: string,
    readonly partialPath: string,
    private readonly handle: NodeFileHandle,
    readonly identity: FileHandleIdentity,
    private readonly overwrite: boolean,
    private readonly onWriteProgress:
      | ((facts: {
          readonly writtenBytes: ExactU64;
          readonly discardedBytes: ExactU64;
        }) => void)
      | undefined,
    private readonly nowMs: () => number,
    private readonly fsOps: {
      readonly rename: (from: string, to: string) => Promise<void>;
      readonly link: (from: string, to: string) => Promise<void>;
      readonly unlink: (path: string) => Promise<void>;
    },
  ) {}

  async write(input: {
    readonly offset: ExactU64;
    readonly bytes: Uint8Array;
    readonly deadlineNativeMs: number;
    readonly signal: AbortSignal;
  }): Promise<WriteOutcome> {
    if (this.phase !== 'open' || this.closed) {
      return rejectedWrite(
        this.writtenProved,
        fileError(
          'OPERATION_TERMINAL',
          'write',
          'the sink is no longer writable',
          {
            certainty: 'proved',
          },
        ),
      );
    }
    if (!exactOffset(input.offset)) {
      return rejectedWrite(
        0,
        fileError(
          'ARGUMENT_INVALID',
          'write',
          'the offset is not an exact non-negative integer',
        ),
      );
    }
    if (input.bytes.byteLength === 0) {
      return rejectedWrite(
        this.writtenProved,
        fileError('ARGUMENT_INVALID', 'write', 'a write must be non-empty'),
      );
    }
    if (this.inflight !== null) {
      return rejectedWrite(
        this.writtenProved,
        fileError('INTERNAL', 'write', 'a previous write is still settling', {
          certainty: 'uncertain',
        }),
      );
    }
    const stopped = precheck(
      input.deadlineNativeMs,
      input.signal,
      this.nowMs,
      'write',
    );
    if (stopped !== null) {
      return rejectedWrite(this.writtenProved, {
        ...stopped,
        certainty: 'proved',
      });
    }

    const pending = this.handle.write(
      input.bytes,
      0,
      input.bytes.byteLength,
      input.offset,
    );
    const tracked = pending.then((result) => {
      this.writtenProved += result.bytesWritten;
      return result;
    });
    this.inflight = tracked;
    const clear = () => {
      if (this.inflight === tracked) this.inflight = null;
    };
    void tracked.then(clear, clear);
    const settled = await settleWithin(
      tracked,
      input.deadlineNativeMs,
      input.signal,
      this.nowMs,
    );
    if (settled.kind === 'error') {
      return rejectedWrite(this.writtenProved, {
        ...fsError(settled.error, 'write', 'write sink'),
        certainty: 'uncertain',
      });
    }
    if (settled.kind !== 'done') {
      // The OS write may still land; report the late proved count and never
      // replay this chunk on the caller's behalf.
      void tracked.then(
        () => {
          this.onWriteProgress?.({
            writtenBytes: this.writtenProved,
            discardedBytes: 0,
          });
        },
        () => undefined,
      );
      return rejectedWrite(
        this.writtenProved,
        settled.kind === 'aborted'
          ? abortError('write')
          : deadlineError('write'),
      );
    }
    if (settled.value.bytesWritten === 0) {
      return rejectedWrite(
        this.writtenProved,
        fileError(
          'INTERNAL',
          'write',
          'the OS proved no bytes for a non-empty write',
          {
            certainty: 'uncertain',
          },
        ),
      );
    }
    return {
      kind: 'accepted',
      acceptedBytes: settled.value.bytesWritten,
      writtenBytes: this.writtenProved,
      nextOffset: input.offset + settled.value.bytesWritten,
      continued: false,
    };
  }

  commit(input: {
    readonly deadlineNativeMs: number;
    readonly signal: AbortSignal;
  }): Promise<FileSinkCommit> {
    if (this.phase === 'committed') {
      return Promise.resolve(this.commitSuccessWithPartial());
    }
    if (this.phase === 'cancelled') {
      return Promise.resolve(this.commitCancelled());
    }
    // Once publication has started it is never re-issued; a caller only waits
    // on the retained attempt within its own deadline.
    if (this.publication !== null || this.phase === 'publishing') {
      return this.awaitPublication(input.deadlineNativeMs);
    }
    if (this.commitPromise !== null) {
      // A later caller observes the retained commit within its own deadline;
      // it must not inherit the first caller's longer one.
      return this.observeCommit(this.commitPromise, input.deadlineNativeMs);
    }
    this.phase = 'committing';
    const run = this.doCommit(input).then(
      (result) => {
        this.commitPromise = null;
        if (result.committed) {
          this.phase = 'committed';
        } else if (this.phase === 'committing') {
          this.phase = 'open';
        }
        return result;
      },
      (error) => {
        this.commitPromise = null;
        if (this.phase === 'committing') {
          this.phase = 'open';
        }
        throw error;
      },
    );
    this.commitPromise = run;
    return run;
  }

  async cancel(input: {
    readonly deadlineNativeMs: number;
    readonly signal: AbortSignal;
  }): Promise<FileSinkCommit> {
    if (this.phase === 'committed') return this.commitSuccessWithPartial();
    if (this.publication !== null || this.phase === 'publishing') {
      // A publication that already started is bounded, never awaited forever.
      return this.awaitPublication(input.deadlineNativeMs);
    }
    if (this.phase === 'cancelled') {
      if (this.closed) {
        return {
          committed: false,
          bytes: this.writtenProved,
          partialPath: this.partialPath,
          certainty: 'proved',
          error: null,
        };
      }
      const retried = await this.closeHandleWithin(
        input.deadlineNativeMs,
        input.signal,
      );
      return {
        committed: false,
        bytes: this.writtenProved,
        partialPath: this.partialPath,
        certainty: retried.certainty,
        error: retried.error,
      };
    }
    // First decision: cancellation latches synchronously before any await, so a
    // commit already waiting for a write or close observes it before publishing.
    this.phase = 'cancelled';
    const stopped = precheck(
      input.deadlineNativeMs,
      input.signal,
      this.nowMs,
      'close',
    );
    const settledWrite = await this.settleInflight(
      input.deadlineNativeMs,
      input.signal,
    );
    if (settledWrite !== null) {
      return {
        committed: false,
        bytes: this.writtenProved,
        partialPath: this.partialPath,
        certainty: 'uncertain',
        error: settledWrite,
      };
    }
    const closed = this.closed
      ? { complete: true, certainty: 'proved' as const, error: null }
      : await this.closeHandleWithin(input.deadlineNativeMs, input.signal);
    return {
      committed: false,
      bytes: this.writtenProved,
      partialPath: this.partialPath,
      certainty: closed.certainty,
      error: stopped ?? closed.error,
    };
  }

  async settleIo(input: {
    readonly deadlineNativeMs: number;
  }): Promise<FileCleanupObservation> {
    const inflight = this.inflight;
    if (inflight === null) {
      return { complete: true, certainty: 'proved', pending: [] };
    }
    const settled = await settleWithin(
      inflight,
      input.deadlineNativeMs,
      NEVER_ABORTED,
      this.nowMs,
    );
    if (settled.kind === 'done' || settled.kind === 'error') {
      return { complete: true, certainty: 'proved', pending: [] };
    }
    return {
      complete: false,
      certainty: 'uncertain',
      pending: ['sink:' + this.partialPath],
    };
  }

  async close(input: {
    readonly deadlineNativeMs: number;
    readonly signal: AbortSignal;
  }): Promise<FileCleanupObservation> {
    if (this.publication !== null) {
      const published = await settleWithin(
        this.publication,
        input.deadlineNativeMs,
        NEVER_ABORTED,
        this.nowMs,
      );
      if (published.kind !== 'done' && published.kind !== 'error') {
        return {
          complete: false,
          certainty: 'uncertain',
          pending: ['sink:' + this.partialPath],
        };
      }
    }
    const inflight = this.inflight;
    if (inflight !== null) {
      const settled = await settleWithin(
        inflight,
        input.deadlineNativeMs,
        input.signal,
        this.nowMs,
      );
      if (settled.kind === 'timeout' || settled.kind === 'aborted') {
        return {
          complete: false,
          certainty: 'uncertain',
          pending: ['sink:' + this.partialPath],
        };
      }
    }
    return closeHandle(
      this.handle,
      () => this.closed,
      (closed) => {
        this.closed = closed;
      },
      () => this.closing,
      (closing) => {
        this.closing = closing;
      },
      input.deadlineNativeMs,
      input.signal,
      this.nowMs,
      'sink:' + this.partialPath,
      'cleanup',
    );
  }

  private cancelledNow(): boolean {
    return this.phase === 'cancelled';
  }

  private commitSuccess(): FileSinkCommit {
    return {
      committed: true,
      bytes: this.writtenProved,
      partialPath: null,
      certainty: 'proved',
      error: null,
    };
  }

  private commitCancelled(): FileSinkCommit {
    return {
      committed: false,
      bytes: this.writtenProved,
      partialPath: this.partialPath,
      certainty: 'proved',
      error: fileError(
        'OPERATION_TERMINAL',
        'close',
        'the sink was cancelled',
        {
          certainty: 'proved',
        },
      ),
    };
  }

  private commitRefusal(
    error: OperationError,
    certainty: 'proved' | 'uncertain',
  ): FileSinkCommit {
    return {
      committed: false,
      bytes: this.writtenProved,
      partialPath: this.partialPath,
      certainty,
      error,
    };
  }

  /** Bounded observation of an already-running commit attempt. */
  private async observeCommit(
    attempt: Promise<FileSinkCommit>,
    deadlineNativeMs: number,
  ): Promise<FileSinkCommit> {
    const settled = await settleWithin(
      attempt,
      deadlineNativeMs,
      NEVER_ABORTED,
      this.nowMs,
    );
    if (settled.kind === 'done') {
      return settled.value;
    }
    if (settled.kind === 'error') {
      throw settled.error;
    }
    // The first attempt still owns the outcome; this observer only reports its
    // own deadline and never starts or cancels work.
    return {
      committed: false,
      bytes: this.writtenProved,
      partialPath: this.partialPath,
      certainty: 'uncertain',
      error: deadlineError('close'),
    };
  }

  private async doCommit(input: {
    readonly deadlineNativeMs: number;
    readonly signal: AbortSignal;
  }): Promise<FileSinkCommit> {
    const stopped = precheck(
      input.deadlineNativeMs,
      input.signal,
      this.nowMs,
      'close',
    );
    if (stopped !== null) return this.commitRefusal(stopped, 'proved');
    if (this.phase === 'cancelled') return this.commitCancelled();
    const settledWrite = await this.settleInflight(
      input.deadlineNativeMs,
      input.signal,
    );
    if (settledWrite !== null)
      return this.commitRefusal(settledWrite, 'uncertain');
    if (this.cancelledNow()) return this.commitCancelled();
    if (!this.closed) {
      const closed = await this.closeHandleWithin(
        input.deadlineNativeMs,
        input.signal,
      );
      if (!closed.complete)
        return this.commitRefusal(closed.error, closed.certainty);
      if (this.cancelledNow()) return this.commitCancelled();
    }
    return this.publish(input.deadlineNativeMs, input.signal);
  }

  private async settleInflight(
    deadlineNativeMs: number,
    signal: AbortSignal,
  ): Promise<OperationError | null> {
    const inflight = this.inflight;
    if (inflight === null) return null;
    const settled = await settleWithin(
      inflight,
      deadlineNativeMs,
      signal,
      this.nowMs,
    );
    if (settled.kind === 'done') return null;
    if (settled.kind === 'error') {
      return fsError(settled.error, 'close', 'settle an outstanding write');
    }
    return settled.kind === 'aborted'
      ? abortError('close')
      : deadlineError('close');
  }

  private async closeHandleWithin(
    deadlineNativeMs: number,
    signal: AbortSignal,
  ): Promise<
    | {
        readonly complete: true;
        readonly certainty: 'proved';
        readonly error: null;
      }
    | {
        readonly complete: false;
        readonly certainty: 'proved' | 'uncertain';
        readonly error: OperationError;
      }
  > {
    if (this.closed)
      return { complete: true, certainty: 'proved', error: null };
    if (this.closing === null) {
      const closing = this.handle.close();
      this.closing = closing;
      void closing.then(
        () => {
          this.closed = true;
        },
        () => {
          this.closing = null;
        },
      );
    }
    const settled = await settleWithin(
      this.closing,
      deadlineNativeMs,
      signal,
      this.nowMs,
    );
    if (settled.kind === 'done') {
      this.closed = true;
      this.closing = null;
      return { complete: true, certainty: 'proved', error: null };
    }
    if (settled.kind === 'error') {
      this.closing = null;
      return {
        complete: false,
        certainty: 'uncertain',
        error: fsError(settled.error, 'close', 'close sink'),
      };
    }
    return {
      complete: false,
      certainty: 'uncertain',
      error:
        settled.kind === 'aborted'
          ? abortError('close')
          : deadlineError('close'),
    };
  }

  private async publish(
    deadlineNativeMs: number,
    signal: AbortSignal,
  ): Promise<FileSinkCommit> {
    if (this.cancelledNow()) return this.commitCancelled();
    const stopped = precheck(deadlineNativeMs, signal, this.nowMs, 'close');
    if (stopped !== null) return this.commitRefusal(stopped, 'proved');
    if (this.publication === null) {
      // No await between this point and the publish call: a cancel cannot
      // interleave once publication has started, and a second publish is
      // impossible because the retained promise is never replaced.
      this.phase = 'publishing';
      const attempt = this.runPublication();
      this.publication = attempt;
      void attempt.then(
        () => {
          this.publication = null;
          if (this.phase === 'publishing') this.phase = 'committed';
        },
        (error: unknown) => {
          this.publication = null;
          this.publicationError = this.mapPublishError(error);
          if (this.phase === 'publishing') this.phase = 'open';
        },
      );
    }
    return this.awaitPublication(deadlineNativeMs);
  }

  private runPublication(): Promise<void> {
    return (async () => {
      if (this.overwrite) {
        await this.fsOps.rename(this.partialPath, this.path);
        return;
      }
      await this.fsOps.link(this.partialPath, this.path);
      try {
        await this.fsOps.unlink(this.partialPath);
      } catch {
        // The target is published; the retained partial path is diagnostic.
        this.publicationPartialPath = this.partialPath;
      }
    })();
  }

  /** Retained publication is awaited within the caller deadline, never forever. */
  private async awaitPublication(
    deadlineNativeMs: number,
  ): Promise<FileSinkCommit> {
    const publication = this.publication;
    if (publication === null) {
      if (this.phase === 'committed') return this.commitSuccess();
      if (this.publicationError !== null) {
        return this.commitRefusal(
          this.publicationError,
          this.publicationError.code === 'FILE_EXISTS' ? 'proved' : 'uncertain',
        );
      }
      return this.commitRefusal(
        fileError('ENDPOINT_BROKEN', 'close', 'publication is not in flight', {
          certainty: 'uncertain',
        }),
        'uncertain',
      );
    }
    const settled = await settleWithin(
      publication,
      deadlineNativeMs,
      NEVER_ABORTED,
      this.nowMs,
    );
    if (settled.kind === 'done') {
      return this.commitSuccessWithPartial();
    }
    if (settled.kind === 'error') {
      const error = this.mapPublishError(settled.error);
      return this.commitRefusal(
        error,
        error.code === 'FILE_EXISTS' ? 'proved' : 'uncertain',
      );
    }
    // The attempt stays retained and its eventual fact is not lost.
    return {
      committed: false,
      bytes: this.writtenProved,
      partialPath: this.partialPath,
      certainty: 'uncertain',
      error: deadlineError('close'),
    };
  }

  private mapPublishError(error: unknown): OperationError {
    const code = (error as NodeJS.ErrnoException).code;
    if (code === 'EEXIST') {
      return fileError(
        'FILE_EXISTS',
        'close',
        'the destination exists and overwrite was not requested',
        { certainty: 'proved' },
      );
    }
    return fsError(error, 'close', 'publish sink');
  }

  private commitSuccessWithPartial(): FileSinkCommit {
    const success = this.commitSuccess();
    return this.publicationPartialPath === null
      ? success
      : { ...success, partialPath: this.publicationPartialPath };
  }
}

function rejectedWrite(
  writtenBytes: number,
  error: OperationError,
): WriteOutcome {
  return {
    kind: 'rejected',
    acceptedBytes: 0,
    writtenBytes,
    certainty: error.certainty === 'uncertain' ? 'uncertain' : 'proved',
    error,
  };
}

async function closeHandle(
  handle: NodeFileHandle,
  isClosed: () => boolean,
  setClosed: (closed: boolean) => void,
  getClosing: () => Promise<void> | null,
  setClosing: (closing: Promise<void> | null) => void,
  deadlineNativeMs: number,
  signal: AbortSignal,
  nowMs: () => number,
  pendingKey: string,
  phase: OperationError['phase'],
): Promise<FileCleanupObservation> {
  if (isClosed()) {
    return { complete: true, certainty: 'proved', pending: [] };
  }
  // Not issuing the close is a proven incomplete observation: the handle is
  // still open and stays with its owner.
  const stopped = precheck(deadlineNativeMs, signal, nowMs, phase);
  if (stopped !== null) {
    return { complete: false, certainty: 'proved', pending: [pendingKey] };
  }
  let closing = getClosing();
  if (closing === null) {
    closing = handle.close();
    setClosing(closing);
    void closing.then(
      () => setClosed(true),
      () => setClosing(null),
    );
  }
  const settled = await settleWithin(closing, deadlineNativeMs, signal, nowMs);
  if (settled.kind === 'done') {
    setClosed(true);
    setClosing(null);
    return { complete: true, certainty: 'proved', pending: [] };
  }
  return { complete: false, certainty: 'uncertain', pending: [pendingKey] };
}

export function createNodeFileEndpointBackend(
  options: NodeFileBackendOptions = {},
): NodeFileEndpointBackend {
  return new NodeFileEndpointBackend(options);
}
