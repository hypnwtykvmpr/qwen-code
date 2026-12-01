/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

import { execFile, spawn, type ChildProcess } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { StringDecoder } from 'node:string_decoder';
import { fileURLToPath } from 'node:url';
import { createDebugLogger } from './debug-log.js';
import { normalizePathEnvForWindows } from './win-path.js';
import { prepareNodeReplCell } from './cell-transform.js';
import {
  encodeFrame,
  FrameDecoder,
  type ExecResultMessage,
  type KernelToHostMessage,
  type NodeReplBindingKind,
  type NodeReplModuleRoot,
} from './protocol.js';
import type { NodeReplSecurityPolicy } from './security-policy.js';
import {
  encodedBytes,
  validateManagedIoRequest,
  type ManagedIoHostContext,
  type ManagedIoResult,
} from './io/kernel-io-contract.js';
import { desktopLeaseCoordinator } from './io/desktop-lease.js';
import { processTreeService } from './io/process-tree.js';
import type { ErrorCode, ResourceUsage, ToolResult } from './io/types.js';

const debugLogger = createDebugLogger('NODE_REPL');
const IS_WINDOWS = os.platform() === 'win32';
const WINDOWS_TASKKILL = process.env['SystemRoot']
  ? path.join(process.env['SystemRoot'], 'System32', 'taskkill.exe')
  : 'taskkill.exe';

const READY_TIMEOUT_MS = 15_000;
const ADD_ROOT_TIMEOUT_MS = 10_000;
const CANCEL_GRACE_MS = 5_000;
const TERMINATE_GRACE_MS = 2500;
const MAX_TIMER_DELAY_MS = 2 ** 31 - 1;
const MAX_RAW_TEXT_BYTES = 16 * 1024 * 1024;
const MAX_RAW_TEXT_EVENTS = 128 * 1024;
const MAX_RAW_IMAGES = 64;
const MAX_RAW_IMAGE_CHARS = 128 * 1024 * 1024;
// A real image MIME type is a few dozen chars; bound it so a malformed or
// forged frame cannot carry an unbounded string that bypasses the image byte
// budget and is later interpolated into (and tokenized within) a notice.
const MAX_IMAGE_MIME_CHARS = 255;
const CONSOLE_LEVELS = new Set(['log', 'info', 'warn', 'error', 'debug']);

export interface NodeReplTextEvent {
  type: 'text';
  kind: 'write' | 'console' | 'stdout' | 'stderr';
  level?: string;
  text: string;
}

export interface NodeReplImageEvent {
  type: 'image';
  data: string;
  mimeType: string;
  metadata?: string;
}

export type NodeReplOutputEvent = NodeReplTextEvent | NodeReplImageEvent;

/** Mirrors Node's routing: console.warn and console.error write to stderr. */
function isStderrOutput(
  kind: NodeReplTextEvent['kind'],
  level: string | undefined,
): boolean {
  if (kind === 'stderr') return true;
  return kind === 'console' && (level === 'warn' || level === 'error');
}

export type NodeReplExecStatus =
  | 'ok'
  | 'error'
  | 'cancelled'
  | 'timeout'
  | 'crashed';

export interface NodeReplExecOutcome {
  status: NodeReplExecStatus;
  events: NodeReplOutputEvent[];
  rawTextTruncated: boolean;
  imagesDropped: number;
  error?: {
    name: string;
    message: string;
    stack?: string;
    code?: string;
    details?: string;
  };
  stats: {
    durationMs: number;
    generation: number;
    pid: number | null;
    droppedStaleFrames: number;
    kernelReplaced: boolean;
    rawTextBytes: number;
    /** The stderr part of `rawTextBytes`; the rest is stdout. */
    stderrBytes: number;
    imageCount: number;
  };
}

/** Pure dispatcher decision used by the manager's ioRequest path. */
export function decideManagedIoDispatch(
  suffix: string,
  inFlight: number,
  pendingMax: number,
  lastSequence: number,
):
  | { readonly accept: true; readonly sequence: number }
  | {
      readonly accept: false;
      readonly code: 'CAPACITY_EXCEEDED' | 'PROTOCOL_VIOLATION';
      readonly message: string;
      readonly sequence: number;
    } {
  if (!/^[1-9][0-9]*$/.test(suffix)) {
    return {
      accept: false,
      code: 'PROTOCOL_VIOLATION',
      message: 'noncanonical callId sequence',
      sequence: lastSequence,
    };
  }
  const sequence = Number(suffix);
  if (!Number.isSafeInteger(sequence) || sequence <= lastSequence) {
    return {
      accept: false,
      code: 'PROTOCOL_VIOLATION',
      message: 'duplicate or replayed callId',
      sequence: lastSequence,
    };
  }
  if (inFlight >= pendingMax) {
    return {
      accept: false,
      code: 'CAPACITY_EXCEEDED',
      message: 'too many pending managed-I/O calls',
      sequence,
    };
  }
  return { accept: true, sequence };
}

/** Whole ioResult frame bound check used by the dispatcher. */
export function managedIoReplyFits(
  execId: string,
  callId: string,
  result: ToolResult<unknown>,
  limit: number,
): boolean {
  return encodedBytes({ type: 'ioResult', execId, callId, result }) <= limit;
}

export interface NodeReplExecRequest {
  code: string;
  timeoutMs: number;
  signal?: AbortSignal;
  /** Trusted host managed-I/O context for this cell. Omitted keeps the legacy kernel. */
  managedIo?: ManagedIoHostContext;
}

export interface KernelManagerOptions {
  preloadCua?: boolean;
  /** The owning session identity for desktop lease calls; absent for the legacy server. */
  desktopOwner?: () => { sessionId: string; generation: number };
  /** An explicit session snapshot; omitted preserves legacy host inheritance. */
  envBaseline?: NodeJS.ProcessEnv;
  cwd: string;
  homeDir: string;
  tmpRootDir: string;
  policy: NodeReplSecurityPolicy;
  readableRoots: string[];
}

/** Retired kernel ownership only; this is not a native containment guarantee. */
export interface KernelCleanupState {
  complete: boolean;
  certainty: 'proved' | 'uncertain';
  pendingProcessIds: number[];
}

interface InflightExec {
  execId: string;
  generation: number;
  pid: number;
  events: NodeReplOutputEvent[];
  rawTextBytes: number;
  stderrBytes: number;
  textEventCount: number;
  rawTextTruncated: boolean;
  imagesDropped: number;
  imageCount: number;
  imageChars: number;
  droppedStaleFrames: number;
  allowedBindingKinds: Map<string, NodeReplBindingKind>;
  managedIo: ManagedIoHostContext | null;
  ioControllers: Set<AbortController>;
  ioLastSeq: number;
  settled: boolean;
  settle: (
    result:
      | ExecResultMessage
      | { hostStatus: NodeReplExecStatus; message: string },
  ) => void;
}

interface KernelHandle {
  child: ChildProcess;
  pid: number;
  generation: number;
  toKernel: NodeJS.WritableStream;
  stdoutDecoder: StringDecoder;
  stderrDecoder: StringDecoder;
  /** Last valid usage observation for this exact handle; null until observed. */
  usage: ResourceUsage | null;
  /** The session identity this kernel was started for; fixed for its life. */
  desktopCaller: { sessionId: string; generation: number } | null;
}

/** Validate a kernel usage observation; an invalid value is ignored, never lifecycle-fatal. */
export function normalizeUsageObservation(
  value: unknown,
): ResourceUsage | null {
  if (typeof value !== 'object' || value === null) return null;
  const record = value as {
    rssBytes?: unknown;
    cpuMs?: unknown;
    openHandles?: unknown;
  };
  if (!Number.isSafeInteger(record.rssBytes) || (record.rssBytes as number) < 0)
    return null;
  if (!Number.isSafeInteger(record.cpuMs) || (record.cpuMs as number) < 0)
    return null;
  if (record.openHandles !== null) return null;
  return {
    rssBytes: record.rssBytes as number,
    cpuMs: record.cpuMs as number,
    openHandles: null,
  };
}

interface PendingReady {
  handle: KernelHandle;
  resolve: () => void;
  reject: (error: Error) => void;
}

function resolveKernelPath(): string {
  // Both dev (src/runtime) and built (dist/runtime) layouts put the kernel
  // beside this module; build.mjs is responsible for the dist copy.
  const candidate = new URL('./runtime/kernel.mjs', import.meta.url);
  const filePath = fileURLToPath(candidate);
  if (fs.existsSync(filePath)) return filePath;
  throw new Error(
    `node_repl kernel runtime asset was not found at ${filePath}`,
  );
}

function safeErrorMessage(error: unknown): string {
  try {
    if (error && typeof error === 'object') {
      const message = (error as { message?: unknown }).message;
      if (typeof message === 'string') return message;
    }
    return String(error);
  } catch {
    return '[unreadable error]';
  }
}

function createKernelEnv(baseline = process.env): NodeJS.ProcessEnv {
  return normalizePathEnvForWindows({ ...baseline });
}

/** Host-side desktop bridge frame; the kernel owns the active lease reference. */
interface DesktopCallFrame {
  type: 'desktopCall';
  callId?: unknown;
  method?: unknown;
  payload?: unknown;
}

interface ProcessTreeCallFrame {
  type: 'processTreeCall';
  callId?: unknown;
  payload?: unknown;
}

const DESKTOP_METHODS = new Set([
  'acquire',
  'renew',
  'status',
  'release',
  'handoff',
  'pause',
  'admitAction',
  'settleAction',
  'abandon',
]);

export class NodeReplKernelManager {
  private kernel: KernelHandle | null = null;
  private generation = 0;
  private readonly bindingKinds = new Map<string, NodeReplBindingKind>();
  private readonly moduleRoots: NodeReplModuleRoot[];
  private readonly readableRoots: string[];
  private inflight: InflightExec | null = null;
  private operationChain: Promise<unknown> = Promise.resolve();
  private disposed = false;
  private disposal: Promise<void> | undefined;
  private sessionTmpDir: string | null = null;
  private readonly envBaseline: NodeJS.ProcessEnv | undefined;
  private readonly retiring = new Set<KernelHandle>();
  private readonly terminations = new Map<KernelHandle, Promise<void>>();
  private pendingReady: PendingReady | null = null;
  private pendingUsageResets = 0;
  private readonly pendingAddRoot = new Map<
    string,
    { resolve: () => void; reject: (error: Error) => void }
  >();

  constructor(private readonly options: KernelManagerOptions) {
    this.envBaseline = options.envBaseline
      ? { ...options.envBaseline }
      : undefined;
    this.moduleRoots = [];
    this.readableRoots = [
      ...new Set(
        [options.cwd, ...options.readableRoots].map((root) =>
          fs.realpathSync(root),
        ),
      ),
    ];
  }

  getGeneration(): number {
    return this.generation;
  }

  getKernelPid(): number | null {
    return this.kernel?.pid ?? null;
  }

  /** Fresh copy of the last valid usage for the current handle; null from the moment reset/close is requested. */
  currentUsage(): ResourceUsage | null {
    if (this.disposed || this.pendingUsageResets > 0) return null;
    const usage = this.kernel?.usage ?? null;
    return usage === null ? null : { ...usage };
  }

  getModuleRoots(): string[] {
    return this.moduleRoots.map((root) => root.canonicalPath);
  }

  getBindingNames(): string[] {
    return [...this.bindingKinds.keys()].sort();
  }

  getSessionTmpDir(): string | null {
    return this.sessionTmpDir;
  }

  isDisposed(): boolean {
    return this.disposed;
  }

  getCleanupState(): KernelCleanupState {
    const pendingProcessIds = [...this.retiring].map((handle) => handle.pid);
    const complete =
      pendingProcessIds.length === 0 &&
      !(this.disposed && this.sessionTmpDir !== null);
    return {
      complete,
      certainty: complete ? 'proved' : 'uncertain',
      pendingProcessIds,
    };
  }

  /** Reconcile observed exits and retry retained temp cleanup; never signal a PID. */
  reconcileCleanup(): KernelCleanupState {
    for (const handle of this.retiring) {
      if (
        !this.terminations.has(handle) &&
        (handle.child.exitCode !== null || handle.child.signalCode !== null)
      ) {
        this.finishRetirement(handle);
      }
    }
    if (this.disposed && this.retiring.size === 0) this.cleanupTmpDir();
    return this.getCleanupState();
  }

  async exec(request: NodeReplExecRequest): Promise<NodeReplExecOutcome> {
    this.assertNotDisposed();
    const run = this.operationChain.then(() => this.execInner(request));
    this.operationChain = run.catch(() => undefined);
    return run;
  }

  async reset(): Promise<void> {
    this.assertNotDisposed();
    this.pendingUsageResets += 1;
    const run = this.operationChain.then(() => this.resetInner());
    this.operationChain = run.catch(() => undefined);
    return run.finally(() => {
      this.pendingUsageResets -= 1;
    });
  }

  async addModuleRoot(
    rawPath: string,
  ): Promise<{ path: string; added: boolean }> {
    this.assertNotDisposed();
    const canonical = this.options.policy.validateModuleRoot(rawPath);
    const root = { path: path.resolve(rawPath), canonicalPath: canonical };
    const run = this.operationChain.then(async () => {
      this.assertNotDisposed();
      // Re-validate inside the serialized chain: the canonical target may have
      // been swapped while earlier queued work drained (TOCTOU).
      const current = this.options.policy.validateModuleRoot(rawPath);
      if (current !== canonical) {
        throw new Error(
          'module root canonical target changed before registration',
        );
      }
      if (
        this.moduleRoots.some(
          (registered) => registered.canonicalPath === canonical,
        )
      ) {
        return { path: canonical, added: false };
      }
      if (this.kernel) await this.sendAddRoot(root);
      this.moduleRoots.push(root);
      debugLogger.debug(
        `[node-repl] module root added (count=${this.moduleRoots.length})`,
      );
      return { path: canonical, added: true };
    });
    this.operationChain = run.catch(() => undefined);
    return run;
  }

  dispose(): Promise<void> {
    if (this.disposal) return this.disposal;
    this.disposed = true;
    const inflight = this.inflight;
    if (inflight) {
      inflight.settle({
        hostStatus: 'cancelled',
        message: 'The node_repl task was disposed during execution.',
      });
    }
    this.inflight = null;
    this.bindingKinds.clear();
    this.rejectPending('node_repl task disposed');
    const handle = this.kernel;
    this.kernel = null;
    this.disposal = (
      handle ? this.terminateHandle(handle) : Promise.resolve()
    ).finally(() => {
      if (this.retiring.size === 0) this.cleanupTmpDir();
      debugLogger.debug('[node-repl] disposed');
    });
    return this.disposal;
  }

  private async execInner(
    request: NodeReplExecRequest,
  ): Promise<NodeReplExecOutcome> {
    const startedAt = Date.now();
    if (this.disposed || request.signal?.aborted) {
      return this.hostOutcome(
        request.signal?.aborted ? 'cancelled' : 'crashed',
        request.signal?.aborted
          ? 'Execution was cancelled before it started.'
          : 'The node_repl task is disposed.',
        startedAt,
      );
    }

    const execId = randomUUID();
    let prepared;
    try {
      prepared = await prepareNodeReplCell(request.code, {
        previousBindings: [...this.bindingKinds]
          .map(([name, kind]) => ({ name, kind }))
          .sort((left, right) =>
            left.name < right.name ? -1 : left.name > right.name ? 1 : 0,
          ),
        cellId: execId,
      });
    } catch (error) {
      return this.hostOutcome(
        'error',
        `JavaScript cell preparation failed: ${safeErrorMessage(error)}`,
        startedAt,
      );
    }

    try {
      await this.ensureKernel();
    } catch (error) {
      return this.hostOutcome(
        'crashed',
        `Failed to start the node_repl kernel: ${safeErrorMessage(error)}`,
        startedAt,
        undefined,
        true,
      );
    }
    if (request.signal?.aborted) {
      return this.hostOutcome(
        'cancelled',
        'Execution was cancelled before it started; the persistent kernel was retained.',
        startedAt,
      );
    }

    const handle = this.kernel!;
    const inflight: InflightExec = {
      execId,
      generation: handle.generation,
      pid: handle.pid,
      events: [],
      rawTextBytes: 0,
      stderrBytes: 0,
      textEventCount: 0,
      rawTextTruncated: false,
      imagesDropped: 0,
      imageCount: 0,
      imageChars: 0,
      droppedStaleFrames: 0,
      allowedBindingKinds: new Map(
        prepared.bindingExports.map(({ bindingName, bindingKind }) => [
          bindingName,
          bindingKind,
        ]),
      ),
      managedIo: request.managedIo ?? null,
      ioControllers: new Set<AbortController>(),
      ioLastSeq: 0,
      settled: false,
      settle: () => undefined,
    };
    const effectiveTimeout = Math.min(request.timeoutMs, MAX_TIMER_DELAY_MS);
    let execFrame: string;
    try {
      execFrame = encodeFrame({
        type: 'exec',
        execId,
        timeoutMs: effectiveTimeout,
        source: prepared.source,
        previousBindings: [...this.bindingKinds]
          .map(([name, kind]) => ({ name, kind }))
          .sort((left, right) =>
            left.name < right.name ? -1 : left.name > right.name ? 1 : 0,
          ),
        bindingExports: prepared.bindingExports,
        snapshotExportName: prepared.snapshotExportName,
        io: request.managedIo
          ? {
              enabled: true,
              retryTimestamp: request.managedIo.retryTimestamp,
              limits: request.managedIo.limits,
            }
          : undefined,
      });
    } catch (error) {
      return this.hostOutcome(
        'error',
        `Cell exceeds the node_repl protocol boundary: ${safeErrorMessage(error)}`,
        startedAt,
        inflight,
      );
    }

    this.inflight = inflight;
    const settled = new Promise<
      ExecResultMessage | { hostStatus: NodeReplExecStatus; message: string }
    >((resolve) => {
      inflight.settle = (result) => {
        if (inflight.settled) return;
        inflight.settled = true;
        resolve(result);
      };
    });

    let stopStarted = false;
    let requestedStopStatus: 'timeout' | 'cancelled' | null = null;
    let cancelTimeout: NodeJS.Timeout | undefined;
    const stop = (status: 'timeout' | 'cancelled', message: string) => {
      this.abortManagedIo(this.inflight);
      if (stopStarted || inflight.settled) return;
      stopStarted = true;
      requestedStopStatus = status;
      // Native cancellation barriers and a blocked kernel event loop cannot
      // enforce their own deadline. Only the host can bound this wait.
      cancelTimeout = setTimeout(() => {
        if (inflight.settled || this.kernel !== handle) return;
        void this.invalidateKernel(status)
          .catch(() => undefined)
          .finally(() => {
            inflight.settle({
              hostStatus: status,
              message:
                `${message} The kernel did not stop within ${CANCEL_GRACE_MS}ms after cancellation; its generation was revoked and ${this.retiring.has(handle) ? 'process cleanup remains pending' : 'process exit was observed'}. All bindings were lost. ` +
                'External actions may have completed; verify external state before retrying.',
            });
          });
      }, CANCEL_GRACE_MS);
      try {
        handle.toKernel.write(encodeFrame({ type: 'cancel', execId }));
      } catch (error) {
        void this.invalidateKernel('crashed')
          .catch(() => undefined)
          .finally(() => {
            inflight.settle({
              hostStatus: 'crashed',
              message: `${message} The cancellation request could not reach the kernel: ${safeErrorMessage(error)}`,
            });
          });
      }
    };
    const timeout = setTimeout(
      () =>
        stop(
          'timeout',
          `Execution exceeded the ${effectiveTimeout}ms timeout.`,
        ),
      effectiveTimeout,
    );
    const onAbort = () =>
      stop('cancelled', 'Execution was cancelled by the user.');
    request.signal?.addEventListener('abort', onAbort, { once: true });

    if (request.signal?.aborted) {
      onAbort();
    }
    try {
      // Even when cancellation wins this narrow race, send the cell after its
      // cancel frame so the kernel can settle the pending ID without executing
      // the source. Otherwise the host would wait forever for a terminal frame.
      handle.toKernel.write(execFrame);
    } catch (error) {
      clearTimeout(timeout);
      clearTimeout(cancelTimeout);
      request.signal?.removeEventListener('abort', onAbort);
      await this.invalidateKernel('crashed');
      if (this.inflight === inflight) this.inflight = null;
      return this.hostOutcome(
        'crashed',
        `Cell could not be sent to the kernel; the process was replaced and all bindings were lost: ${safeErrorMessage(error)}`,
        startedAt,
        inflight,
        true,
      );
    }

    const terminal = await settled;
    clearTimeout(timeout);
    clearTimeout(cancelTimeout);
    request.signal?.removeEventListener('abort', onAbort);
    if (this.inflight === inflight) this.inflight = null;
    // Flush any partial multi-byte sequence still held by the raw stream
    // decoders so it cannot leak a replacement char into the next cell.
    this.flushRawStreamDecoders();

    if ('hostStatus' in terminal) {
      return this.outcomeFromInflight(
        inflight,
        terminal.hostStatus,
        startedAt,
        { name: 'Error', message: terminal.message },
        true,
      );
    }
    if (
      this.kernel !== handle ||
      this.generation !== inflight.generation ||
      this.disposed
    ) {
      return this.outcomeFromInflight(
        inflight,
        this.disposed ? 'cancelled' : 'crashed',
        startedAt,
        {
          name: 'Error',
          message:
            'The node_repl generation was revoked before its result could be committed; bindings were lost.',
        },
        true,
      );
    }

    if (terminal.status === 'ok' || terminal.status === 'error') {
      this.bindingKinds.clear();
      for (const name of terminal.bindingNames) {
        this.bindingKinds.set(name, inflight.allowedBindingKinds.get(name)!);
      }
    }
    const status =
      requestedStopStatus === 'timeout' && terminal.status === 'cancelled'
        ? 'timeout'
        : terminal.status;
    const error =
      status !== 'ok'
        ? {
            name:
              terminal.errorName ??
              (status === 'cancelled'
                ? 'AbortError'
                : status === 'timeout'
                  ? 'TimeoutError'
                  : 'Error'),
            message:
              terminal.errorMessage ??
              (status === 'cancelled'
                ? 'Execution was cancelled.'
                : status === 'timeout'
                  ? `Execution exceeded the ${effectiveTimeout}ms timeout.`
                  : 'JavaScript execution failed.'),
            ...(terminal.errorStack ? { stack: terminal.errorStack } : {}),
            ...(terminal.errorCode ? { code: terminal.errorCode } : {}),
            ...(terminal.errorDetails
              ? { details: terminal.errorDetails }
              : {}),
          }
        : undefined;
    return this.outcomeFromInflight(inflight, status, startedAt, error, false);
  }

  private async resetInner(): Promise<void> {
    this.assertNotDisposed();
    this.bindingKinds.clear();
    this.advanceGeneration();
    const handle = this.kernel;
    this.kernel = null;
    if (handle) {
      await this.terminateHandle(handle);
    }
    debugLogger.debug(`[node-repl] reset (generation=${this.generation})`);
  }

  private async ensureKernel(): Promise<void> {
    this.assertNotDisposed();
    if (this.kernel) return;
    if (this.retiring.size !== 0) {
      throw new Error(
        'Previous kernel cleanup is still pending; no replacement was started.',
      );
    }
    if (this.generation === 0) this.generation = 1;
    if (!this.sessionTmpDir) {
      fs.mkdirSync(this.options.tmpRootDir, { recursive: true });
      this.sessionTmpDir = fs.realpathSync(
        fs.mkdtempSync(path.join(this.options.tmpRootDir, 'qwen-node-repl-')),
      );
    }

    const child = spawn(
      process.execPath,
      [
        '--no-warnings',
        '--experimental-vm-modules',
        '--experimental-import-meta-resolve',
        resolveKernelPath(),
        ...process.argv
          .slice(2)
          .filter((argument) =>
            ['--no-overlay', '--no-pip'].includes(argument),
          ),
      ],
      {
        cwd: this.options.cwd,
        detached: !IS_WINDOWS,
        stdio: ['ignore', 'pipe', 'pipe', 'pipe', 'pipe'],
        env: createKernelEnv(this.envBaseline),
        windowsHide: true,
      },
    );
    const ignoreEarlySpawnError = () => undefined;
    child.once('error', ignoreEarlySpawnError);
    if (!child.pid || !child.stdio[3] || !child.stdio[4]) {
      if (child.pid) child.kill('SIGKILL');
      throw new Error('kernel process did not expose its protocol pipes');
    }
    child.removeListener('error', ignoreEarlySpawnError);
    const handle: KernelHandle = {
      child,
      pid: child.pid,
      generation: this.generation,
      toKernel: child.stdio[4] as NodeJS.WritableStream,
      stdoutDecoder: new StringDecoder('utf8'),
      stderrDecoder: new StringDecoder('utf8'),
      usage: null,
      desktopCaller: this.desktopCaller(),
    };
    this.kernel = handle;

    const ready = new Promise<void>((resolve, reject) => {
      this.pendingReady = { handle, resolve, reject };
    });

    const decoder = new FrameDecoder(
      (frame) => this.handleFrame(handle, frame),
      (error) => this.handleProtocolError(handle, error),
    );
    (child.stdio[3] as NodeJS.ReadableStream)
      .on('data', (chunk) => decoder.push(chunk as Buffer))
      .on('error', (error) => this.handleProtocolError(handle, error as Error));
    handle.toKernel.on('error', (error) =>
      this.handleProtocolError(handle, error as Error),
    );
    child.stdout?.on('data', (chunk: Buffer) =>
      this.collectRawStream(handle, 'stdout', chunk),
    );
    child.stdout?.on('error', (error) =>
      this.handleProtocolError(handle, error),
    );
    child.stderr?.on('data', (chunk: Buffer) =>
      this.collectRawStream(handle, 'stderr', chunk),
    );
    child.stderr?.on('error', (error) =>
      this.handleProtocolError(handle, error),
    );
    child.once('error', (error) => this.handleChildError(handle, error));
    child.once('exit', (code, signal) =>
      this.handleChildExit(handle, code, signal),
    );

    let timer: NodeJS.Timeout | undefined;
    try {
      handle.toKernel.write(
        encodeFrame({
          type: 'init',
          preloadCua: this.options.preloadCua ?? false,
          desktopLease: this.options.desktopOwner !== undefined,
          generation: handle.generation,
          cwd: this.options.cwd,
          homeDir: this.options.homeDir,
          tmpDir: this.sessionTmpDir,
          moduleRoots: [...this.moduleRoots],
          readableRoots: [...this.readableRoots, this.sessionTmpDir],
        }),
      );
      await Promise.race([
        ready,
        new Promise<never>((_, reject) => {
          timer = setTimeout(
            () => reject(new Error('kernel readiness timed out')),
            READY_TIMEOUT_MS,
          );
        }),
      ]);
      debugLogger.debug(
        `[node-repl] spawned (generation=${handle.generation}, pid=${handle.pid})`,
      );
    } catch (error) {
      if (this.kernel === handle) {
        this.kernel = null;
        this.advanceGeneration();
      }
      await this.terminateHandle(handle);
      throw error;
    } finally {
      if (timer) clearTimeout(timer);
      if (this.pendingReady?.handle === handle) this.pendingReady = null;
    }
  }

  private handleFrame(handle: KernelHandle, frame: unknown): void {
    if (this.kernel !== handle) return;
    const message = frame as
      | Partial<KernelToHostMessage>
      | DesktopCallFrame
      | ProcessTreeCallFrame;
    switch (message.type) {
      case 'ready':
        if (
          message.generation !== handle.generation ||
          message.pid !== handle.pid
        ) {
          this.handleProtocolError(handle, new Error('invalid ready frame'));
          return;
        }
        this.pendingReady?.resolve();
        this.pendingReady = null;
        return;
      case 'output': {
        const kind = String(message.kind);
        if (
          typeof message.execId !== 'string' ||
          typeof message.text !== 'string' ||
          !['write', 'console'].includes(kind) ||
          (kind === 'console'
            ? typeof message.level !== 'string' ||
              !CONSOLE_LEVELS.has(message.level)
            : message.level !== undefined)
        ) {
          this.handleProtocolError(handle, new Error('invalid output frame'));
          return;
        }
        this.collectText(
          message.execId,
          kind as 'write' | 'console',
          message.text,
          typeof message.level === 'string' ? message.level : undefined,
        );
        return;
      }
      case 'image':
        if (
          typeof message.execId !== 'string' ||
          typeof message.data !== 'string' ||
          typeof message.mimeType !== 'string' ||
          message.mimeType.length > MAX_IMAGE_MIME_CHARS ||
          !(
            message.metadata === undefined ||
            typeof message.metadata === 'string'
          )
        ) {
          this.handleProtocolError(handle, new Error('invalid image frame'));
          return;
        }
        this.collectImage(
          message.execId,
          message.data,
          message.mimeType,
          message.metadata,
        );
        return;
      case 'execResult':
        this.abortManagedIo(this.inflight);
        this.handleExecResult(handle, message as ExecResultMessage);
        return;
      case 'processTreeCall': {
        const callId =
          typeof message.callId === 'string' ? message.callId : null;
        if (callId === null || !/^[A-Za-z0-9._:-]{1,64}$/.test(callId)) {
          this.handleProtocolError(
            handle,
            new Error('invalid process tree callId'),
          );
          return;
        }
        let payload: unknown = {};
        if (typeof message.payload === 'string') {
          try {
            payload = JSON.parse(message.payload);
          } catch {
            this.sendProcessTreeResult(handle, callId, {
              ok: false,
              error: {
                code: 'ARGUMENT_INVALID',
                phase: 'admission',
                message: 'Process tree arguments are not JSON.',
                retryable: false,
              },
            });
            return;
          }
        }
        this.dispatchProcessTreeCall(handle, callId, payload);
        return;
      }

      case 'desktopCall': {
        const callId =
          typeof message.callId === 'string' ? message.callId : null;
        if (callId === null || !/^[A-Za-z0-9._:-]{1,64}$/.test(callId)) {
          this.handleProtocolError(handle, new Error('invalid desktop callId'));
          return;
        }
        const method =
          typeof message.method === 'string' ? message.method : null;
        if (method === null || !DESKTOP_METHODS.has(method)) {
          this.sendDesktopResult(handle, callId, {
            ok: false,
            error: {
              code: 'ARGUMENT_INVALID',
              phase: 'admission',
              message: 'Unknown desktop bridge method.',
              retryable: false,
            },
          });
          return;
        }
        let payload: unknown = {};
        if (typeof message.payload === 'string') {
          try {
            payload = JSON.parse(message.payload);
          } catch {
            this.sendDesktopResult(handle, callId, {
              ok: false,
              error: {
                code: 'ARGUMENT_INVALID',
                phase: 'admission',
                message: 'Desktop bridge payload is not JSON.',
                retryable: false,
              },
            });
            return;
          }
        }
        this.dispatchDesktopCall(handle, callId, method, payload);
        return;
      }
      case 'ioRequest': {
        const inflight = this.inflight;
        if (
          !inflight ||
          inflight.settled ||
          message.execId !== inflight.execId ||
          inflight.managedIo === null
        ) {
          this.handleProtocolError(
            handle,
            new Error('ioRequest outside the owned managed-I/O cell'),
          );
          return;
        }
        const validated = validateManagedIoRequest(
          message,
          inflight.managedIo.limits,
        );
        if (!validated.ok) {
          this.handleProtocolError(handle, new Error(validated.message));
          return;
        }
        // Bounded in-flight call identity: a strictly increasing sequence per
        // exec rejects duplicates and reuse without retaining history.
        const prefix = `${inflight.execId}:`;
        if (!validated.request.callId.startsWith(prefix)) {
          this.handleProtocolError(
            handle,
            new Error('callId is not bound to this exec'),
          );
          return;
        }
        const suffix = validated.request.callId.slice(prefix.length);
        if (!/^[1-9][0-9]*$/.test(suffix)) {
          this.handleProtocolError(
            handle,
            new Error('noncanonical callId sequence'),
          );
          return;
        }
        const decision = decideManagedIoDispatch(
          suffix,
          inflight.ioControllers.size,
          inflight.managedIo.limits.pendingMax,
          inflight.ioLastSeq,
        );
        if (!decision.accept) {
          if (decision.code === 'CAPACITY_EXCEEDED') {
            // Advance the sequence first so the refused callId cannot be reused.
            inflight.ioLastSeq = decision.sequence;
            this.sendManagedIoResult(
              handle,
              inflight.execId,
              validated.request.callId,
              this.managedIoFailure(
                Object.assign(new Error(decision.message), {
                  code: 'CAPACITY_EXCEEDED',
                }),
              ),
            );
            return;
          }
          this.handleProtocolError(handle, new Error(decision.message));
          return;
        }
        inflight.ioLastSeq = decision.sequence;
        const controller = new AbortController();
        inflight.ioControllers.add(controller);
        const callId = validated.request.callId;
        const dispatch = inflight.managedIo.dispatch;
        void dispatch(
          validated.request.method,
          validated.request.payload,
          controller.signal,
        )
          .then((result: ToolResult<unknown>) => {
            inflight.ioControllers.delete(controller);
            if (inflight.settled || handle !== this.kernel) return;
            this.sendManagedIoResult(handle, inflight.execId, callId, result);
          })
          .catch((error: unknown) => {
            inflight.ioControllers.delete(controller);
            if (inflight.settled || handle !== this.kernel) return;
            this.sendManagedIoResult(
              handle,
              inflight.execId,
              callId,
              this.managedIoFailure(error),
            );
          });
        return;
      }
      case 'addModuleRootResult': {
        if (
          typeof message.requestId !== 'string' ||
          typeof message.ok !== 'boolean' ||
          !(message.error === undefined || typeof message.error === 'string')
        ) {
          this.handleProtocolError(
            handle,
            new Error('invalid addModuleRoot result'),
          );
          return;
        }
        const pending = this.pendingAddRoot.get(message.requestId);
        if (!pending) return;
        this.pendingAddRoot.delete(message.requestId);
        if (message.ok) pending.resolve();
        else pending.reject(new Error(message.error ?? 'module root rejected'));
        return;
      }
      case 'fatal':
        this.settleDesktopFor(handle);
        this.handleProtocolError(
          handle,
          new Error(
            typeof message.message === 'string'
              ? message.message
              : 'kernel fatal error',
          ),
        );
        return;
      default:
        this.handleProtocolError(handle, new Error('unknown kernel frame'));
    }
  }

  private dispatchDesktopCall(
    handle: KernelHandle,
    callId: string,
    method: string,
    payload: unknown,
  ): void {
    const coordinator = desktopLeaseCoordinator();
    // A replacement kernel runs at its own generation and never adopts the
    // lease of the kernel it replaced.
    const caller = handle.desktopCaller;
    if (coordinator === null || caller === null) {
      this.sendDesktopResult(handle, callId, {
        ok: false,
        error: {
          code: 'CAPABILITY_UNAVAILABLE',
          phase: 'admission',
          message: 'Desktop lease coordination is unavailable.',
          retryable: false,
          capability: 'io.desktop.lease',
        },
      });
      return;
    }
    const value = payload as Record<string, unknown>;
    const done = (
      result: { ok: true; value: unknown } | { ok: false; error: unknown },
    ) => {
      if (handle !== this.kernel) return;
      this.sendDesktopResult(handle, callId, result);
    };
    const admitted = (leaseId: string, result: unknown) => {
      this.noteDesktopAdmitted(handle, leaseId);
      done({ ok: true, value: result });
    };
    void Promise.resolve()
      .then(() => {
        switch (method) {
          case 'acquire': {
            const requestId = value['requestId'];
            if (typeof requestId !== 'string')
              return this.desktopArgument(callId, handle, 'requestId');
            const wait = this.desktopWait(handle, callId);
            return coordinator
              .acquire({
                requestId,
                caller,
                ...(typeof value['deadlineMs'] === 'number'
                  ? { deadlineMs: value['deadlineMs'] }
                  : {}),
                signal: wait.signal,
              })
              .then(done)
              .finally(wait.done);
          }
          case 'renew':
            return Promise.resolve(
              coordinator.renew({
                leaseId: String(value['leaseId'] ?? ''),
                caller,
                ...(typeof value['aheadMs'] === 'number'
                  ? { aheadMs: value['aheadMs'] }
                  : {}),
              }),
            ).then(done);
          case 'status':
            return Promise.resolve(
              coordinator.status({
                caller,
                ...(typeof value['leaseId'] === 'string'
                  ? { leaseId: value['leaseId'] }
                  : {}),
              }),
            ).then(done);
          case 'release':
            return coordinator
              .release({
                leaseId: String(value['leaseId'] ?? ''),
                caller,
                ...(typeof value['quiesce'] === 'boolean'
                  ? { quiesce: value['quiesce'] }
                  : {}),
              })
              .then(done);
          case 'handoff': {
            if (typeof value['toGeneration'] !== 'number')
              return done({
                ok: false,
                error: {
                  code: 'CAPABILITY_UNAVAILABLE',
                  phase: 'admission',
                  message:
                    'Bridge handoff needs the target session generation; use the desktop_handoff tool.',
                  retryable: false,
                  capability: 'io.desktop.lease',
                },
              });
            return coordinator
              .handoff({
                leaseId: String(value['leaseId'] ?? ''),
                caller,
                toSession: String(value['toSession'] ?? ''),
                toGeneration: value['toGeneration'],
                requestId: String(value['requestId'] ?? ''),
              })
              .then(done);
          }
          case 'pause':
            return coordinator
              .pause({
                requestId: String(value['requestId'] ?? ''),
                caller,
                ...(typeof value['deadlineMs'] === 'number'
                  ? { deadlineMs: value['deadlineMs'] }
                  : {}),
              })
              .then(done);
          case 'admitAction': {
            const leaseId = String(value['leaseId'] ?? '');
            const outcome = coordinator.admitAction({
              leaseId,
              caller,
              capability: String(value['capability'] ?? '') as never,
              ...(typeof value['observation'] === 'number'
                ? { observation: value['observation'] }
                : {}),
            });
            if (outcome.ok) admitted(leaseId, outcome.value);
            else done(outcome);
            return undefined;
          }
          case 'settleAction': {
            const leaseId = String(value['leaseId'] ?? '');
            if (coordinator.settleAction({ leaseId, caller }))
              this.noteDesktopSettled(handle, leaseId);
            return done({ ok: true, value: null });
          }
          case 'abandon': {
            // The kernel stopped waiting for this acquire: it is never granted.
            this.desktopWaits
              .get(handle)
              ?.get(String(value['callId'] ?? ''))
              ?.abort();
            return done({ ok: true, value: null });
          }
          default:
            return done({
              ok: false,
              error: {
                code: 'ARGUMENT_INVALID',
                phase: 'admission',
                message: 'Unknown desktop bridge method.',
                retryable: false,
              },
            });
        }
      })
      .catch((error: unknown) => {
        done({
          ok: false,
          error: {
            code: 'INTERNAL',
            phase: 'admission',
            message:
              error instanceof Error ? error.message : 'Desktop bridge failed.',
            retryable: false,
          },
        });
      });
  }

  private desktopArgument(
    callId: string,
    handle: KernelHandle,
    field: string,
  ): void {
    this.sendDesktopResult(handle, callId, {
      ok: false,
      error: {
        code: 'ARGUMENT_INVALID',
        phase: 'admission',
        message: `Desktop bridge requires ${field}.`,
        retryable: false,
      },
    });
  }

  private dispatchProcessTreeCall(
    handle: KernelHandle,
    callId: string,
    payload: unknown,
  ): void {
    const service = processTreeService();
    if (service === null) {
      this.sendProcessTreeResult(handle, callId, {
        ok: false,
        error: {
          code: 'CAPABILITY_UNAVAILABLE',
          phase: 'admission',
          message: 'Process observation is not installed.',
          retryable: false,
          capability: 'io.process.tree',
        },
      });
      return;
    }
    const outcome = service.snapshot(payload);
    this.sendProcessTreeResult(
      handle,
      callId,
      outcome.ok
        ? { ok: true, value: outcome.result }
        : { ok: false, error: outcome.error },
    );
  }

  private sendProcessTreeResult(
    handle: KernelHandle,
    callId: string,
    result: { ok: true; value: unknown } | { ok: false; error: unknown },
  ): void {
    try {
      handle.toKernel.write(
        encodeFrame({ type: 'processTreeResult', callId, result }),
      );
    } catch (error) {
      this.handleProtocolError(
        handle,
        error instanceof Error ? error : new Error(String(error)),
      );
    }
  }

  private sendDesktopResult(
    handle: KernelHandle,
    callId: string,
    result: { ok: true; value: unknown } | { ok: false; error: unknown },
  ): void {
    try {
      handle.toKernel.write(
        encodeFrame({ type: 'desktopResult', callId, result }),
      );
    } catch (error) {
      this.handleProtocolError(
        handle,
        error instanceof Error ? error : new Error(String(error)),
      );
    }
  }

  private readonly desktopInFlight = new Map<
    KernelHandle,
    Map<string, number>
  >();

  /** Bridge acquire waits per kernel; a retired kernel is never granted a lease. */
  private readonly desktopWaits = new Map<
    KernelHandle,
    Map<string, AbortController>
  >();

  /** One abortable wait per bridge acquire, keyed by the kernel's callId. */
  private desktopWait(
    handle: KernelHandle,
    callId: string,
  ): { signal: AbortSignal; done: () => void } {
    const controller = new AbortController();
    if (this.kernel !== handle) {
      controller.abort();
      return { signal: controller.signal, done: () => undefined };
    }
    const waits =
      this.desktopWaits.get(handle) ?? new Map<string, AbortController>();
    waits.set(callId, controller);
    this.desktopWaits.set(handle, waits);
    return {
      signal: controller.signal,
      done: () => {
        if (waits.get(callId) === controller) waits.delete(callId);
        if (waits.size === 0 && this.desktopWaits.get(handle) === waits)
          this.desktopWaits.delete(handle);
      },
    };
  }

  private abortDesktopWaits(handle: KernelHandle): void {
    for (const controller of this.desktopWaits.get(handle)?.values() ?? [])
      controller.abort();
    this.desktopWaits.delete(handle);
  }

  private desktopCaller(): { sessionId: string; generation: number } | null {
    try {
      const caller = this.options.desktopOwner?.();
      if (
        caller === undefined ||
        typeof caller.sessionId !== 'string' ||
        caller.sessionId.length === 0 ||
        !Number.isSafeInteger(caller.generation)
      )
        return null;
      return { sessionId: caller.sessionId, generation: caller.generation };
    } catch {
      return null;
    }
  }

  private noteDesktopAdmitted(handle: KernelHandle, leaseId: string): void {
    const counts =
      this.desktopInFlight.get(handle) ?? new Map<string, number>();
    counts.set(leaseId, (counts.get(leaseId) ?? 0) + 1);
    this.desktopInFlight.set(handle, counts);
  }

  private noteDesktopSettled(handle: KernelHandle, leaseId: string): void {
    const counts = this.desktopInFlight.get(handle);
    if (counts === undefined) return;
    const next = Math.max(0, (counts.get(leaseId) ?? 0) - 1);
    if (next === 0) counts.delete(leaseId);
    else counts.set(leaseId, next);
    if (counts.size === 0) this.desktopInFlight.delete(handle);
  }

  /**
   * A kernel that dies can no longer settle its admitted desktop actions, and
   * its death is not evidence that they ended: the lease turns uncertain.
   */
  private settleDesktopFor(handle: KernelHandle): void {
    this.abortDesktopWaits(handle);
    const counts = this.desktopInFlight.get(handle);
    if (counts === undefined) return;
    this.desktopInFlight.delete(handle);
    const coordinator = desktopLeaseCoordinator();
    if (coordinator === null) return;
    for (const [leaseId, count] of counts)
      coordinator.abandonActions({ leaseId, count });
  }

  private abortManagedIo(inflight: InflightExec | null): void {
    if (!inflight) return;
    for (const controller of inflight.ioControllers) controller.abort();
    inflight.ioControllers.clear();
  }

  private sendManagedIoResult(
    handle: KernelHandle,
    execId: string,
    callId: string,
    result: ToolResult<unknown>,
  ): void {
    const limit = this.inflight?.managedIo?.limits.replyMaxBytes ?? 0;
    let bounded = result;
    let message: ManagedIoResult = {
      type: 'ioResult',
      execId,
      callId,
      result: bounded,
    };
    if (limit > 0 && !managedIoReplyFits(execId, callId, bounded, limit)) {
      bounded = this.managedIoFailure(
        Object.assign(new Error('managed-I/O reply frame exceeds its bound'), {
          code: 'RESPONSE_TOO_LARGE',
        }),
      );
      message = { type: 'ioResult', execId, callId, result: bounded };
      if (!managedIoReplyFits(execId, callId, bounded, limit)) {
        // The bounded fallback itself cannot fit: fail the protocol rather than
        // emit an oversized frame.
        this.handleProtocolError(
          handle,
          new Error('managed-I/O fallback frame exceeds the reply bound'),
        );
        return;
      }
    }
    try {
      handle.toKernel.write(encodeFrame(message));
    } catch (error) {
      this.handleProtocolError(
        handle,
        error instanceof Error ? error : new Error(String(error)),
      );
    }
  }

  private managedIoFailure(error: unknown): ToolResult<never> {
    const source = error as { code?: string; message?: string };
    return {
      ok: false,
      response: {
        serverTime: new Date().toISOString(),
        utcOffsetMinutes: -new Date().getTimezoneOffset(),
        visibleText: '',
        session: null,
      },
      error: {
        code: (source.code as ErrorCode) ?? 'NATIVE_ERROR',
        phase: 'running',
        message: source.message ?? 'managed-I/O dispatch failed',
        retryable: false,
        certainty: 'uncertain',
      },
    };
  }

  private handleExecResult(
    handle: KernelHandle,
    message: ExecResultMessage,
  ): void {
    const inflight = this.inflight;
    if (!inflight || message.execId !== inflight.execId) {
      if (inflight) inflight.droppedStaleFrames++;
      return;
    }
    if (
      handle.generation !== inflight.generation ||
      !['ok', 'error', 'cancelled', 'timeout'].includes(message.status) ||
      !Array.isArray(message.bindingNames) ||
      message.bindingNames.some(
        (name) =>
          typeof name !== 'string' || !inflight.allowedBindingKinds.has(name),
      ) ||
      new Set(message.bindingNames).size !== message.bindingNames.length ||
      (message.status === 'ok' &&
        message.bindingNames.length !== inflight.allowedBindingKinds.size) ||
      !(
        message.rawTextTruncated === undefined ||
        typeof message.rawTextTruncated === 'boolean'
      ) ||
      !(
        message.imagesDropped === undefined ||
        (Number.isSafeInteger(message.imagesDropped) &&
          message.imagesDropped >= 0)
      ) ||
      !(
        message.errorName === undefined || typeof message.errorName === 'string'
      ) ||
      !(
        message.errorMessage === undefined ||
        typeof message.errorMessage === 'string'
      ) ||
      !(
        message.errorStack === undefined ||
        typeof message.errorStack === 'string'
      ) ||
      !(
        message.errorCode === undefined || typeof message.errorCode === 'string'
      ) ||
      !(
        message.errorDetails === undefined ||
        typeof message.errorDetails === 'string'
      )
    ) {
      this.handleProtocolError(handle, new Error('invalid exec result'));
      return;
    }
    inflight.rawTextTruncated ||= message.rawTextTruncated ?? false;
    inflight.imagesDropped += message.imagesDropped ?? 0;
    const usage = normalizeUsageObservation(message.usage);
    if (usage !== null && handle === this.kernel) {
      handle.usage = usage;
    }
    inflight.settle(message);
  }

  private collectText(
    execId: string,
    kind: NodeReplTextEvent['kind'],
    text: string,
    level?: string,
  ): void {
    const inflight = this.inflight;
    if (!inflight || inflight.execId !== execId) {
      if (inflight) inflight.droppedStaleFrames++;
      return;
    }
    if (inflight.textEventCount >= MAX_RAW_TEXT_EVENTS) {
      inflight.rawTextTruncated = true;
      return;
    }
    const bytes = Buffer.byteLength(text, 'utf8');
    const remaining = MAX_RAW_TEXT_BYTES - inflight.rawTextBytes;
    if (remaining <= 0) {
      inflight.rawTextTruncated = true;
      return;
    }
    let kept = text;
    if (bytes > remaining) {
      kept = new StringDecoder('utf8').write(
        Buffer.from(text, 'utf8').subarray(0, remaining),
      );
      inflight.rawTextTruncated = true;
    }
    inflight.textEventCount++;
    const keptBytes = Buffer.byteLength(kept, 'utf8');
    inflight.rawTextBytes += keptBytes;
    if (isStderrOutput(kind, level)) inflight.stderrBytes += keptBytes;
    inflight.events.push({
      type: 'text',
      kind,
      ...(level ? { level } : {}),
      text: kept,
    });
  }

  private collectImage(
    execId: string,
    data: string,
    mimeType: string,
    metadata?: string,
  ): void {
    const inflight = this.inflight;
    if (!inflight || inflight.execId !== execId) {
      if (inflight) inflight.droppedStaleFrames++;
      return;
    }
    if (
      inflight.imageCount >= MAX_RAW_IMAGES ||
      data.length > MAX_RAW_IMAGE_CHARS - inflight.imageChars
    ) {
      inflight.imagesDropped++;
      return;
    }
    inflight.imageCount++;
    inflight.imageChars += data.length;
    inflight.events.push({
      type: 'image',
      data,
      mimeType,
      ...(metadata === undefined ? {} : { metadata }),
    });
  }

  /**
   * Discards any partial multi-byte sequence buffered by the raw stdout/stderr
   * decoders. Called when an exec settles so a truncated sequence from one cell
   * cannot surface as a replacement character at the start of the next.
   */
  private flushRawStreamDecoders(): void {
    const handle = this.kernel;
    if (!handle) return;
    handle.stdoutDecoder.end();
    handle.stderrDecoder.end();
  }

  private collectRawStream(
    handle: KernelHandle,
    kind: 'stdout' | 'stderr',
    chunk: Buffer,
  ): void {
    if (this.kernel !== handle || !this.inflight) return;
    // Decode via a per-stream StringDecoder so a multi-byte UTF-8 sequence
    // split across pipe chunks is not corrupted into U+FFFD.
    const decoder =
      kind === 'stdout' ? handle.stdoutDecoder : handle.stderrDecoder;
    const text = decoder.write(chunk);
    if (text.length === 0) return;
    // `level` is for console levels only; raw pipes have none.
    this.collectText(this.inflight.execId, kind, text);
  }

  private async sendAddRoot(root: NodeReplModuleRoot): Promise<void> {
    const handle = this.kernel;
    if (!handle) return;
    const requestId = randomUUID();
    const result = new Promise<void>((resolve, reject) => {
      this.pendingAddRoot.set(requestId, { resolve, reject });
    });
    let timer: NodeJS.Timeout | undefined;
    try {
      handle.toKernel.write(
        encodeFrame({ type: 'addModuleRoot', requestId, root }),
      );
      await Promise.race([
        result,
        new Promise<never>((_, reject) => {
          timer = setTimeout(
            () => reject(new Error('module-root registration timed out')),
            ADD_ROOT_TIMEOUT_MS,
          );
        }),
      ]);
    } catch (error) {
      if (this.kernel === handle) await this.invalidateKernel('crashed');
      throw error;
    } finally {
      if (timer) clearTimeout(timer);
      this.pendingAddRoot.delete(requestId);
    }
  }

  private handleProtocolError(handle: KernelHandle, error: Error): void {
    if (this.kernel !== handle) return;
    debugLogger.warn(`[node-repl] protocol error: ${error.message}`);
    const inflight = this.inflight;
    void this.invalidateKernel('crashed')
      .catch(() => undefined)
      .finally(() => {
        inflight?.settle({
          hostStatus: 'crashed',
          message: `The node_repl protocol failed: ${error.message}`,
        });
      });
  }

  private handleChildError(handle: KernelHandle, error: Error): void {
    if (this.kernel !== handle) return;
    this.handleProtocolError(handle, error);
  }

  private handleChildExit(
    handle: KernelHandle,
    code: number | null,
    signal: NodeJS.Signals | null,
  ): void {
    // A termination helper may still address the owned process. Keep the
    // retirement reserved until that helper also settles, even after exit.
    if (!this.terminations.has(handle)) this.finishRetirement(handle);
    // Reset, cancellation, timeout and crash all end here.
    this.settleDesktopFor(handle);
    if (this.kernel !== handle) return;
    this.kernel = null;
    this.bindingKinds.clear();
    this.advanceGeneration();
    this.rejectPending('node_repl kernel exited');
    const inflight = this.inflight;
    inflight?.settle({
      hostStatus: 'crashed',
      message: `The node_repl kernel exited (code=${String(code)}, signal=${String(signal)}); bindings were lost.`,
    });
    debugLogger.warn('[node-repl] kernel exited unexpectedly');
  }

  private async invalidateKernel(reason: NodeReplExecStatus): Promise<void> {
    const handle = this.kernel;
    if (!handle) return;
    debugLogger.debug(
      `[node-repl] revoking generation (reason=${reason}, generation=${handle.generation}, pid=${handle.pid})`,
    );
    this.kernel = null;
    this.bindingKinds.clear();
    this.advanceGeneration();
    this.rejectPending('node_repl generation was revoked');
    await this.terminateHandle(handle);
  }

  private terminateHandle(handle: KernelHandle): Promise<void> {
    const existing = this.terminations.get(handle);
    if (existing) return existing;
    this.retiring.add(handle);
    this.abortDesktopWaits(handle);
    const termination = this.terminateHandleInner(handle).finally(() => {
      this.terminations.delete(handle);
      if (handle.child.exitCode !== null || handle.child.signalCode !== null) {
        this.finishRetirement(handle);
      }
    });
    this.terminations.set(handle, termination);
    return termination;
  }

  private async terminateHandleInner(handle: KernelHandle): Promise<void> {
    try {
      // Retirement sends the final command and EOF together. Keeping this
      // writer open can leave the child's pending protocol read blocked during
      // exit, forcing an otherwise clean shutdown through the kill timeout.
      handle.toKernel.end(encodeFrame({ type: 'shutdown' }));
    } catch {
      // The hard stop below remains authoritative.
    }
    let exited = await this.waitForExit(handle.child, TERMINATE_GRACE_MS);
    let hardKill = false;
    if (!exited) {
      await this.signalProcessTree(handle, false);
      exited = await this.waitForExit(handle.child, 500);
    }
    if (!exited) {
      hardKill = true;
      await this.signalProcessTree(handle, true);
      exited = await this.waitForExit(handle.child, TERMINATE_GRACE_MS);
    }
    debugLogger.debug(
      `[node-repl] process tree termination completed (generation=${handle.generation}, pid=${handle.pid}, hardKill=${hardKill}, exited=${exited})`,
    );
  }

  private finishRetirement(handle: KernelHandle): void {
    this.retiring.delete(handle);
    if (this.disposed && this.retiring.size === 0) this.cleanupTmpDir();
  }

  private async signalProcessTree(
    handle: KernelHandle,
    hard: boolean,
  ): Promise<void> {
    // Never signal a remembered PID after its owned child has exited.
    if (handle.child.exitCode !== null || handle.child.signalCode !== null)
      return;
    if (IS_WINDOWS) {
      const fallback = () => {
        if (handle.child.exitCode !== null || handle.child.signalCode !== null)
          return;
        try {
          handle.child.kill(hard ? 'SIGKILL' : 'SIGTERM');
        } catch {
          // Already gone.
        }
      };
      const args = ['/pid', String(handle.pid), '/T', ...(hard ? ['/F'] : [])];
      await new Promise<void>((resolve) => {
        try {
          execFile(
            WINDOWS_TASKKILL,
            args,
            {
              env: createKernelEnv(),
              windowsHide: true,
              timeout: TERMINATE_GRACE_MS,
              maxBuffer: 64 * 1024,
            },
            (error) => {
              if (error) fallback();
              resolve();
            },
          );
        } catch {
          fallback();
          resolve();
        }
      });
      return;
    }
    try {
      process.kill(-handle.pid, hard ? 'SIGKILL' : 'SIGTERM');
    } catch {
      try {
        handle.child.kill(hard ? 'SIGKILL' : 'SIGTERM');
      } catch {
        // Already gone.
      }
    }
  }

  private waitForExit(
    child: ChildProcess,
    timeoutMs: number,
  ): Promise<boolean> {
    if (child.exitCode !== null || child.signalCode !== null) {
      return Promise.resolve(true);
    }
    return new Promise((resolve) => {
      const timer = setTimeout(() => {
        child.removeListener('exit', onExit);
        resolve(false);
      }, timeoutMs);
      const onExit = () => {
        clearTimeout(timer);
        resolve(true);
      };
      child.once('exit', onExit);
    });
  }

  private rejectPending(message: string): void {
    this.pendingReady?.reject(new Error(message));
    this.pendingReady = null;
    for (const pending of this.pendingAddRoot.values()) {
      pending.reject(new Error(message));
    }
    this.pendingAddRoot.clear();
  }

  private advanceGeneration(): void {
    this.generation = this.generation === 0 ? 1 : this.generation + 1;
  }

  private cleanupTmpDir(): void {
    if (!this.sessionTmpDir) return;
    try {
      fs.rmSync(this.sessionTmpDir, { recursive: true, force: true });
      this.sessionTmpDir = null;
    } catch (error) {
      debugLogger.warn(
        `[node-repl] failed to remove temp directory: ${safeErrorMessage(error)}`,
      );
    }
  }

  private hostOutcome(
    status: NodeReplExecStatus,
    message: string,
    startedAt: number,
    inflight?: InflightExec,
    kernelReplaced = false,
  ): NodeReplExecOutcome {
    return this.outcomeFromInflight(
      inflight,
      status,
      startedAt,
      { name: 'Error', message },
      kernelReplaced,
    );
  }

  private outcomeFromInflight(
    inflight: InflightExec | undefined,
    status: NodeReplExecStatus,
    startedAt: number,
    error?: NodeReplExecOutcome['error'],
    kernelReplaced = false,
  ): NodeReplExecOutcome {
    const outcome: NodeReplExecOutcome = {
      status,
      events: inflight ? [...inflight.events] : [],
      rawTextTruncated: inflight?.rawTextTruncated ?? false,
      imagesDropped: inflight?.imagesDropped ?? 0,
      ...(error ? { error } : {}),
      stats: {
        durationMs: Date.now() - startedAt,
        generation: inflight?.generation ?? this.generation,
        pid: inflight?.pid ?? this.kernel?.pid ?? null,
        droppedStaleFrames: inflight?.droppedStaleFrames ?? 0,
        kernelReplaced,
        rawTextBytes: inflight?.rawTextBytes ?? 0,
        stderrBytes: inflight?.stderrBytes ?? 0,
        imageCount: inflight?.imageCount ?? 0,
      },
    };
    debugLogger.debug(
      `[node-repl] execution completed (status=${status}, generation=${outcome.stats.generation}, pid=${outcome.stats.pid ?? 'none'}, durationMs=${outcome.stats.durationMs}, rawTextBytes=${outcome.stats.rawTextBytes}, stderrBytes=${outcome.stats.stderrBytes}, images=${outcome.stats.imageCount}, rawTextTruncated=${outcome.rawTextTruncated}, imagesDropped=${outcome.imagesDropped}, kernelReplaced=${kernelReplaced})`,
    );
    return outcome;
  }

  private assertNotDisposed(): void {
    if (this.disposed) throw new Error('node_repl manager is disposed');
  }
}
