import type { DiagnosticErrorFact } from './diagnostics.js';
/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Copy transfer resources and pump.
 *
 * A copy owns the file handles it opens and borrows live endpoints it does not
 * own. Borrowed endpoints are never committed or closed here; their owner keeps
 * the closure. No byte crosses JSON or the JavaScript kernel.
 */

import { createHash } from 'node:crypto';

import type {
  BorrowedFileEndpoint,
  BorrowedFileSink,
  BorrowedFileSource,
} from './endpoint-borrow-contract.js';
import type {
  EndpointIdentityBackend,
  FileCleanupObservation,
  FileEndpointBackend,
  FileHandleIdentity,
  FileSinkHandle,
  FileSourceHandle,
} from './endpoint-contract.js';
import { sameFileIdentity } from './endpoint-contract.js';
import type { WriteOutcome } from './process-contract.js';
import type { DrainSubjectSource } from './drain-contract.js';
import type { AdmissionService } from './admission-types.js';
import type { EndpointRegistry } from './endpoints.js';
import type {
  CancelToolResult,
  OperationRegistry,
  RunRequest,
  RunResult,
  WaitResult,
} from './operations.js';
import type {
  CopySpec,
  ExactU64,
  LimitSet,
  OperationError,
  Owner,
  Lifetime,
  OperationStatus,
  RequestId,
  StreamRef,
} from './types.js';

/** The narrow borrowing port; \`EndpointRegistry.borrow\` already satisfies it. */
export interface CopyBorrower {
  borrow(input: {
    readonly session: string;
    readonly operationId: string;
    readonly stream: StreamRef;
    readonly direction: 'out' | 'in';
  }): Promise<
    | { readonly ok: true; readonly result: BorrowedFileEndpoint }
    | { readonly ok: false; readonly error: OperationError }
  >;
}

export interface CopyTransferInput {
  readonly operationId: string;
  readonly requestId: string;
  readonly session: string;
  readonly owner: Owner;
  readonly cwd: string;
  readonly spec: CopySpec;
  readonly limits: LimitSet;
  /** Reads the current admission-anchored deadline; extension changes it live. */
  readonly deadlineNativeMs: () => number;
  readonly signal: AbortSignal;
  readonly nowMs: () => number;
  readonly files: FileEndpointBackend | null;
  readonly identity: EndpointIdentityBackend | null;
  readonly borrower: CopyBorrower | null;
}

export interface CopyTransferResult {
  readonly streams: readonly StreamRef[];
  readonly bytes: ExactU64;
  readonly digest: { algorithm: 'sha-256'; hex: string } | null;
  readonly partialPath: string | null;
  /** null for borrowed sinks or an unresolved publication attempt. */
  readonly committed: boolean | null;
  readonly error: OperationError | null;
}

interface OwnedSource {
  readonly binding: {
    readonly workerIncarnation: string;
    readonly streamNumber: number;
  };
  readonly endpointId: string;
  readonly requestId: string;
  readonly handle: FileSourceHandle;
}

interface OwnedSink {
  readonly binding: {
    readonly workerIncarnation: string;
    readonly streamNumber: number;
  };
  readonly endpointId: string;
  readonly requestId: string;
  readonly handle: FileSinkHandle;
}

interface PendingAttempt {
  readonly role: 'source' | 'sink';
  readonly endpointId: string;
  readonly requestId: string;
  fileAttempted: boolean;
  handle: FileSourceHandle | FileSinkHandle | null;
}

const LATE_CLEANUP_MS = 5_000;

function asCopyError(error: unknown): OperationError {
  if (
    typeof error === 'object' &&
    error !== null &&
    typeof (error as OperationError).code === 'string' &&
    typeof (error as OperationError).message === 'string'
  ) {
    return error as OperationError;
  }
  return copyError(
    'INTERNAL',
    'running',
    error instanceof Error ? error.message : String(error),
    'uncertain',
  );
}

function copyError(
  code: OperationError['code'],
  phase: OperationError['phase'],
  message: string,
  certainty: 'proved' | 'uncertain' = 'proved',
): OperationError {
  return { code, phase, message, retryable: false, certainty };
}

function streamRef(input: {
  readonly owner: Owner;
  readonly kind: 'file-source' | 'file-sink';
  readonly direction: 'out' | 'in';
  readonly endpointId: string;
  readonly workerIncarnation: string;
  readonly streamNumber: number;
}): StreamRef {
  return {
    owner: { ...input.owner },
    workerIncarnation: input.workerIncarnation,
    operationId: null,
    endpointId: input.endpointId,
    streamNumber: input.streamNumber,
    kind: input.kind,
    direction: input.direction,
    media: 'bytes',
    halfClose: 'unsupported',
    finalOffset: null,
  };
}

export class CopyTransfer {
  private ownedSource: OwnedSource | null = null;
  private ownedSink: OwnedSink | null = null;
  private borrowedSource: BorrowedFileSource | null = null;
  private borrowedSink: BorrowedFileSink | null = null;
  private sourceIdentity: FileHandleIdentity | null = null;
  private readonly refs: StreamRef[] = [];
  private writtenBytes = 0;
  private sourceCursor = 0;
  private sinkCursor = 0;
  private sinkStart = 0;
  private consumedBytes = 0;
  private discardedBytes = 0;
  private candidateDigest: { algorithm: 'sha-256'; hex: string } | null = null;
  private digest: { algorithm: 'sha-256'; hex: string } | null = null;
  private partialPath: string | null = null;
  private committed: boolean | null;
  private released = false;
  private activeWork = 0;
  private releasing: Promise<FileCleanupObservation> | null = null;
  private openAttempts: PendingAttempt[] = [];
  private unexpectedBorrows: BorrowedFileEndpoint[] = [];
  private cleanupPending: string[] = [];

  constructor(private readonly input: CopyTransferInput) {
    this.committed = 'path' in input.spec.sink ? false : null;
  }

  get streams(): readonly StreamRef[] {
    return this.refs;
  }

  get bytes(): ExactU64 {
    return this.writtenBytes;
  }

  get accepted(): ExactU64 {
    return Math.max(0, this.sinkCursor - this.sinkStart);
  }

  get discarded(): ExactU64 {
    return this.discardedBytes;
  }

  get consumed(): ExactU64 {
    return this.consumedBytes;
  }

  get cleanup(): readonly string[] {
    return this.cleanupPending;
  }

  get result(): CopyTransferResult {
    return {
      streams: this.refs,
      bytes: this.writtenBytes,
      digest: this.digest,
      partialPath: this.partialPath,
      committed: this.committed,
      error: null,
    };
  }

  private roleRequestId(role: 'source' | 'sink'): string {
    const derived = this.input.requestId + ':' + role;
    return derived.length > 256 ? derived.slice(0, 256) : derived;
  }

  private roleEndpointId(role: 'source' | 'sink'): string {
    return 'copy.' + this.input.operationId + '.' + role;
  }

  private cleanupDeadline(): number {
    return this.input.nowMs() + LATE_CLEANUP_MS;
  }

  /** Opens owned files and reserves borrowed endpoints. Synchronous reservation. */
  async open(): Promise<OperationError | null> {
    this.activeWork += 1;
    let error: OperationError | null;
    try {
      error = (await this.openSource()) ?? (await this.openSink());
    } catch (cause) {
      error = asCopyError(cause);
    } finally {
      this.activeWork -= 1;
    }
    if (error !== null) await this.release(this.cleanupDeadline());
    return error;
  }

  private async openSource(): Promise<OperationError | null> {
    const { spec, files, identity, borrower } = this.input;
    if (!('path' in spec.source)) {
      if (borrower === null) {
        return copyError(
          'CAPABILITY_UNAVAILABLE',
          'admission',
          'endpoint borrowing is not connected',
        );
      }
      const borrowed = await borrower.borrow({
        session: this.input.session,
        operationId: this.input.operationId,
        stream: spec.source.stream,
        direction: 'out',
      });
      if (!borrowed.ok) return borrowed.error;
      if (borrowed.result.kind !== 'source') {
        this.unexpectedBorrows.push(borrowed.result);
        return copyError(
          'ARGUMENT_INVALID',
          'admission',
          'the borrowed endpoint is not a source',
        );
      }
      this.borrowedSource = borrowed.result;
      this.sourceIdentity = borrowed.result.identity;
      this.sourceCursor = borrowed.result.offset();
      this.refs.push(borrowed.result.stream);
      return null;
    }
    if (files === null || identity === null) {
      return copyError(
        'CAPABILITY_UNAVAILABLE',
        'admission',
        'the file backend is not connected',
      );
    }
    const attempt: PendingAttempt = {
      role: 'source',
      endpointId: this.roleEndpointId('source'),
      requestId: this.roleRequestId('source'),
      fileAttempted: false,
      handle: null,
    };
    // Retain the attempt before the identity await so a late allocation is
    // releasable even when the open throws.
    this.openAttempts.push(attempt);
    try {
      const binding = await identity.open({
        owner: this.input.owner,
        requestId: attempt.requestId,
        endpointId: attempt.endpointId,
        directions: ['out'],
        deadlineNativeMs: this.input.deadlineNativeMs(),
        signal: this.input.signal,
      });
      attempt.fileAttempted = true;
      const handle = await files.openSource({
        owner: this.input.owner,
        endpointId: attempt.endpointId,
        path: spec.source.path,
        cwd: this.input.cwd,
        deadlineNativeMs: this.input.deadlineNativeMs(),
        signal: this.input.signal,
      });
      attempt.handle = handle;
      this.ownedSource = {
        binding,
        endpointId: attempt.endpointId,
        requestId: attempt.requestId,
        handle,
      };
      this.sourceIdentity = handle.identity;
      this.sourceCursor = 0;
      this.refs.push(
        streamRef({
          owner: this.input.owner,
          kind: 'file-source',
          direction: 'out',
          endpointId: attempt.endpointId,
          workerIncarnation: binding.workerIncarnation,
          streamNumber: binding.streamNumber,
        }),
      );
      return null;
    } catch (error) {
      return asCopyError(error);
    }
  }

  private async openSink(): Promise<OperationError | null> {
    const { spec, files, identity, borrower } = this.input;
    if (!('path' in spec.sink)) {
      if (borrower === null) {
        return copyError(
          'CAPABILITY_UNAVAILABLE',
          'admission',
          'endpoint borrowing is not connected',
        );
      }
      const borrowed = await borrower.borrow({
        session: this.input.session,
        operationId: this.input.operationId,
        stream: spec.sink.stream,
        direction: 'in',
      });
      if (!borrowed.ok) return borrowed.error;
      if (borrowed.result.kind !== 'sink') {
        this.unexpectedBorrows.push(borrowed.result);
        return copyError(
          'ARGUMENT_INVALID',
          'admission',
          'the borrowed endpoint is not a sink',
        );
      }
      this.borrowedSink = borrowed.result;
      const alias =
        borrowed.result.path === null
          ? null
          : await this.checkAlias(borrowed.result.path, true);
      if (alias !== null) {
        return alias;
      }
      this.sinkCursor = borrowed.result.offset();
      this.sinkStart = this.sinkCursor;
      this.refs.push(borrowed.result.stream);
      return null;
    }
    if (files === null || identity === null) {
      return copyError(
        'CAPABILITY_UNAVAILABLE',
        'admission',
        'the file backend is not connected',
      );
    }
    const overwrite = spec.sink.overwrite ?? false;
    const alias = await this.checkAlias(spec.sink.path, overwrite);
    if (alias !== null) return alias;
    const attempt: PendingAttempt = {
      role: 'sink',
      endpointId: this.roleEndpointId('sink'),
      requestId: this.roleRequestId('sink'),
      fileAttempted: false,
      handle: null,
    };
    this.openAttempts.push(attempt);
    try {
      const binding = await identity.open({
        owner: this.input.owner,
        requestId: attempt.requestId,
        endpointId: attempt.endpointId,
        directions: ['in'],
        deadlineNativeMs: this.input.deadlineNativeMs(),
        signal: this.input.signal,
      });
      attempt.fileAttempted = true;
      const handle = await files.openSink({
        owner: this.input.owner,
        endpointId: attempt.endpointId,
        path: spec.sink.path,
        cwd: this.input.cwd,
        overwrite,
        deadlineNativeMs: this.input.deadlineNativeMs(),
        signal: this.input.signal,
        onWriteProgress: (facts) => {
          // A timed-out write may still land; publish only proved bytes, never
          // a retry of the unknown suffix.
          this.writtenBytes = Math.max(this.writtenBytes, facts.writtenBytes);
          this.sinkCursor = Math.max(this.sinkCursor, facts.writtenBytes);
        },
      });
      attempt.handle = handle;
      this.ownedSink = {
        binding,
        endpointId: attempt.endpointId,
        requestId: attempt.requestId,
        handle,
      };
      this.sinkCursor = 0;
      this.partialPath = handle.partialPath;
      this.refs.push(
        streamRef({
          owner: this.input.owner,
          kind: 'file-sink',
          direction: 'in',
          endpointId: attempt.endpointId,
          workerIncarnation: binding.workerIncarnation,
          streamNumber: binding.streamNumber,
        }),
      );
      return null;
    } catch (error) {
      return asCopyError(error);
    }
  }

  private async checkAlias(
    sinkPath: string,
    overwrite: boolean,
  ): Promise<OperationError | null> {
    const files = this.input.files;
    if (files === null || this.sourceIdentity === null) return null;
    let existing: FileHandleIdentity | null;
    try {
      existing = await files.targetIdentity({
        path: sinkPath,
        cwd: this.input.cwd,
        deadlineNativeMs: this.input.deadlineNativeMs(),
        signal: this.input.signal,
      });
    } catch (error) {
      return asCopyError(error);
    }
    if (existing === null) return null;
    if (this.sourceIdentity.kind === 'unknown' || existing.kind === 'unknown') {
      // Unknown identity cannot prove the files differ; refuse a destructive
      // overwrite. A non-overwriting owned sink still reports FILE_EXISTS later.
      if (overwrite) {
        return copyError(
          'ARGUMENT_INVALID',
          'admission',
          'the file identity is unavailable; refusing a destructive overwrite',
        );
      }
      return null;
    }
    if (sameFileIdentity(this.sourceIdentity, existing)) {
      return copyError(
        'ARGUMENT_INVALID',
        'admission',
        'the source and sink are the same file',
      );
    }
    return null;
  }

  /** Copies from the source cursor to the sink until EOF, cancellation or error. */
  async pump(): Promise<CopyTransferResult> {
    this.activeWork += 1;
    try {
      return await this.pumpBytes();
    } finally {
      this.activeWork -= 1;
    }
  }

  private async pumpBytes(): Promise<CopyTransferResult> {
    const hash =
      this.input.spec.hash === 'sha-256' ? createHash('sha256') : null;
    const maxBytes = Math.max(
      1,
      Math.min(
        this.input.limits.bytes.rawChunkMax,
        this.input.limits.bytes.ioReadMaxBytes,
      ),
    );
    const deadline = () => this.input.deadlineNativeMs();
    for (;;) {
      if (this.input.signal.aborted) {
        return this.failed(
          copyError('SESSION_RESET', 'running', 'the copy was revoked'),
        );
      }
      if (this.input.nowMs() >= deadline()) {
        return this.failed(
          copyError('DEADLINE_EXPIRED', 'running', 'the copy deadline elapsed'),
        );
      }
      let chunk;
      for (;;) {
        try {
          chunk =
            this.borrowedSource !== null
              ? await this.borrowedSource.read({
                  maxBytes,
                  deadlineNativeMs: deadline(),
                  signal: AbortSignal.any([
                    this.input.signal,
                    this.borrowedSource.signal,
                  ]),
                })
              : await (this.ownedSource as OwnedSource).handle.read({
                  cursor: this.sourceCursor,
                  maxBytes,
                  deadlineNativeMs: deadline(),
                  signal: this.input.signal,
                });
          break;
        } catch (error) {
          const mapped = asCopyError(error);
          // Positional file reads may be retried only after the old OS read
          // settles. An extension never discards an outstanding buffer owner.
          if (
            mapped.code === 'DEADLINE_EXPIRED' &&
            this.input.nowMs() < deadline()
          ) {
            const source = this.borrowedSource ?? this.ownedSource?.handle;
            const settled = await source?.settleIo({
              deadlineNativeMs: deadline(),
            });
            if (
              settled?.complete &&
              settled.certainty === 'proved' &&
              settled.pending.length === 0
            )
              continue;
          }
          return this.failed(mapped);
        }
      }
      if (chunk.bytes.byteLength > 0) {
        this.consumedBytes += chunk.bytes.byteLength;
        hash?.update(chunk.bytes);
        let sent = 0;
        while (sent < chunk.bytes.byteLength) {
          if (this.input.signal.aborted) {
            this.discardedBytes += chunk.bytes.byteLength - sent;
            return this.failed(
              copyError('SESSION_RESET', 'running', 'the copy was revoked'),
            );
          }
          if (this.input.nowMs() >= deadline()) {
            this.discardedBytes += chunk.bytes.byteLength - sent;
            return this.failed(
              copyError(
                'DEADLINE_EXPIRED',
                'running',
                'the copy deadline elapsed',
              ),
            );
          }
          const slice = chunk.bytes.subarray(sent);
          const startingOffset = this.sinkCursor;
          let outcome: WriteOutcome;
          try {
            outcome =
              this.borrowedSink !== null
                ? await this.borrowedSink.write({
                    writeId:
                      'copy:' +
                      this.input.operationId +
                      ':' +
                      String(this.sinkCursor),
                    offset: this.sinkCursor,
                    bytes: slice,
                    deadlineNativeMs: deadline(),
                    signal: AbortSignal.any([
                      this.input.signal,
                      this.borrowedSink.signal,
                    ]),
                  })
                : await (this.ownedSink as OwnedSink).handle.write({
                    offset: this.sinkCursor,
                    bytes: slice,
                    deadlineNativeMs: deadline(),
                    signal: this.input.signal,
                  });
          } catch (error) {
            // The write may still complete. Its suffix is not yet a proved discard.
            return this.failed(asCopyError(error));
          }
          if (outcome.kind === 'rejected') {
            const proved = outcome.acceptedBytes;
            if (proved > 0 && proved <= slice.byteLength) {
              sent += proved;
              this.sinkCursor = Math.max(
                this.sinkCursor,
                startingOffset + proved,
              );
            }
            this.writtenBytes = Math.max(
              this.writtenBytes,
              Math.max(0, outcome.writtenBytes - this.sinkStart),
            );
            if (outcome.certainty === 'proved')
              this.discardedBytes += Math.max(0, slice.byteLength - proved);
            // Preserve a write failure even when it proves a prefix. A later
            // observation may prove more bytes; it never authorizes replay.
            return this.failed(outcome.error);
          }
          if (outcome.acceptedBytes === 0) {
            this.discardedBytes += slice.byteLength;
            return this.failed(
              copyError(
                'INTERNAL',
                'write',
                'the sink accepted no bytes',
                'uncertain',
              ),
            );
          }
          sent += outcome.acceptedBytes;
          this.sinkCursor = Math.max(
            this.sinkCursor,
            startingOffset + outcome.acceptedBytes,
          );
          this.writtenBytes = Math.max(
            this.writtenBytes,
            Math.max(0, outcome.writtenBytes - this.sinkStart),
          );
        }
        this.sourceCursor += chunk.bytes.byteLength;
      }
      if (chunk.eof) break;
    }
    if (this.borrowedSink !== null) {
      let settled: FileCleanupObservation;
      try {
        settled = await this.borrowedSink.settleIo({
          deadlineNativeMs: deadline(),
        });
      } catch (error) {
        return this.failed(asCopyError(error));
      }
      this.writtenBytes = Math.max(
        this.writtenBytes,
        Math.max(0, this.borrowedSink.writtenOffset() - this.sinkStart),
      );
      if (
        !settled.complete ||
        settled.certainty !== 'proved' ||
        settled.pending.length > 0
      ) {
        return this.failed(
          copyError(
            'DEADLINE_EXPIRED',
            'write',
            'the borrowed sink still owns unsettled writes',
            'uncertain',
          ),
        );
      }
      if (this.borrowedSink.writtenOffset() < this.sinkCursor) {
        return this.failed(
          copyError(
            'ENDPOINT_BROKEN',
            'write',
            'the borrowed sink did not write the accepted prefix',
          ),
        );
      }
    }
    if (hash !== null) {
      this.candidateDigest = { algorithm: 'sha-256', hex: hash.digest('hex') };
    }
    if (this.ownedSink === null) {
      // A borrowed sink has no commit step; delivery is proved by its writes.
      this.digest = this.candidateDigest;
    }
    return this.result;
  }

  /** Publishes an owned sink. Borrowed sinks are never committed here. */
  async commitOwned(deadlineNativeMs: number): Promise<OperationError | null> {
    this.activeWork += 1;
    try {
      return await this.publishOwned(deadlineNativeMs);
    } finally {
      this.activeWork -= 1;
    }
  }

  private async publishOwned(
    deadlineNativeMs: number,
  ): Promise<OperationError | null> {
    if (this.ownedSink === null) {
      this.digest = this.candidateDigest;
      return null;
    }
    const commit = await this.ownedSink.handle.commit({
      deadlineNativeMs,
      signal: this.input.signal,
    });
    this.partialPath = commit.partialPath;
    this.committed = commit.committed
      ? true
      : commit.certainty === 'proved'
        ? false
        : null;
    if (!commit.committed) {
      this.digest = null;
      return (
        commit.error ??
        copyError(
          'INTERNAL',
          'close',
          'the sink was not committed',
          'uncertain',
        )
      );
    }
    this.digest = this.candidateDigest;
    return null;
  }

  /** Cancels an owned sink; a borrowed sink is only released. */
  async cancelOwned(deadlineNativeMs: number): Promise<void> {
    if (this.ownedSink === null) return;
    const cancelled = await this.ownedSink.handle.cancel({
      deadlineNativeMs,
      signal: new AbortController().signal,
    });
    this.partialPath = cancelled.partialPath;
    this.committed = cancelled.committed
      ? true
      : cancelled.certainty === 'proved'
        ? false
        : null;
    this.digest = null;
  }

  /**
   * Releases all resources after the transfer settles. Returns the aggregate
   * proof; an incomplete release retains its owners for a retry.
   */
  release(deadlineNativeMs: number): Promise<FileCleanupObservation> {
    if (this.released)
      return Promise.resolve({
        complete: true,
        certainty: 'proved',
        pending: [],
      });
    if (this.activeWork > 0) {
      this.cleanupPending = ['transfer:' + this.input.operationId];
      return Promise.resolve({
        complete: false,
        certainty: 'uncertain',
        pending: this.cleanupPending,
      });
    }
    if (this.releasing !== null) return this.releasing;
    const task = this.releaseOwned(deadlineNativeMs).finally(() => {
      if (this.releasing === task) this.releasing = null;
    });
    this.releasing = task;
    return task;
  }

  private async releaseOwned(
    deadlineNativeMs: number,
  ): Promise<FileCleanupObservation> {
    const pending: string[] = [];
    const retained: PendingAttempt[] = [];
    const signal = new AbortController().signal;
    const isComplete = (observed: FileCleanupObservation) =>
      observed.complete &&
      observed.certainty === 'proved' &&
      observed.pending.length === 0;
    for (const attempt of this.openAttempts) {
      let closed = !attempt.fileAttempted;
      try {
        const observation =
          attempt.handle !== null
            ? await attempt.handle.close({ deadlineNativeMs, signal })
            : attempt.fileAttempted && this.input.files !== null
              ? await this.input.files.cleanupOpen({
                  endpointId: attempt.endpointId,
                  deadlineNativeMs,
                })
              : { complete: true, certainty: 'proved' as const, pending: [] };
        closed = isComplete(observation);
        if (closed && attempt.role === 'sink' && attempt.handle !== null) {
          // Observe a completed publication without ever starting a new one.
          const fact = await (attempt.handle as FileSinkHandle).cancel({
            deadlineNativeMs,
            signal,
          });
          this.partialPath = fact.partialPath;
          this.committed = fact.committed
            ? true
            : fact.certainty === 'proved'
              ? false
              : null;
          this.writtenBytes = Math.max(this.writtenBytes, fact.bytes);
        }
        if (!closed)
          pending.push(
            ...(observation.pending.length
              ? observation.pending
              : ['file:' + attempt.endpointId]),
          );
      } catch {
        closed = false;
        pending.push('file:' + attempt.endpointId);
      }
      let identityReleased = false;
      if (closed && this.input.identity !== null) {
        try {
          // An open which threw can still have allocated a worker binding.
          identityReleased = await this.input.identity.release({
            requestId: attempt.requestId,
            endpointId: attempt.endpointId,
            deadlineNativeMs,
          });
        } catch {
          /* The exact attempt stays retained below. */
        }
      }
      if (!identityReleased) {
        retained.push(attempt);
        pending.push('identity:' + attempt.endpointId);
      }
    }
    this.openAttempts = retained;
    const releaseBorrow = async (
      borrowed: BorrowedFileEndpoint,
    ): Promise<boolean> => {
      try {
        const observed = await borrowed.release({ deadlineNativeMs });
        if (isComplete(observed)) return true;
        pending.push(
          ...(observed.pending.length
            ? observed.pending
            : ['borrow:' + borrowed.stream.endpointId]),
        );
      } catch {
        pending.push('borrow:' + borrowed.stream.endpointId);
      }
      return false;
    };
    if (
      this.borrowedSource !== null &&
      (await releaseBorrow(this.borrowedSource))
    )
      this.borrowedSource = null;
    if (
      this.borrowedSink !== null &&
      (await releaseBorrow(this.borrowedSink))
    ) {
      // Release freezes this borrow's final ledger offset before another writer
      // can take it. Late proved bytes never authorize replay of its old write.
      this.writtenBytes = Math.max(
        this.writtenBytes,
        this.borrowedSink.writtenOffset() - this.sinkStart,
      );
      this.borrowedSink = null;
    }
    const remainingBorrows: BorrowedFileEndpoint[] = [];
    for (const borrowed of this.unexpectedBorrows) {
      if (!(await releaseBorrow(borrowed))) remainingBorrows.push(borrowed);
    }
    this.unexpectedBorrows = remainingBorrows;
    this.cleanupPending = [...new Set(pending)];
    const complete = this.cleanupPending.length === 0;
    if (complete) {
      this.discardedBytes = Math.max(0, this.consumedBytes - this.writtenBytes);
      this.released = true;
      this.ownedSource = null;
      this.ownedSink = null;
    }
    return {
      complete,
      certainty: complete ? 'proved' : 'uncertain',
      pending: this.cleanupPending,
    };
  }

  private failed(error: OperationError): CopyTransferResult {
    this.digest = null;
    return {
      streams: this.refs,
      bytes: this.writtenBytes,
      digest: null,
      partialPath: this.partialPath,
      committed: this.committed,
      error,
    };
  }
}

/** Structurally identical to the broker's Outcome. */
export type CopyOutcome<T> =
  | { readonly ok: true; readonly value: T }
  | { readonly ok: false; readonly error: OperationError };

/** Collaborators the copy broker shares with the managed operation broker. */
export interface CopyBrokerServices {
  readonly diagnostics?: { error(fact: DiagnosticErrorFact): void };
  readonly registry: OperationRegistry;
  readonly admission: AdmissionService;
  readonly endpoints: Pick<EndpointRegistry, 'borrow'> | null;
  readonly files: FileEndpointBackend | null;
  readonly identity: EndpointIdentityBackend | null;
}

export interface CopyRunRequest {
  readonly session: string;
  readonly requestId: RequestId;
  readonly spec: CopySpec;
  readonly owner: Owner;
  readonly cwd: string;
  readonly configVersion: number;
  readonly limits: LimitSet;
  readonly waitMs?: number;
  readonly deadlineMs?: number;
  readonly lifetime?: Lifetime;
  readonly origin?: RunRequest['origin'];
}

/**
 * Copy-specific lifecycle broker composed by ManagedOperationBroker.
 *
 * Routing seam: ManagedOperationBroker.run sends a \`kind:'copy'\` spec here
 * before its process/backend checks; status/wait/cancel/extendDeadline fall
 * back here when the operation is not one of its process entries; list merges
 * \`list(session)\`; lookup checks \`lookup(requestId)\`; dispose merges \`pending\`.
 * Results are projected into OperationStatus with \`copyResult\`.
 */
export interface CopyOperationBroker {
  run(request: CopyRunRequest): Promise<CopyOutcome<RunResult>>;
  status(operationId: string): OperationStatus | null;
  wait(input: {
    readonly session: string;
    readonly operation: string;
    readonly timeoutMs?: number;
    readonly afterVersion?: number;
  }): Promise<CopyOutcome<WaitResult>>;
  cancel(input: {
    readonly session: string;
    readonly operation: string;
  }): Promise<CopyOutcome<CancelToolResult>>;
  extendDeadline(input: {
    readonly session: string;
    readonly operation: string;
    readonly totalMsFromAdmission: number;
  }): Promise<
    CopyOutcome<{ readonly deadlineAt: string; readonly accepted: boolean }>
  >;
  list(session: string): OperationStatus[];
  lookup(requestId: string): OperationStatus | null;
  /** Internal upgrade-drain subject source; no reconciliation or side effects. */
  drainSource(): DrainSubjectSource;
  dispose(): Promise<{ readonly pending: string[] }>;
}
