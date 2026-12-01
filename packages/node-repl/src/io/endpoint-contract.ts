/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Internal seams for standalone file endpoints. These are host-internal
 * collaborator contracts, not public wire shapes: the public endpoint records
 * stay in types.ts and the API contract.
 *
 * Two authorities are kept apart on purpose. Stream numbers come only from the
 * worker, so an endpoint can never be minted locally. File bytes come only from
 * the host file backend, so the registry never performs filesystem effects.
 */

import type {
  ExactU64,
  FileSink,
  FileSource,
  OperationError,
  Owner,
  RequestId,
  StreamDirection,
  WorkerIncarnation,
} from './types.js';
import type { WriteOutcome } from './process-contract.js';
import type {
  NativeClockCapability,
  NativeMilliseconds,
} from './process-contract.js';

/** The allocation a worker hands back for one standalone endpoint. */
export interface EndpointBinding {
  readonly workerIncarnation: WorkerIncarnation;
  /**
   * One number per endpoint; a duplex binding uses it for both directions.
   * Numbers are unique within one worker incarnation, never across unrelated
   * workers, and are never returned to the allocator.
   */
  readonly streamNumber: ExactU64;
}

/**
 * Worker-owned endpoint identity. The worker allocates the number from the same
 * monotonic per-incarnation allocator as process streams and refuses an
 * exhausted ceiling; the broker never invents a value.
 */
export interface EndpointIdentityBackend {
  /** Native continuous clock; endpoint deadlines never use wall time. */
  clock(): {
    readonly capability: NativeClockCapability;
    nowMs(): NativeMilliseconds;
  };
  open(input: {
    /**
     * The expected owner the adapter compares against the owner the worker
     * emits in its OPEN record. It is never serialized into endpoint-open: the
     * worker supplies its own bootstrap-handshake owner, and the registry never
     * treats a worker-supplied owner as registry authority.
     */
    readonly owner: Owner;
    readonly requestId: RequestId;
    readonly endpointId: string;
    readonly directions: readonly StreamDirection[];
    readonly deadlineNativeMs: number;
    readonly signal: AbortSignal;
  }): Promise<EndpointBinding>;
  /**
   * Idempotent and not cancellable: a revoked open signal never vetoes returning
   * a native identity to its owner. Numbers stay permanently allocated.
   */
  release(input: {
    /** The endpoint's admission requestId; the worker registry is keyed by it. */
    readonly requestId: RequestId;
    readonly endpointId: string;
    readonly deadlineNativeMs: number;
  }): Promise<boolean>;
}

/**
 * Stable identity of an opened file handle, used to refuse a destructive sink
 * that would alias its own source. Device/inode and file ids are decimal strings
 * because the native 64-bit values exceed the exact JSON integer range.
 * `unknown` never compares equal and never authorizes a destructive
 * same-source overwrite: identity that cannot be proved is not identity.
 */
export type FileHandleIdentity =
  | {
      readonly kind: 'posix';
      readonly device: string;
      readonly inode: string;
    }
  | {
      readonly kind: 'windows';
      readonly volumeSerial: string;
      readonly fileId: string;
    }
  | { readonly kind: 'unknown' };

export function sameFileIdentity(
  left: FileHandleIdentity,
  right: FileHandleIdentity,
): boolean {
  if (left.kind === 'unknown' || right.kind === 'unknown') {
    return false;
  }
  if (left.kind === 'posix' && right.kind === 'posix') {
    return left.device === right.device && left.inode === right.inode;
  }
  if (left.kind === 'windows' && right.kind === 'windows') {
    return (
      left.volumeSerial === right.volumeSerial && left.fileId === right.fileId
    );
  }
  return false;
}

/**
 * Bounded cleanup observation for one handle. There is no invented OS scope: a
 * close or cancel that cannot finish before its deadline returns `complete:false`
 * with the retained identity in `pending`, and the registry keeps that handle
 * reachable and retryable instead of claiming release.
 */
export interface FileCleanupObservation {
  readonly complete: boolean;
  readonly certainty: 'proved' | 'uncertain';
  readonly pending: readonly string[];
}

export interface FileReadOutcome {
  readonly bytes: Uint8Array;
  /** True exactly when this read observed the end of the file. */
  readonly eof: boolean;
}

/** An opened source handle. The observed read count is authoritative, not a size. */
export interface FileSourceHandle {
  /** The public reference declares this member; the handle never re-declares it. */
  readonly path: FileSource['path'];
  readonly identity: FileHandleIdentity;
  /** Observe outstanding reads without closing a borrowed source. */
  settleIo(input: {
    readonly deadlineNativeMs: number;
  }): Promise<FileCleanupObservation>;
  read(input: {
    readonly cursor: ExactU64;
    readonly maxBytes: number;
    readonly deadlineNativeMs: number;
    readonly signal: AbortSignal;
  }): Promise<FileReadOutcome>;
  close(input: {
    readonly deadlineNativeMs: number;
    readonly signal: AbortSignal;
  }): Promise<FileCleanupObservation>;
}

/**
 * Commit outcome. `committed:false` retains the partial file and the exact known
 * byte count; the registry never deletes a user file and never claims atomicity
 * it did not observe. `certainty` is `uncertain` when the OS byte count could not
 * be proved.
 */
export interface FileSinkCommit {
  readonly committed: boolean;
  readonly bytes: ExactU64;
  readonly partialPath: string | null;
  readonly certainty: 'proved' | 'uncertain';
  readonly error: OperationError | null;
}

/** An opened sink handle. Writes report exact prefixes through WriteOutcome. */
export interface FileSinkHandle {
  /** The public reference declares this member; the handle never re-declares it. */
  readonly path: FileSink['path'];
  readonly partialPath: string | null;
  readonly identity: FileHandleIdentity;
  /** Observe outstanding writes without closing or publishing a borrowed sink. */
  settleIo(input: {
    readonly deadlineNativeMs: number;
  }): Promise<FileCleanupObservation>;
  write(input: {
    readonly offset: ExactU64;
    readonly bytes: Uint8Array;
    readonly deadlineNativeMs: number;
    readonly signal: AbortSignal;
  }): Promise<WriteOutcome>;
  /** Commits by same-volume rename where supported; otherwise reports partial. */
  commit(input: {
    readonly deadlineNativeMs: number;
    readonly signal: AbortSignal;
  }): Promise<FileSinkCommit>;
  /**
   * Stops the writer without committing; the partial file stays on disk. Bounded:
   * an unfinished cancel reports `complete:false` and the handle stays owned.
   */
  cancel(input: {
    readonly deadlineNativeMs: number;
    readonly signal: AbortSignal;
  }): Promise<FileSinkCommit>;
  /** Releases the handle after commit or cancel, bounded like any cleanup step. */
  close(input: {
    readonly deadlineNativeMs: number;
    readonly signal: AbortSignal;
  }): Promise<FileCleanupObservation>;
}

export interface FileEndpointCapabilities {
  readonly fileSource: boolean;
  readonly fileSink: boolean;
  readonly detail: string | null;
}

/**
 * Host file backend. The host provides the concrete implementation; there is no
 * in-process fallback in production. A registry without this backend refuses
 * endpoint creation instead of opening a file itself.
 */
export interface FileEndpointBackend {
  capabilities(): FileEndpointCapabilities;
  /** Read-only identity of the current target, null when it does not exist. */
  targetIdentity(input: {
    readonly path: string;
    readonly cwd: string;
    readonly deadlineNativeMs: number;
    readonly signal: AbortSignal;
  }): Promise<FileHandleIdentity | null>;
  /**
   * Reconcile an open that timed out or threw. A handle that becomes reachable
   * later is closed by the backend, never dropped. The registry calls this after
   * any failed open before it releases capacity or resolves, and never infers
   * "no handle" from an exception. Bounded by the monotonic deadline.
   */
  cleanupOpen(input: {
    readonly endpointId: string;
    readonly deadlineNativeMs: number;
  }): Promise<FileCleanupObservation>;
  openSource(input: {
    readonly owner: Owner;
    readonly endpointId: string;
    readonly path: string;
    /** Captured session cwd; a relative path resolves against it. */
    readonly cwd: string;
    readonly deadlineNativeMs: number;
    readonly signal: AbortSignal;
  }): Promise<FileSourceHandle>;
  openSink(input: {
    readonly owner: Owner;
    readonly endpointId: string;
    readonly path: string;
    readonly cwd: string;
    readonly overwrite: boolean;
    readonly deadlineNativeMs: number;
    readonly signal: AbortSignal;
    /**
     * Monotone cumulative counts the OS has already proved, including after a
     * write call timed out. The registry advances its exact proved prefix from
     * this fact and never replays bytes because of it.
     */
    readonly onWriteProgress?: (facts: {
      readonly writtenBytes: ExactU64;
      readonly discardedBytes: ExactU64;
    }) => void;
  }): Promise<FileSinkHandle>;
}
