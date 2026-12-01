import type {
  FileCleanupObservation,
  FileHandleIdentity,
  FileReadOutcome,
} from './endpoint-contract.js';
import type { WriteOutcome } from './process-contract.js';
import type { ExactU64, StreamRef } from './types.js';

export interface BorrowIoWindow {
  readonly deadlineNativeMs: number;
  readonly signal: AbortSignal;
}

interface BorrowedEndpointBase {
  readonly stream: StreamRef;
  /** File target path; null for a non-file byte endpoint. */
  readonly path: string | null;
  /** Endpoint owner close/reset/deadline revokes this consumer. */
  readonly signal: AbortSignal;
  /** Idempotent; keeps the borrow reserved while I/O settlement is unproved. */
  release(input: {
    readonly deadlineNativeMs: number;
  }): Promise<FileCleanupObservation>;
}

export interface BorrowedFileSource extends BorrowedEndpointBase {
  readonly kind: 'source';
  /** Null for a non-file source, which cannot alias an owned file target. */
  readonly identity: FileHandleIdentity | null;
  offset(): ExactU64;
  /** Observe a timed-out positional read before retrying after an extension. */
  settleIo(input: {
    readonly deadlineNativeMs: number;
  }): Promise<FileCleanupObservation>;
  read(
    input: BorrowIoWindow & { readonly maxBytes: number },
  ): Promise<FileReadOutcome>;
}

export interface BorrowedFileSink extends BorrowedEndpointBase {
  readonly kind: 'sink';
  offset(): ExactU64;
  /** OS-written prefix, frozen for this borrow when release proves settlement. */
  writtenOffset(): ExactU64;
  settleIo(input: {
    readonly deadlineNativeMs: number;
  }): Promise<FileCleanupObservation>;
  /** Uses the endpoint's existing offset and write ledger; no fresh replay authority. */
  write(
    input: BorrowIoWindow & {
      readonly writeId: string;
      readonly offset: ExactU64;
      readonly bytes: Uint8Array;
    },
  ): Promise<WriteOutcome>;
}

export type BorrowedFileEndpoint = BorrowedFileSource | BorrowedFileSink;
