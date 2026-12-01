/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Bounded write-ID bookkeeping for one input direction.
 *
 * Bookkeeping is reserved before any byte is accepted. A retried ID with
 * identical content returns its original acknowledgement; a different request
 * under the same ID is a conflict, an offset below the published replay horizon
 * is expired, and an uncertain write is never replayed. Retained
 * acknowledgements are evicted under the configured count and byte caps, oldest
 * first, and an in-flight reservation is never evicted.
 */

import { createHash } from 'node:crypto';

import type {
  ByteCounters,
  ExactU64,
  LimitSet,
  OperationError,
  Owner,
} from './types.js';

/** Declared bookkeeping cost of one retained acknowledgement, in bytes. */
export const WRITE_RECORD_BYTES = 256;

interface SharedRecord {
  readonly ledger: WriteLedger;
  readonly writeId: string;
}

/**
 * Records charged to one session or one broker, in reservation order across
 * every ledger in that scope, so the oldest completed one evicts first.
 */
type SharedBudget = Set<SharedRecord>;

const sharedBudgets = new Map<string, SharedBudget>();

export interface WriteAcknowledgement {
  readonly acceptedBytes: ExactU64;
  readonly nextOffset: ExactU64;
  /** Cumulative bytes handed to the OS endpoint, not this request's delta. */
  readonly writtenBytes: ExactU64;
  readonly peerRead: ExactU64 | null;
}

export type WriteBegin =
  | { readonly kind: 'fresh'; readonly writeId: string }
  | {
      readonly kind: 'replay';
      readonly writeId: string;
      readonly acknowledgement: WriteAcknowledgement;
    }
  | { readonly kind: 'rejected'; readonly error: OperationError };

export type WriteSettlement =
  | {
      readonly kind: 'settled';
      readonly acknowledgement: WriteAcknowledgement;
    }
  | { readonly kind: 'rejected'; readonly error: OperationError };

export type FenceResult =
  | { readonly kind: 'queued'; readonly finalOffset: ExactU64 }
  | { readonly kind: 'applied'; readonly finalOffset: ExactU64 }
  | { readonly kind: 'rejected'; readonly error: OperationError };

/** Exact outcome of one failed native write, reported by the backend. */
export interface WriteRejectInput {
  /** Exact known prefix taken before the failure; zero is a fact. */
  readonly acceptedBytes: ExactU64;
  /** Cumulative native written bytes, never a per-request delta. */
  readonly writtenBytes: ExactU64;
  readonly certainty: 'proved' | 'uncertain';
  readonly error: OperationError;
}

export type WriteRejectResult =
  | {
      readonly kind: 'recorded';
      /** Exact bytes this call advanced by (zero when acceptance is unknown). */
      readonly acceptedBytes: ExactU64;
      readonly nextOffset: ExactU64;
      readonly writtenBytes: ExactU64;
      readonly certainty: 'proved' | 'uncertain';
      /** Retained verbatim for an identical-ID retry. */
      readonly error: OperationError;
      readonly counters: ByteCounters;
    }
  | { readonly kind: 'rejected'; readonly error: OperationError };

interface WriteRecord {
  readonly writeId: string;
  readonly offset: ExactU64;
  readonly length: number;
  readonly digest: string;
  state: 'in-flight' | 'acknowledged' | 'rejected' | 'uncertain';
  acknowledgement: WriteAcknowledgement | null;
  error: OperationError | null;
  rejection: WriteRejectInput | null;
}

function writeError(
  code: OperationError['code'],
  message: string,
  extra: Partial<OperationError> = {},
): OperationError {
  return { code, phase: 'write', message, retryable: false, ...extra };
}

export class WriteLedger {
  /** Insertion order of retained records; the oldest completed one evicts first. */
  private readonly order: string[] = [];
  private readonly records = new Map<string, WriteRecord>();
  private readonly countersState: ByteCounters = {
    accepted: 0,
    written: 0,
    peerRead: null,
    retained: 0,
    discarded: 0,
  };
  private nextExpectedOffset: ExactU64 = 0;
  private reservedBytes = 0;
  private fencedAt: ExactU64 | null = null;
  private fenceState: 'queued' | 'applied' | null = null;
  /** Set when a failed write left its acceptance unknown: no fresh write may start. */
  private unknownTail: WriteRejectInput | null = null;
  /** Session and broker byte caps, each with the key of its shared budget. */
  private readonly scopes: ReadonlyArray<{
    readonly key: string;
    readonly cap: number;
    readonly dimension: string;
  }>;
  /** This ledger's entries in the shared budgets, by writeId. */
  private readonly shared = new Map<string, SharedRecord>();

  /**
   * The accepted prefix this direction starts at. Zero for every ordinary
   * operation; a test-pinned native stdin seed (BYT-11.1) passes the same
   * value the worker was seeded with, so the fence at the exact ceiling is
   * exercised without writing 2^53 bytes.
   */
  constructor(
    private readonly limits: LimitSet,
    owner: Readonly<Owner> | null = null,
    initialOffset: ExactU64 = 0,
  ) {
    this.nextExpectedOffset = initialOffset;
    this.scopes =
      owner === null
        ? []
        : [
            {
              key: JSON.stringify([
                owner.hostId,
                owner.brokerInstance,
                owner.sessionId,
              ]),
              cap: limits.writes.bytesPerSession,
              dimension: 'writes.bytesPerSession',
            },
            {
              key: JSON.stringify([owner.hostId, owner.brokerInstance]),
              cap: limits.writes.bytesGlobal,
              dimension: 'writes.bytesGlobal',
            },
          ];
  }

  get oldestReplayableOffset(): ExactU64 | null {
    let oldest: number | null = null;
    for (const record of this.records.values()) {
      if (record.acknowledgement === null) {
        continue;
      }
      if (oldest === null || record.offset < oldest) {
        oldest = record.offset;
      }
    }
    return oldest;
  }

  get retainedRecords(): number {
    return this.records.size;
  }

  get writeFence(): 'queued' | 'applied' | null {
    return this.fenceState;
  }

  counters(): ByteCounters {
    const horizon = this.oldestReplayableOffset;
    // A timed-out write may later have a proved OS completion. Publish that
    // known lower bound without rewriting its retained uncertain reply or
    // permitting a fresh write after the unknown tail. In-flight reservations
    // still wait for their ordinary acknowledgement before publication.
    const accepted =
      this.unknownTail === null
        ? this.countersState.accepted
        : Math.max(
            this.countersState.accepted,
            this.countersState.written + this.countersState.discarded,
          );
    return {
      ...this.countersState,
      accepted,
      // Native progress may arrive before its write acknowledgement. Publish
      // only the acknowledged prefix until that reservation settles.
      written: Math.min(this.countersState.written, accepted),
      discarded: Math.min(
        this.countersState.discarded,
        Math.max(0, accepted - this.countersState.written),
      ),
      retained:
        horizon === null ? 0 : Math.max(0, this.nextExpectedOffset - horizon),
    };
  }

  /** Observe cumulative native progress without changing any retained reply. */
  observeProgress(
    writtenBytes: number,
    discardedBytes: number,
  ): OperationError | null {
    let possibleEnd = this.nextExpectedOffset;
    for (const record of this.records.values()) {
      if (record.state !== 'acknowledged')
        possibleEnd = Math.max(possibleEnd, record.offset + record.length);
    }
    if (
      !Number.isSafeInteger(writtenBytes) ||
      !Number.isSafeInteger(discardedBytes) ||
      writtenBytes < 0 ||
      discardedBytes < 0 ||
      writtenBytes + discardedBytes > possibleEnd
    ) {
      return writeError(
        'PROTOCOL_VIOLATION',
        'Native input progress exceeds the owned input prefix.',
        { certainty: 'uncertain' },
      );
    }
    // Different control records may contain older snapshots. Never regress a
    // fact or reinterpret a retained write reply using a later observation.
    const written = Math.max(this.countersState.written, writtenBytes);
    const discarded = Math.max(this.countersState.discarded, discardedBytes);
    if (written + discarded > possibleEnd)
      return writeError(
        'PROTOCOL_VIOLATION',
        'Native input progress contains contradictory written and discarded prefixes.',
        { certainty: 'uncertain' },
      );
    this.countersState.written = written;
    this.countersState.discarded = discarded;
    return null;
  }

  /** Reserve bookkeeping and decide whether this request may touch the OS. */
  begin(input: {
    readonly writeId: string;
    readonly offset: ExactU64;
    readonly bytes: Uint8Array;
  }): WriteBegin {
    if (
      typeof input.writeId !== 'string' ||
      input.writeId.length === 0 ||
      Buffer.byteLength(input.writeId, 'utf8') >
        this.limits.writes.writeIdMaxBytes
    ) {
      return {
        kind: 'rejected',
        error: writeError(
          'ARGUMENT_INVALID',
          'writeId must be 1..128 UTF-8 bytes',
          { dimension: 'writes.writeIdMaxBytes' },
        ),
      };
    }
    if (input.bytes.byteLength === 0) {
      return {
        kind: 'rejected',
        error: writeError('ARGUMENT_INVALID', 'a write must be non-empty'),
      };
    }
    if (this.fencedAt !== null && input.offset >= this.fencedAt) {
      return {
        kind: 'rejected',
        error: writeError(
          'STREAM_CLOSED',
          'the input writer is fenced; no further bytes are accepted',
        ),
      };
    }
    const digest = createHash('sha-256').update(input.bytes).digest('hex');
    const existing = this.records.get(input.writeId);
    if (existing !== undefined) {
      if (
        existing.offset !== input.offset ||
        existing.length !== input.bytes.byteLength ||
        existing.digest !== digest
      ) {
        return {
          kind: 'rejected',
          error: writeError(
            'REQUEST_CONFLICT',
            'writeId was already used for different content',
          ),
        };
      }
      if (existing.state === 'in-flight') {
        return {
          kind: 'rejected',
          error: writeError(
            'REQUEST_CONFLICT',
            'the original write is still in flight',
            { retryable: true },
          ),
        };
      }
      if (existing.state === 'uncertain') {
        return {
          kind: 'rejected',
          error:
            existing.error ??
            writeError('INTERNAL', 'the original write outcome is uncertain', {
              certainty: 'uncertain',
            }),
        };
      }
      if (existing.state === 'rejected') {
        // Same ID, same content: the original failure, never a replay of an
        // effect the backend did not complete.
        return {
          kind: 'rejected',
          error:
            existing.error ??
            writeError('INTERNAL', 'the original write was rejected'),
        };
      }
      return {
        kind: 'replay',
        writeId: input.writeId,
        acknowledgement: {
          ...(existing.acknowledgement as WriteAcknowledgement),
        },
      };
    }

    if (this.unknownTail !== null) {
      // A previous failure left an unknown accepted tail. No fresh write can be
      // placed after a prefix this ledger cannot name.
      return { kind: 'rejected', error: { ...this.unknownTail.error } };
    }

    for (const record of this.records.values()) {
      if (record.state === 'in-flight') {
        return {
          kind: 'rejected',
          error: writeError(
            'REQUEST_CONFLICT',
            'another write is still in flight on this direction',
            { retryable: true },
          ),
        };
      }
    }
    const horizon = this.oldestReplayableOffset;
    if (horizon !== null && input.offset < horizon) {
      return {
        kind: 'rejected',
        error: writeError(
          'WRITE_RETRY_EXPIRED',
          'the retry horizon has passed this offset',
          { dimension: 'writes.retainedPerDirection' },
        ),
      };
    }
    if (input.offset !== this.nextExpectedOffset) {
      return {
        kind: 'rejected',
        error: writeError(
          'STREAM_OFFSET_MISMATCH',
          'the write offset does not continue the accepted prefix',
        ),
      };
    }
    const refused = this.reserve(WRITE_RECORD_BYTES);
    if (refused !== null) {
      return {
        kind: 'rejected',
        error: writeError(
          'CAPACITY_EXCEEDED',
          'no bounded write bookkeeping is available',
          { retryable: true, dimension: refused },
        ),
      };
    }
    const shared = { ledger: this, writeId: input.writeId };
    for (const scope of this.scopes) {
      const budget = sharedBudgets.get(scope.key) ?? new Set<SharedRecord>();
      sharedBudgets.set(scope.key, budget.add(shared));
      this.shared.set(input.writeId, shared);
    }
    this.records.set(input.writeId, {
      writeId: input.writeId,
      offset: input.offset,
      length: input.bytes.byteLength,
      digest,
      state: 'in-flight',
      acknowledgement: null,
      error: null,
      rejection: null,
    });
    this.order.push(input.writeId);
    return { kind: 'fresh', writeId: input.writeId };
  }

  /** Record the exact acknowledgement, including a partial write. */
  settle(
    writeId: string,
    acknowledgement: WriteAcknowledgement,
  ): WriteSettlement {
    const record = this.records.get(writeId);
    if (record === undefined || record.state !== 'in-flight') {
      return {
        kind: 'rejected',
        error: writeError(
          'INTERNAL',
          'the write acknowledgement has no in-flight reservation',
          { certainty: 'uncertain' },
        ),
      };
    }
    if (
      !Number.isSafeInteger(acknowledgement.acceptedBytes) ||
      acknowledgement.acceptedBytes <= 0 ||
      acknowledgement.acceptedBytes > record.length ||
      !Number.isSafeInteger(acknowledgement.nextOffset) ||
      acknowledgement.nextOffset !==
        record.offset + acknowledgement.acceptedBytes ||
      !Number.isSafeInteger(acknowledgement.writtenBytes) ||
      acknowledgement.writtenBytes < 0 ||
      acknowledgement.writtenBytes > acknowledgement.nextOffset ||
      (acknowledgement.peerRead !== null &&
        (!Number.isSafeInteger(acknowledgement.peerRead) ||
          acknowledgement.peerRead < (this.countersState.peerRead ?? 0) ||
          acknowledgement.peerRead > acknowledgement.writtenBytes))
    ) {
      return {
        kind: 'rejected',
        error: writeError(
          'INTERNAL',
          'the acknowledgement is not an exact prefix with consistent cumulative counters',
          { certainty: 'uncertain' },
        ),
      };
    }
    record.state = 'acknowledged';
    record.acknowledgement = { ...acknowledgement };
    this.nextExpectedOffset = acknowledgement.nextOffset;
    this.countersState.accepted += acknowledgement.acceptedBytes;
    this.countersState.written = Math.max(
      this.countersState.written,
      acknowledgement.writtenBytes,
    );
    this.countersState.retained += acknowledgement.acceptedBytes;
    if (acknowledgement.peerRead !== null) {
      this.countersState.peerRead = acknowledgement.peerRead;
    }
    this.evict();
    return { kind: 'settled', acknowledgement: { ...record.acknowledgement } };
  }

  /** Mark a failed write as uncertain; it is never replayed. */
  uncertain(writeId: string, error: OperationError): void {
    const record = this.records.get(writeId);
    if (record === undefined || record.state !== 'in-flight') {
      return;
    }
    record.state = 'uncertain';
    record.error = { ...error, certainty: 'uncertain' };
    this.unknownTail = {
      acceptedBytes: 0,
      writtenBytes: this.countersState.written,
      certainty: 'uncertain',
      error: record.error,
    };
    this.evict();
  }

  /**
   * Record the exact outcome of a failed native write.
   *
   * The known accepted prefix always advances the append-only offset, for a
   * proved and for an uncertain outcome alike, so accepted bytes are never
   * forgotten. The error is retained for an identical-ID retry and never
   * replayed. An uncertain outcome additionally marks the remaining tail as
   * unknown, which blocks every fresh write until the direction ends; a proved
   * outcome leaves the offset usable for an exact continuation.
   */
  reject(writeId: string, input: WriteRejectInput): WriteRejectResult {
    const record = this.records.get(writeId);
    if (record === undefined || record.state !== 'in-flight') {
      return {
        kind: 'rejected',
        error: writeError(
          'INTERNAL',
          'the write rejection has no in-flight reservation',
          { certainty: 'uncertain' },
        ),
      };
    }
    const { acceptedBytes, writtenBytes, certainty, error } = input;
    const ceiling = this.nextExpectedOffset + acceptedBytes;
    if (
      !Number.isSafeInteger(acceptedBytes) ||
      acceptedBytes < 0 ||
      acceptedBytes > record.length ||
      !Number.isSafeInteger(writtenBytes) ||
      writtenBytes < 0 ||
      writtenBytes > ceiling ||
      (certainty !== 'proved' && certainty !== 'uncertain')
    ) {
      return {
        kind: 'rejected',
        error: writeError(
          'INTERNAL',
          'the write rejection is not an exact prefix with cumulative counters',
          { certainty: 'uncertain' },
        ),
      };
    }
    // Cumulative native progress never regresses, whatever snapshot arrives.
    this.countersState.written = Math.max(
      this.countersState.written,
      writtenBytes,
    );
    if (certainty === 'uncertain') {
      record.state = 'uncertain';
      record.error = { ...error, certainty: 'uncertain' };
      // The known prefix is still a fact: publish it. Only the suffix beyond it
      // is unknown, and that tail blocks every fresh write.
      this.nextExpectedOffset += acceptedBytes;
      this.countersState.accepted += acceptedBytes;
      this.unknownTail = {
        acceptedBytes,
        writtenBytes,
        certainty,
        error: record.error,
      };
      this.evict();
      return {
        kind: 'recorded',
        acceptedBytes,
        nextOffset: this.nextExpectedOffset,
        writtenBytes: this.countersState.written,
        certainty: 'uncertain',
        error: { ...record.error },
        counters: this.counters(),
      };
    }
    record.state = 'rejected';
    record.error = { ...error, certainty: 'proved' };
    record.rejection = {
      acceptedBytes,
      writtenBytes,
      certainty: 'proved',
      error: record.error,
    };
    this.nextExpectedOffset += acceptedBytes;
    this.countersState.accepted += acceptedBytes;
    this.evict();
    return {
      kind: 'recorded',
      acceptedBytes,
      nextOffset: this.nextExpectedOffset,
      writtenBytes: this.countersState.written,
      certainty: 'proved',
      error: { ...record.error },
      counters: this.counters(),
    };
  }

  /** Record a local writer fence at the exact final offset. */
  requestFence(finalOffset: ExactU64): FenceResult {
    if (this.fenceState !== null) {
      // Retrying the same fence is idempotent; a different offset conflicts.
      if (finalOffset === this.fencedAt) {
        return { kind: this.fenceState, finalOffset };
      }
      return {
        kind: 'rejected',
        error: writeError(
          'REQUEST_CONFLICT',
          'the input writer is already fenced at a different offset',
        ),
      };
    }
    if (!Number.isSafeInteger(finalOffset) || finalOffset < 0) {
      return {
        kind: 'rejected',
        error: writeError(
          'ARGUMENT_INVALID',
          'finalOffset must be an exact byte count',
        ),
      };
    }
    if (finalOffset !== this.nextExpectedOffset) {
      return {
        kind: 'rejected',
        error: writeError(
          'STREAM_OFFSET_MISMATCH',
          'finalOffset does not equal the accepted input prefix',
        ),
      };
    }
    this.fencedAt = finalOffset;
    this.fenceState = 'queued';
    return { kind: 'queued', finalOffset };
  }

  /** The backend applied the fence after every accepted byte was written or discarded. */
  fenceApplied(): void {
    if (this.fenceState === 'queued') {
      this.fenceState = 'applied';
    }
  }

  get fencedFinalOffset(): ExactU64 | null {
    return this.fencedAt;
  }

  /** Reserve bookkeeping under every cap; the refusing cap's dimension, or null. */
  private reserve(bytes: number): string | null {
    if (this.limits.writes.retainedPerDirection <= 0)
      return 'writes.retainedPerDirection';
    if (this.limits.writes.bytesPerDirection < bytes)
      return 'writes.bytesPerDirection';
    for (const scope of this.scopes)
      if (scope.cap < bytes) return scope.dimension;
    while (this.order.length >= this.limits.writes.retainedPerDirection) {
      // Only completed records evict; every remaining slot being in flight means
      // no bounded reservation exists, so the write is refused before effects.
      if (!this.evictOne()) {
        return 'writes.retainedPerDirection';
      }
    }
    while (this.reservedBytes + bytes > this.limits.writes.bytesPerDirection) {
      if (!this.evictOne()) {
        return 'writes.bytesPerDirection';
      }
    }
    for (const scope of this.scopes) {
      const budget = sharedBudgets.get(scope.key);
      while (
        budget !== undefined &&
        budget.size * WRITE_RECORD_BYTES + bytes > scope.cap
      ) {
        // The oldest completed record in the scope, whichever ledger holds it.
        let oldest: SharedRecord | null = null;
        for (const shared of budget) {
          if (shared.ledger.completed(shared.writeId)) {
            oldest = shared;
            break;
          }
        }
        if (oldest === null) return scope.dimension;
        oldest.ledger.drop(oldest.writeId);
      }
    }
    this.reservedBytes += bytes;
    return null;
  }

  /** Evict the oldest completed record. False when only in-flight records remain. */
  private evictOne(): boolean {
    for (const writeId of this.order) {
      if (this.completed(writeId)) {
        this.drop(writeId);
        return true;
      }
    }
    return false;
  }

  /** A retained record that is no longer in flight, so eviction may take it. */
  private completed(writeId: string): boolean {
    const state = this.records.get(writeId)?.state;
    return state !== undefined && state !== 'in-flight';
  }

  /** Forget one retained record here and in every shared budget. */
  private drop(writeId: string): void {
    const index = this.order.indexOf(writeId);
    if (index !== -1) this.order.splice(index, 1);
    this.records.delete(writeId);
    this.reservedBytes = Math.max(0, this.reservedBytes - WRITE_RECORD_BYTES);
    const shared = this.shared.get(writeId);
    if (shared === undefined) return;
    this.shared.delete(writeId);
    for (const scope of this.scopes) {
      const budget = sharedBudgets.get(scope.key);
      budget?.delete(shared);
      if (budget?.size === 0) sharedBudgets.delete(scope.key);
    }
  }

  /**
   * Release every retained record and its shared-budget entry. A closed
   * connection or operation must not leave budget entries behind for the
   * process lifetime; no further write is accepted afterwards.
   */
  dispose(): void {
    for (const writeId of [...this.records.keys()]) this.drop(writeId);
  }

  private evict(): void {
    while (
      this.order.length > this.limits.writes.retainedPerDirection ||
      this.reservedBytes > this.limits.writes.bytesPerDirection
    ) {
      if (!this.evictOne()) {
        return;
      }
    }
  }
}
