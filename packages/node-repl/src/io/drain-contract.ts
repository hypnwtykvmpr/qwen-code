/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/** Internal upgrade-drain seam. No controller, storage or tool implementation. */
import type {
  BrokerInstance,
  CleanupScope,
  DrainMode,
  DrainState,
  DrainStatus,
  ErrorCode,
  ExactU64,
  Iso8601,
  OperationId,
  OperationState,
  Owner,
  RequestId,
  RetryTimestamp,
  TerminalState,
  WorkerIncarnation,
} from './types.js';

export interface DrainBeginInput {
  readonly requestId: RequestId;
  readonly deadlineMs: number;
  readonly onDeadline: DrainMode;
}

/** IDs are bounded opaque identities; epoch is local to this broker instance. */
export interface DrainIdentity {
  readonly installationId: string;
  readonly brokerInstance: BrokerInstance;
  readonly epoch: string;
  readonly drainId: string;
  readonly requestId: RequestId;
}

/** All sizes/counts are validated exact safe integers before reservation. */
export interface DrainBounds {
  readonly maxRecords: number;
  readonly maxTargets: number;
  readonly maxRecordBytes: number;
  readonly maxStoreBytes: number;
  readonly resultMaxBytes: number;
  readonly errorMaxBytes: number;
  readonly paginationMax: number;
  readonly requestRetentionMs: number;
}

/** UTC is descriptive; only continuousMs determines a live deadline. */
export interface DrainClockSample {
  readonly continuousMs: number;
  readonly at: Iso8601;
  readonly retryTimestamp: RetryTimestamp;
}

/** Error text is bounded and sanitized; no raw errors, paths or native tokens. */
export interface DrainFailure {
  readonly code: ErrorCode;
  readonly phase: 'admission' | 'drain' | 'lookup' | 'cleanup';
  readonly message: string;
  readonly retryable: boolean;
  readonly certainty: 'proved' | 'uncertain';
  readonly retryAfterMs?: number;
  readonly drainId?: string;
  readonly dimension?: string;
  readonly alternatives?: readonly string[];
  /** Internal recovery context; public error serialization needs its own adapter. */
  readonly retained: Readonly<DrainStatus> | null;
}

export type DrainResult<T> =
  | { readonly ok: true; readonly value: T }
  | { readonly ok: false; readonly error: DrainFailure };

/**
 * Only managed OperationId subjects: never evaluation, endpoint or session IDs.
 * Null incarnation at capture permits only that same owner's later launch
 * handoff; it is not authority to match an arbitrary current worker.
 */
export interface DrainTarget {
  readonly producer: 'managed' | 'copy';
  readonly kind: 'spawn' | 'pipeline' | 'shell' | 'cmd-file' | 'copy';
  readonly operationId: OperationId;
  readonly requestId: RequestId;
  readonly owner: Readonly<Owner>;
  readonly workerIncarnation: WorkerIncarnation | null;
}

export type DrainTargetObservation =
  | {
      readonly kind: 'observed';
      readonly target: DrainTarget;
      readonly state: OperationState;
      readonly terminal: TerminalState | null;
      /** Durable resolution AND owning holds released, not just native proof. */
      readonly lifecycleResolved: boolean;
      readonly cleanup: {
        readonly complete: boolean;
        readonly certainty: 'proved' | 'uncertain';
        readonly scope: CleanupScope | null;
      };
    }
  | {
      readonly kind: 'unavailable';
      readonly target: DrainTarget;
      readonly reason:
        | 'owner-missing'
        | 'identity-mismatch'
        | 'proof-unavailable';
    };

export interface DrainCancellationAuthority {
  readonly identity: DrainIdentity;
  /** Version of the durably committed cancel decision, never a timer version. */
  readonly decisionVersion: number;
}

export type DrainCancellationResult =
  | { readonly kind: 'requested' | 'already-requested' | 'already-resolved' }
  | { readonly kind: 'unavailable'; readonly error: DrainFailure };

export interface DrainSubjectSource {
  readonly producer: DrainTarget['producer'];
  /**
   * Detached, synchronous view of actual provisional/bootstrap/live ownership.
   * No await, native inspection, registry lock, reconciliation or admission call.
   * Include pending cleanup; exclude already resolved retained history.
   */
  capture(): readonly DrainTarget[];
  /** Exact retained target only; request cancellation without waiting for cleanup. */
  cancelCaptured(
    target: DrainTarget,
    authority: DrainCancellationAuthority,
  ): Promise<DrainCancellationResult>;
  /** Pure cached owning-lifecycle proof. Absence alone returns unavailable. */
  observeCaptured(target: DrainTarget): DrainTargetObservation;
}

export interface DrainDecision {
  readonly kind: 'abort' | 'cancel' | 'finish';
  readonly version: number;
  readonly at: Iso8601;
}

export interface DrainTargetProgress {
  readonly target: DrainTarget;
  /** Durable cancellation intent; not a native acknowledgement or cleanup proof. */
  readonly cancellationRequested: boolean;
  readonly observation: DrainTargetObservation;
}

/** Bounds fund the full record/result and future transitions before the stop. */
export interface DrainRecordBudget {
  readonly targetCapacity: number;
  readonly recordMaxBytes: number;
  readonly resultMaxBytes: number;
  readonly reservedStoreBytes: number;
}

export interface DrainBeginCandidate {
  readonly identity: DrainIdentity;
  readonly canonicalHash: string;
  readonly requestIdTimestamp: RetryTimestamp;
  readonly input: DrainBeginInput;
  /** Captured once before begin's asynchronous reservation/stop work. */
  readonly anchor: DrainClockSample;
  readonly deadlineAt: Iso8601;
  readonly deadlineContinuousMs: number;
}

/**
 * Dedicated durable control record, not an ordinary AdmissionRecord.
 * Targets null means freeze not yet persisted; [] proves a captured empty set.
 * Decision and frozen target identities are immutable once present. Observation
 * updates cannot erase a winning decision or authorize side effects on recovery.
 */
export interface DrainControlRecord {
  readonly schemaVersion: 1;
  readonly candidate: DrainBeginCandidate;
  readonly version: number;
  readonly budget: DrainRecordBudget;
  readonly state: DrainState;
  readonly admission: DrainStatus['admission'];
  readonly decision: DrainDecision | null;
  readonly targets: readonly DrainTargetProgress[] | null;
  readonly resumed: boolean;
  readonly lookupOnly: boolean;
  readonly lifecycleResolvedAt: RetryTimestamp | null;
}

export interface DrainRecordExpectation {
  readonly identity: DrainIdentity;
  readonly version: number;
}

/** Created only by a confirmed durable write; an uncertain write is not a commit. */
export interface DrainStoreCommit {
  readonly record: DrainControlRecord;
  readonly retryTimestamp: RetryTimestamp;
}

export type DrainStoreWrite =
  | { readonly kind: 'committed'; readonly commit: DrainStoreCommit }
  | {
      /** Definite refusal before a new record/change; admission remains unchanged. */
      readonly kind: 'rejected';
      readonly error: DrainFailure;
    }
  | {
      readonly kind: 'uncertain';
      readonly record: DrainControlRecord | null;
      readonly error: DrainFailure;
    };

export interface DrainRecovery {
  readonly records: readonly DrainControlRecord[];
  readonly retryTimestamp: RetryTimestamp;
}

export interface DrainStoreSnapshot {
  readonly retained: number;
  readonly reservedBytes: ExactU64;
  readonly pendingWrites: number;
}

export interface DrainControlStore {
  readonly installationId: string;
  /** Startup only; reconcile old records without replay and publish detached views. */
  recover(input: {
    readonly brokerInstance: BrokerInstance;
    readonly retryTimestampFloor: RetryTimestamp;
  }): Promise<DrainResult<DrainRecovery>>;
  reserve(
    candidate: DrainBeginCandidate,
    budget: DrainRecordBudget,
  ): Promise<DrainStoreWrite>;
  /** CAS identity/version; immutable begin/decision/targets survive every write. */
  put(
    expected: DrainRecordExpectation,
    next: DrainControlRecord,
    retryTimestamp: RetryTimestamp,
  ): Promise<DrainStoreWrite>;
  /** Published retained records only; reads do not expire or reconcile. */
  lookup(requestId: RequestId): DrainControlRecord | null;
  read(drainId: string): DrainControlRecord | null;
  /** Reconcile only this uncertain write; never starts/cancels work. */
  reconcile(identity: DrainIdentity): Promise<DrainStoreWrite>;
  expire(retryTimestamp: RetryTimestamp): Promise<DrainResult<number>>;
  snapshot(): DrainStoreSnapshot;
  close(): Promise<DrainResult<void>>;
}

export interface DrainBeginClaim {
  readonly identity: DrainIdentity;
  readonly canonicalHash: string;
  readonly token: string;
}

export type DrainBeginClaimResult =
  | { readonly kind: 'claimed'; readonly claim: DrainBeginClaim }
  | { readonly kind: 'retained'; readonly record: DrainControlRecord }
  | { readonly kind: 'pending'; readonly identity: DrainIdentity }
  | { readonly kind: 'rejected'; readonly error: DrainFailure };

export type DrainAdmissionSnapshot =
  | { readonly stopped: false; readonly latestEpoch: DrainIdentity | null }
  | { readonly stopped: true; readonly identity: DrainIdentity };

export interface DrainFreeze {
  readonly identity: DrainIdentity;
  readonly targets: readonly DrainTarget[];
}

/**
 * Root-owned extension at the existing admission/index serialization boundary.
 * All fresh work kinds are stopped; retained reads and lifecycle transitions
 * bypass the latch. No method consumes an ordinary admission record/slot.
 */
export interface DrainAdmissionCoordinator {
  /** Startup namespace/checkpoint adoption only; recovered epochs never stop work. */
  seedRecovery(recovery: DrainRecovery): Promise<DrainResult<void>>;
  /** Cross-check ordinary and dedicated request identities before claiming. */
  claimBegin(candidate: DrainBeginCandidate): Promise<DrainBeginClaimResult>;
  /**
   * Publish the confirmed reservation, retain an uncertain claim, or release a
   * definitely refused unused claim. Compare token and exact original identity.
   */
  settleBeginClaim(
    claim: DrainBeginClaim,
    outcome: DrainStoreWrite,
  ): Promise<DrainResult<void>>;
  /**
   * After prior admission writes: install the exact latch and capture synchronously.
   * Union/deduplicate sources with unresolved admitted managed-operation identities.
   * Enforce the funded target bound before changing the latch. Release this queue
   * before controller-store fsync or cancellation; never acquire a registry lock.
   */
  stopAndFreeze(
    reserved: DrainStoreCommit,
    sources: readonly DrainSubjectSource[],
  ): Promise<DrainResult<DrainFreeze>>;
  /** Index update after durable control CAS; no ordinary journal record is added. */
  publish(commit: DrainStoreCommit): Promise<DrainResult<void>>;
  /**
   * Clear only matching current epoch after a committed abort or authorized resume.
   * Cancel resume requires exact owning cleanup; stale/undecided claims fail.
   */
  releaseLatch(commit: DrainStoreCommit): Promise<DrainResult<void>>;
  snapshot(): DrainAdmissionSnapshot;
}

export interface DrainDiagnosticSnapshot {
  readonly implemented: true;
  readonly active: Readonly<DrainStatus> | null;
  /** Dedicated records only; assembly deduplicates any legacy admission records. */
  readonly retained: number;
  readonly cap: number;
}

export interface DrainController {
  begin(input: DrainBeginInput): Promise<DrainResult<DrainStatus>>;
  status(input: {
    readonly drainId: string;
    readonly cursor?: string;
  }): Promise<DrainResult<DrainStatus>>;
  abort(input: { readonly drainId: string }): Promise<DrainResult<DrainStatus>>;
  finish(input: {
    readonly drainId: string;
    readonly cancelRemaining: boolean;
  }): Promise<DrainResult<DrainStatus>>;
  resume(input: {
    readonly drainId: string;
  }): Promise<DrainResult<DrainStatus>>;
  lookup(requestId: RequestId): Readonly<DrainStatus> | null;
  diagnosticSnapshot(): DrainDiagnosticSnapshot;
  /** Stop local scheduling and persist retained state; never implicit cancellation. */
  close(): Promise<DrainResult<void>>;
}
