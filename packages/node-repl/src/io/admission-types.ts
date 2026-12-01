import type {
  LookupResult,
  LostReason,
  OperationError,
  Owner,
  RequestId,
  RetryTimestamp,
  WorkerIncarnation,
} from './types.js';

export type AdmissionKind = Exclude<
  LookupResult['lookupKind'],
  'unknown-or-expired'
>;
export type AdmissionPhase = 'admitted' | 'started' | 'terminal' | 'lost';
export type ReservationPlan = Readonly<Record<string, number>>;

/** Bounded metadata only: never raw source, argv, environment or output. */
export interface AdmissionCandidate {
  requestId: RequestId;
  kind: AdmissionKind;
  canonicalHash: string;
  owner: Owner | null;
  workerIncarnation: WorkerIncarnation | null;
  configVersion: number | null;
  lookup: Exclude<LookupResult, { lookupKind: 'unknown-or-expired' }>;
  reservations: ReservationPlan;
}

export interface AdmissionRecord extends AdmissionCandidate {
  /** Written at entry creation; the full admission supersedes it in place. */
  provisional?: boolean;
  version: number;
  phase: AdmissionPhase;
  requestIdTimestamp: RetryTimestamp;
  admittedAt: RetryTimestamp;
  lifecycleResolvedAt: RetryTimestamp | null;
  reservationsReleased: boolean;
  /**
   * The exact error a start was refused with before any native launch. A
   * refused start resolves as this error on replay and is never recovered as
   * lost: nothing ran, so nothing was lost.
   */
  refusal?: OperationError;
  /**
   * Why this row was projected lost. Written by whoever lost it, so the
   * outward projection never names a cause it cannot know.
   */
  lostReason?: LostReason;
}

/** Only a newly acknowledged durable commit issues a single-use start token. */
export type AdmissionDecision =
  | { kind: 'committed'; record: AdmissionRecord; startToken: string }
  | { kind: 'retained'; record: AdmissionRecord }
  | { kind: 'uncertain'; record: AdmissionRecord | null; error: OperationError }
  | { kind: 'rejected'; error: OperationError };

export interface RecordExpectation {
  requestId: RequestId;
  version: number;
  owner: Owner | null;
  workerIncarnation: WorkerIncarnation | null;
}

/** Expectations refer to the captured record owner, not today's generation. */
export type AdmissionEvent =
  | {
      kind: 'dispatch';
      startToken: string;
      lookup: AdmissionCandidate['lookup'];
    }
  | { kind: 'terminal'; lookup: AdmissionCandidate['lookup'] }
  | { kind: 'lost'; lookup: AdmissionCandidate['lookup'] }
  | { kind: 'resolve'; lookup: AdmissionCandidate['lookup'] };

export type TransitionDecision =
  | { kind: 'committed'; record: AdmissionRecord }
  | { kind: 'uncertain'; record: AdmissionRecord | null; error: OperationError }
  | { kind: 'rejected'; error: OperationError };

export interface AdmissionSnapshot {
  retryTimestamp: RetryTimestamp;
  records: readonly AdmissionRecord[];
  reservations: ReservationPlan;
}

/**
 * Caller lock order: registry capacity/session lifecycle, then journal.
 * No journal callback acquires a registry/session lock. Release lifecycle locks
 * after registering the dispatch claim, before waiting for execution/cleanup.
 */
export interface AdmissionService {
  readonly installationId: string;
  retryTimestamp(): RetryTimestamp;
  admitOrResolve(candidate: AdmissionCandidate): Promise<AdmissionDecision>;
  /**
   * PRC-01: persist a provisional row before an operation handle is published,
   * so a broker death in the admission window resolves as lost. Idempotent per
   * requestId; the later full admission supersedes the same row.
   */
  ensureProvisional?(
    candidate: AdmissionCandidate,
  ): Promise<
    { ok: true; record: AdmissionRecord } | { ok: false; error: OperationError }
  >;
  /** Best-effort: mark an unsuperseded provisional row lost before its owner is forgotten. */
  abandonProvisional?(requestId: RequestId): Promise<void>;
  /**
   * Best-effort: resolve an unsuperseded provisional row as the refusal that
   * stopped it before launch, so a replay and a lookup report that refusal
   * rather than a phantom operation or a loss. A row the full admission already
   * superseded is left alone: a real launch owns it.
   */
  refuseProvisional?(
    requestId: RequestId,
    error: OperationError,
  ): Promise<void>;
  /**
   * The request-ID age rule of a fresh admission (REQUEST_CLOCK_SKEW, then
   * REQUEST_EXPIRED), evaluated without admitting anything. Every start path
   * calls it after retained resolution and before creating a provisional
   * owner, so the refusal precedes any side effect; a retained, pending or
   * syntactically invalid ID yields null and is left to the normal path.
   * Optional only for structural test doubles; the durable service always
   * supplies it, and admitOrResolve applies the same rule again.
   */
  precheckFresh?(requestId: RequestId): Promise<OperationError | null>;
  lookup(requestId: RequestId): Promise<AdmissionRecord | null>;
  transition(
    expected: RecordExpectation,
    event: AdmissionEvent,
  ): Promise<TransitionDecision>;
  /** Startup only; reconcile unresolved records to lost, never redispatch. */
  recover(): Promise<AdmissionSnapshot>;
  /** Same serialization as transitions; only resolved, expired records leave. */
  expire(): Promise<number>;
  close(): Promise<void>;
}

/**
 * The single await of a start path before its fresh-owner checks: retained
 * resolution and the fresh-admission request-ID age rule are sampled together,
 * so the caller's existing post-await rechecks cover both. A retained record
 * always wins, and the caller applies `ageRefusal` synchronously right before
 * it creates any provisional owner, entry or claim.
 */
export async function lookupForStart(
  admission: AdmissionService,
  requestId: RequestId,
): Promise<{
  readonly retained: AdmissionRecord | null;
  readonly ageRefusal: OperationError | null;
}> {
  if (admission.precheckFresh === undefined) {
    // A structural double keeps the exact single-await timing of a lookup.
    return { retained: await admission.lookup(requestId), ageRefusal: null };
  }
  const [retained, ageRefusal] = await Promise.all([
    admission.lookup(requestId),
    admission.precheckFresh(requestId),
  ]);
  return { retained, ageRefusal: retained === null ? ageRefusal : null };
}
