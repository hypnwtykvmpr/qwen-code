/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Bounded diagnostics: a fixed-window collector plus a structural assembler for
 * `DiagnosticBundle`.
 *
 * The collector observes stage durations and structured error facts through one
 * optional sink. It is an observer only: it never launches, releases, retries,
 * reconciles or reads artifact bytes. Every numeric summary is defined over the
 * observed set and reports its window in `coverage`; a missing observation is
 * reported as unavailable, never as an observed zero.
 */

import type {
  BackendDescriptor,
  CleanupScope,
  DiagnosticBundle,
  DrainStatus,
  ExactU64,
  Iso8601,
  OperationError,
  SessionDescriptor,
  SessionState,
  TimingSample,
} from './types.js';
import type {
  NativeDiagnosticObservationWithPartial,
  NativeDiagnosticUnavailableReason,
} from './native-diagnostics.js';
import { constants } from 'node:os';
import { ERROR_CODES } from './types.js';
import { isRequestId } from './validation.js';

const TIMING_STAGES: ReadonlyArray<TimingSample['stage']> = [
  'admission',
  'queue',
  'launch',
  'first-byte',
  'native-dispatch',
  'rendering',
  'cleanup',
] as const;

const MAX_ERRORS = 32;
const MAX_DURATIONS_PER_STAGE = 128;
const MAX_DETAIL_ROWS = 32;
const MAX_ID_LENGTH = 256;
const PUBLIC_ERROR_CODES: ReadonlySet<string> = new Set(ERROR_CODES);
// Current producers preserve public worker identifiers, the native deadline
// alias, and platform errno constants. Other native text stays outside this view.
const NATIVE_ERROR_CODES: ReadonlySet<string> = new Set([
  ...ERROR_CODES,
  'DEADLINE_ELAPSED',
  ...Object.keys(constants.errno),
]);

/** Win32 error numbers arrive as canonical decimal text; keep that shape exact. */
const MAX_WIN32_ERROR = 4_294_967_295;

/**
 * A native code this diagnostic view may carry: a named code producer or a
 * Win32 error number in canonical decimal text. Anything else is native text
 * with no bounded shape and stays outside the view.
 */
/** Worker-declared native identifiers arrive in SCREAMING_SNAKE form. */
const NATIVE_IDENTIFIER = /^[A-Z][A-Z0-9_]{0,63}$/;

export function isDiagnosticNativeCode(value: string): boolean {
  if (NATIVE_ERROR_CODES.has(value)) return true;
  if (NATIVE_IDENTIFIER.test(value)) return true;
  if (!/^(?:0|[1-9][0-9]{0,9})$/.test(value)) return false;
  return Number(value) <= MAX_WIN32_ERROR;
}

const PHASES: ReadonlySet<string> = new Set<OperationError['phase']>([
  'admission',
  'queue',
  'launch',
  'running',
  'read',
  'write',
  'close',
  'cleanup',
  'artifact',
  'lookup',
  'drain',
]);

const CLEANUP_SCOPES: ReadonlySet<string> = new Set<CleanupScope>([
  'job',
  'cgroup',
  'process-group',
]);

export interface DiagnosticOwnerTag {
  readonly sessionId: string;
  readonly generation: number;
}

export interface DiagnosticErrorFact {
  readonly code: OperationError['code'];
  readonly phase: OperationError['phase'];
  readonly at: Iso8601;
  readonly requestId?: string;
  readonly operationId?: string;
  readonly nativeCode?: string | number;
  readonly certainty?: 'proved' | 'uncertain';
  readonly partialOutput?: { readonly retainedBytes: ExactU64 };
  readonly cleanup?: {
    readonly scope: CleanupScope | null;
    readonly complete: boolean;
  };
  readonly owner?: DiagnosticOwnerTag;
}

export interface DiagnosticSessionRow {
  readonly sessionId: string;
  readonly generation: number;
  readonly state: SessionState;
  readonly activeJobs: number;
  readonly queuedEvaluations: number;
  readonly expiresAt: Iso8601 | null;
}

export interface DiagnosticCapacityRow {
  readonly name: string;
  readonly used: number;
  readonly limit: number;
  readonly scope: 'session' | 'global';
}

/**
 * The native partition. Every partition-dependent number is null when the
 * partition is undecided: an unavailable observation is never an observed zero.
 */
export interface DiagnosticNativeSummary {
  readonly workers: {
    readonly total: number | null;
    readonly incarnation: 'none' | 'single' | 'multiple' | 'unobserved' | null;
  };
  readonly workerIncarnation: string | null;
  readonly cleanupScope: CleanupScope | null;
  readonly cleanupPending: number | null;
  readonly stuckCleanup: ReadonlyArray<{
    readonly operationId: string;
    readonly ageMs: number;
  }> | null;
  readonly stuckTotal: number | null;
  readonly endpointPending: number | null;
  readonly workerPending: number | null;
}

/** One artifact-retention snapshot, or why it is unavailable. */
export type DiagnosticArtifactsObservation =
  | { readonly available: true; readonly value: DiagnosticArtifactsSummary }
  | {
      readonly available: false;
      readonly reason: NativeDiagnosticUnavailableReason;
    };

export interface DiagnosticArtifactsSummary {
  readonly count: number;
  readonly reservedBytes: number;
  readonly quotaBytes: number;
  readonly oldestExpiresAt: Iso8601 | null;
  readonly recovery: 'complete' | 'recovery-incomplete';
}

export interface DiagnosticDrainSummary {
  readonly active: DrainStatus | null;
  readonly retained: number;
  readonly cap: number;
  /** True only when this broker actually owns a drain controller. */
  readonly implemented: boolean;
}

export interface DiagnosticSources {
  readonly limits: {
    readonly paginationMax: number;
    readonly resultMaxBytes: number;
  };
  identity(): {
    readonly hostId: string;
    readonly brokerInstance: string;
    readonly protocolVersion: string;
  };
  describeBackend(): BackendDescriptor;
  sessions(
    selector: DiagnosticOwnerTag | null,
    rowLimit: number,
  ): {
    readonly rows: readonly DiagnosticSessionRow[];
    readonly total: number;
  };
  capacity(selector: DiagnosticOwnerTag | null): {
    readonly rows: readonly DiagnosticCapacityRow[];
    readonly unavailable: readonly string[];
  };
  records(): {
    readonly admissions: number;
    readonly pinned: number;
    readonly cap: number;
    readonly pending: number;
  };
  drain(): DiagnosticDrainSummary;
  artifacts(): DiagnosticArtifactsObservation;
  nativeObservation(
    selector: DiagnosticOwnerTag | null,
  ): NativeDiagnosticObservationWithPartial<DiagnosticNativeSummary>;
  /** Pure current-generation handle validation that still admits closed/expired observations. */
  resolveSession(handle: string): DiagnosticSelection;
  nowIso(): Iso8601;
}

export type DiagnosticSelection =
  | {
      readonly ok: true;
      readonly selector: DiagnosticOwnerTag;
      readonly descriptor: SessionDescriptor;
    }
  | { readonly ok: false; readonly error: OperationError };

interface StoredErrorFact {
  readonly code: OperationError['code'];
  readonly phase: OperationError['phase'];
  readonly at: Iso8601;
  readonly requestId?: string;
  readonly operationId?: string;
  readonly nativeCode?: string | number;
  readonly certainty?: 'proved' | 'uncertain';
  readonly retainedBytes?: ExactU64;
  readonly cleanupScope?: CleanupScope | null;
  readonly cleanupComplete?: boolean;
  readonly owner?: DiagnosticOwnerTag;
}

interface TimingEntry {
  readonly durationMs: number;
  readonly owner?: DiagnosticOwnerTag;
}

interface TimingWindow {
  readonly entries: TimingEntry[];
  evicted: number;
}

export interface DiagnosticTimingSummary {
  readonly samples: TimingSample[];
  readonly unavailable: Array<TimingSample['stage']>;
  readonly evicted: number;
}

export interface DiagnosticErrorWindow {
  readonly facts: readonly DiagnosticErrorFact[];
  readonly evicted: number;
}

function isExactU64(value: unknown): value is ExactU64 {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0;
}

function isBoundedId(value: unknown): value is string {
  return (
    typeof value === 'string' &&
    value.length > 0 &&
    value.length <= MAX_ID_LENGTH
  );
}

function isOwner(value: unknown): value is DiagnosticOwnerTag {
  return (
    typeof value === 'object' &&
    value !== null &&
    isBoundedId((value as DiagnosticOwnerTag).sessionId) &&
    Number.isSafeInteger((value as DiagnosticOwnerTag).generation) &&
    (value as DiagnosticOwnerTag).generation >= 0
  );
}

function cloneOwner(owner: DiagnosticOwnerTag): DiagnosticOwnerTag {
  return { sessionId: owner.sessionId, generation: owner.generation };
}

/**
 * Ingest one fact into a detached record containing only the allowed fields.
 * Anything else on the input object is dropped here, so the collector never
 * retains a caller's payload, message, path or source text.
 */
function projectFact(fact: DiagnosticErrorFact): StoredErrorFact | null {
  if (typeof fact !== 'object' || fact === null) return null;
  if (!PUBLIC_ERROR_CODES.has(fact.code) || !PHASES.has(fact.phase))
    return null;
  if (
    typeof fact.at !== 'string' ||
    fact.at.length === 0 ||
    fact.at.length > 64
  )
    return null;
  const occurrence = Date.parse(fact.at);
  if (
    !Number.isFinite(occurrence) ||
    new Date(occurrence).toISOString() !== fact.at
  )
    return null;

  const projected: {
    code: OperationError['code'];
    phase: OperationError['phase'];
    at: Iso8601;
    requestId?: string;
    operationId?: string;
    nativeCode?: string | number;
    certainty?: 'proved' | 'uncertain';
    retainedBytes?: ExactU64;
    cleanupScope?: CleanupScope | null;
    cleanupComplete?: boolean;
    owner?: DiagnosticOwnerTag;
  } = { code: fact.code, phase: fact.phase, at: fact.at };

  if (fact.requestId !== undefined) {
    if (isRequestId(fact.requestId)) projected.requestId = fact.requestId;
  }
  if (fact.operationId !== undefined) {
    if (
      typeof fact.operationId === 'string' &&
      /^op\.[0-9a-f]{32}$/.test(fact.operationId)
    )
      projected.operationId = fact.operationId;
  }
  if (fact.nativeCode !== undefined) {
    const nativeCode = fact.nativeCode;
    if (typeof nativeCode === 'number') {
      if (!Number.isSafeInteger(nativeCode)) return null;
      projected.nativeCode = nativeCode;
    } else if (
      typeof nativeCode === 'string' &&
      isDiagnosticNativeCode(nativeCode)
    ) {
      projected.nativeCode = nativeCode;
    } else if (typeof nativeCode !== 'string') {
      return null;
    }
  }
  if (fact.certainty !== undefined) {
    if (fact.certainty !== 'proved' && fact.certainty !== 'uncertain')
      return null;
    projected.certainty = fact.certainty;
  }
  if (fact.partialOutput !== undefined) {
    if (!isExactU64(fact.partialOutput.retainedBytes)) return null;
    projected.retainedBytes = fact.partialOutput.retainedBytes;
  }
  if (fact.cleanup !== undefined) {
    const scope = fact.cleanup.scope;
    if (scope !== null && !CLEANUP_SCOPES.has(scope)) return null;
    if (typeof fact.cleanup.complete !== 'boolean') return null;
    projected.cleanupScope = scope;
    projected.cleanupComplete = fact.cleanup.complete;
  }
  if (fact.owner !== undefined) {
    if (!isOwner(fact.owner)) return null;
    projected.owner = cloneOwner(fact.owner);
  }
  return projected;
}

function detachedFact(stored: StoredErrorFact): DiagnosticErrorFact {
  const fact: {
    code: OperationError['code'];
    phase: OperationError['phase'];
    at: Iso8601;
    requestId?: string;
    operationId?: string;
    nativeCode?: string | number;
    certainty?: 'proved' | 'uncertain';
    partialOutput?: { retainedBytes: ExactU64 };
    cleanup?: { scope: CleanupScope | null; complete: boolean };
    owner?: DiagnosticOwnerTag;
  } = { code: stored.code, phase: stored.phase, at: stored.at };
  if (stored.requestId !== undefined) fact.requestId = stored.requestId;
  if (stored.operationId !== undefined) fact.operationId = stored.operationId;
  if (stored.nativeCode !== undefined) fact.nativeCode = stored.nativeCode;
  if (stored.certainty !== undefined) fact.certainty = stored.certainty;
  if (stored.retainedBytes !== undefined)
    fact.partialOutput = { retainedBytes: stored.retainedBytes };
  if (
    stored.cleanupScope !== undefined &&
    stored.cleanupComplete !== undefined
  ) {
    fact.cleanup = {
      scope: stored.cleanupScope,
      complete: stored.cleanupComplete,
    };
  }
  if (stored.owner !== undefined) fact.owner = cloneOwner(stored.owner);
  return fact;
}

export class DiagnosticCollector {
  private readonly startedAt: Iso8601;
  private readonly declared: Set<TimingSample['stage']>;
  private readonly timings = new Map<TimingSample['stage'], TimingWindow>();
  private errors: StoredErrorFact[] = [];
  private errorsEvicted = 0;

  constructor(options: {
    readonly nowIso: () => Iso8601;
    readonly instrumentedStages?:
      | ReadonlyArray<TimingSample['stage']>
      | undefined;
  }) {
    this.startedAt = options.nowIso();
    this.declared = new Set(options.instrumentedStages ?? []);
  }

  since(): Iso8601 {
    return this.startedAt;
  }

  /**
   * Declares one more stage instrumented after construction. A stage is declared
   * only where a producer is wired: declaring one without a producer would
   * report an observed zero instead of an unavailable stage.
   */
  declareStage(stage: TimingSample['stage']): void {
    if (TIMING_STAGES.includes(stage)) this.declared.add(stage);
  }

  timing(
    stage: TimingSample['stage'],
    durationMs: number,
    owner?: DiagnosticOwnerTag,
  ): void {
    if (!Number.isFinite(durationMs) || durationMs < 0) return;
    if (!TIMING_STAGES.includes(stage)) return;
    if (owner !== undefined && !isOwner(owner)) return;
    const window = this.timings.get(stage) ?? { entries: [], evicted: 0 };
    window.entries.push(
      owner === undefined
        ? { durationMs }
        : { durationMs, owner: cloneOwner(owner) },
    );
    this.declared.add(stage);
    while (window.entries.length > MAX_DURATIONS_PER_STAGE) {
      window.entries.shift();
      window.evicted += 1;
    }
    this.timings.set(stage, window);
  }

  error(fact: DiagnosticErrorFact): void {
    const projected = projectFact(fact);
    if (projected === null) return;
    this.errors.push(projected);
    while (this.errors.length > MAX_ERRORS) {
      this.errors.shift();
      this.errorsEvicted += 1;
    }
  }

  timingSummary(
    selector: DiagnosticOwnerTag | null = null,
  ): DiagnosticTimingSummary {
    const samples: TimingSample[] = [];
    const unavailable: Array<TimingSample['stage']> = [];
    let evicted = 0;
    for (const stage of TIMING_STAGES) {
      const window = this.timings.get(stage);
      if (window === undefined) {
        if (this.declared.has(stage)) {
          samples.push({ stage, samples: 0, p50Ms: null, p95Ms: null });
        } else {
          unavailable.push(stage);
        }
        continue;
      }
      evicted += window.evicted;
      const durations = window.entries
        .filter(
          (entry) =>
            selector === null ||
            (entry.owner !== undefined &&
              entry.owner.sessionId === selector.sessionId &&
              entry.owner.generation === selector.generation),
        )
        .map((entry) => entry.durationMs);
      samples.push({
        stage,
        samples: durations.length,
        p50Ms: percentile(durations, 0.5),
        p95Ms: percentile(durations, 0.95),
      });
    }
    return { samples, unavailable, evicted };
  }

  errorWindow(selector: DiagnosticOwnerTag | null): DiagnosticErrorWindow {
    const facts = this.errors
      .filter(
        (fact) =>
          selector === null ||
          (fact.owner !== undefined &&
            fact.owner.sessionId === selector.sessionId &&
            fact.owner.generation === selector.generation),
      )
      .map(detachedFact);
    return { facts, evicted: this.errorsEvicted };
  }

  /** Test and wiring helper: the retained window size, never history. */
  errorCount(): number {
    return this.errors.length;
  }
}

function percentile(values: readonly number[], rank: number): number | null {
  if (values.length === 0) return null;
  const sorted = [...values].sort((left, right) => left - right);
  const index = Math.min(
    sorted.length - 1,
    Math.max(0, Math.ceil(rank * sorted.length) - 1),
  );
  return Math.round(sorted[index] * 1000) / 1000;
}

const NEXT_STEP: Readonly<Record<OperationError['phase'], string>> = {
  admission: 'Correct the request fields and retry with a new request ID.',
  queue: 'Wait for capacity or reduce concurrent work.',
  launch: 'Verify the program path and the required capability, then retry.',
  running:
    'Inspect the operation status; the failure is recorded at occurrence time.',
  read: 'Check the stream binding and cursor, then retry the read.',
  write: 'Check the stream binding and offset, then retry the write.',
  close: 'Retry the close or inspect cleanup status.',
  cleanup: 'Inspect cleanup status; uncertain cleanup remains reported.',
  artifact: 'Check the artifact receipt and its retention state.',
  lookup: 'Verify the handle and the request identity.',
  drain: 'Drain support is not implemented in this broker.',
};

export function diagnosticNextStep(phase: OperationError['phase']): string {
  return NEXT_STEP[phase] ?? 'Inspect the structured error fields.';
}

export interface DiagnosticAssemblyInput {
  readonly sources: DiagnosticSources;
  readonly collector: DiagnosticCollector;
  readonly selector: DiagnosticOwnerTag | null;
  readonly rowBound: number;
  readonly generatedAt: Iso8601;
}

function boundedRow<T>(rows: readonly T[], bound: number): T[] {
  if (bound <= 0) return [];
  return rows.slice(0, bound);
}

function boundedTail<T>(rows: readonly T[], bound: number): T[] {
  if (bound <= 0) return [];
  return rows.slice(-bound);
}

/**
 * The native section when no row was observable: partition-dependent numbers
 * stay null, because an unavailable observation is not an observed zero.
 */
function unobserveNative(): DiagnosticNativeSummary {
  return {
    workers: { total: null, incarnation: null },
    workerIncarnation: null,
    cleanupScope: null,
    cleanupPending: null,
    stuckCleanup: null,
    stuckTotal: null,
    endpointPending: null,
    workerPending: null,
  };
}

function projectDrainStatus(status: DrainStatus): DrainStatus {
  return {
    drainId: status.drainId,
    requestId: status.requestId,
    brokerInstance: status.brokerInstance,
    state: status.state,
    beganAt: status.beganAt,
    deadlineAt: status.deadlineAt,
    onDeadline: status.onDeadline,
    admission: status.admission,
    committed: status.committed,
    resultAt: status.resultAt,
    cleanup: {
      complete: status.cleanup.complete,
      pending: [...status.cleanup.pending],
      scope: status.cleanup.scope,
      certainty: status.cleanup.certainty,
    },
    remaining: {
      operations: [...status.remaining.operations],
      nextCursor: status.remaining.nextCursor,
      total: status.remaining.total,
    },
  };
}

export function assembleDiagnosticBundle(
  input: DiagnosticAssemblyInput,
): DiagnosticBundle {
  const { sources, collector, selector } = input;
  const identity = sources.identity();
  const timing = collector.timingSummary(selector);
  const errorWindow = collector.errorWindow(selector);
  const bound = Math.max(0, Math.min(input.rowBound, MAX_DETAIL_ROWS));
  const sessions = sources.sessions(selector, bound);
  const capacity = sources.capacity(selector);
  const records = sources.records();
  const drain = sources.drain();
  const artifacts = sources.artifacts();
  const nativeObservation = sources.nativeObservation(selector);
  // An undecided partition is reported, never refused: the bundle keeps the
  // provable native subset and marks every partition-dependent number null.
  const native: DiagnosticNativeSummary = nativeObservation.available
    ? nativeObservation.value
    : (nativeObservation.partial ?? unobserveNative());
  const artifactsSummary: DiagnosticArtifactsSummary | null =
    artifacts.available ? artifacts.value : null;

  const sessionRows = boundedRow(sessions.rows, bound);
  const sessionTotal = Math.max(sessions.total, sessions.rows.length);
  const errorRows = boundedTail(errorWindow.facts, bound);
  const stuckRows =
    native.stuckCleanup === null
      ? null
      : boundedRow(native.stuckCleanup, bound);

  return {
    schemaVersion: 1,
    generatedAt: input.generatedAt,
    hostId: identity.hostId,
    brokerInstance: identity.brokerInstance,
    protocolVersion: identity.protocolVersion,
    backend: selectBackend(sources.describeBackend()),
    sessions: sessionRows.map((row) => ({
      sessionId: row.sessionId,
      generation: row.generation,
      state: row.state,
      activeJobs: row.activeJobs,
      queuedEvaluations: row.queuedEvaluations,
      expiresAt: row.expiresAt,
    })),
    capacity: {
      dimensions: capacity.rows.map((row) => ({
        name: row.name,
        used: row.used,
        limit: row.limit,
        scope: row.scope,
      })),
    },
    records: {
      admissions: records.admissions,
      pinned: records.pinned,
      cap: records.cap,
    },
    drain: {
      active:
        drain.implemented && drain.active !== null
          ? projectDrainStatus(drain.active)
          : null,
      retained: drain.retained,
      cap: drain.cap,
    },
    artifacts: {
      count: artifactsSummary?.count ?? null,
      reservedBytes: artifactsSummary?.reservedBytes ?? null,
      quotaBytes: artifactsSummary?.quotaBytes ?? null,
      oldestExpiresAt: artifactsSummary?.oldestExpiresAt ?? null,
    },
    native: {
      workerIncarnation:
        native.workers.incarnation === 'single'
          ? native.workerIncarnation
          : null,
      cleanupScope: native.cleanupScope,
      cleanupPending: native.cleanupPending,
      stuckCleanup:
        stuckRows === null
          ? null
          : stuckRows.map((row) => ({
              operationId: row.operationId,
              ageMs: row.ageMs,
            })),
    },
    timings: timing.samples,
    recentErrors: errorRows.map((fact) => ({
      code: fact.code,
      phase: fact.phase,
      at: fact.at,
      ...(fact.requestId === undefined ? {} : { requestId: fact.requestId }),
      ...(fact.operationId === undefined
        ? {}
        : { operationId: fact.operationId }),
      ...(fact.nativeCode === undefined ? {} : { nativeCode: fact.nativeCode }),
      ...(fact.certainty === undefined ? {} : { certainty: fact.certainty }),
      ...(fact.partialOutput === undefined
        ? {}
        : {
            partialOutput: { retainedBytes: fact.partialOutput.retainedBytes },
          }),
      ...(fact.cleanup === undefined
        ? {}
        : {
            cleanup: {
              scope: fact.cleanup.scope,
              complete: fact.cleanup.complete,
            },
          }),
      nextStep: diagnosticNextStep(fact.phase),
    })),
    coverage: {
      since: collector.since(),
      sessions: {
        total: sessionTotal,
        omitted: Math.max(0, sessionTotal - sessionRows.length),
      },
      stuckCleanup: {
        total: native.stuckTotal,
        omitted:
          native.stuckTotal === null || stuckRows === null
            ? null
            : Math.max(0, native.stuckTotal - stuckRows.length),
        endpointPending: native.endpointPending,
        workerPending: native.workerPending,
      },
      workers: {
        total: native.workers.total,
        incarnation: native.workers.incarnation,
      },
      admissionPending: records.pending,
      artifacts: artifactsSummary?.recovery ?? null,
      nativePartition: nativeObservation.available ? 'proved' : 'unavailable',
      nativePartitionReason: nativeObservation.available
        ? null
        : nativeObservation.reason,
      drain: drain.implemented ? 'observed' : 'not-implemented',
      capacityUnavailable: [...capacity.unavailable],
      timingsUnavailable: [...timing.unavailable],
      timingSamplesEvicted: timing.evicted,
      recentErrorsEvicted: errorWindow.evicted,
      recentErrorsOmitted: Math.max(
        0,
        errorWindow.facts.length - errorRows.length,
      ),
    },
  };
}

function selectBackend(backend: BackendDescriptor): BackendDescriptor {
  return {
    broker: { kind: backend.broker.kind, version: backend.broker.version },
    kernel: {
      kind: backend.kernel.kind,
      nodeVersion: backend.kernel.nodeVersion,
      ...(backend.kernel.processId === undefined
        ? {}
        : { processId: backend.kernel.processId }),
    },
    native: {
      kind: backend.native.kind,
      version: backend.native.version,
      workerIncarnation: backend.native.workerIncarnation,
      cleanupScope: backend.native.cleanupScope,
    },
  };
}

export function diagnosticRowBound(paginationMax: number): number {
  return Math.max(0, Math.min(paginationMax, MAX_DETAIL_ROWS));
}

/**
 * Assemble within the result budget by shrinking detail rows. Coverage counters
 * grow with each drop; scalar totals are never dropped. A bundle that cannot fit
 * even with no detail rows is reported as null so the caller can return the
 * existing RESPONSE_TOO_LARGE error.
 */
export function assembleWithinBudget(
  input: DiagnosticAssemblyInput,
  measure: (bundle: DiagnosticBundle) => number,
): DiagnosticBundle | null {
  let bound = input.rowBound;
  for (;;) {
    const bundle = assembleDiagnosticBundle({ ...input, rowBound: bound });
    if (measure(bundle) <= input.sources.limits.resultMaxBytes) return bundle;
    if (bound === 0) return null;
    bound = Math.floor(bound / 2);
  }
}

export {
  MAX_ERRORS,
  MAX_DURATIONS_PER_STAGE,
  MAX_DETAIL_ROWS,
  MAX_ID_LENGTH,
  TIMING_STAGES,
};
