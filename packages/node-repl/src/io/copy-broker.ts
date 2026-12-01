import { constants as diagnosticOsConstants } from 'node:os';
import { ERROR_CODES } from './types.js';
import type { DiagnosticErrorFact } from './diagnostics.js';
/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Copy-specific lifecycle broker composed by ManagedOperationBroker.
 *
 * It shares the admission service, the captured session launch lease and the
 * endpoint/file collaborators. There is no second journal and no process,
 * claim or exit semantics: cancellation, terminal selection and cleanup proof
 * are copy-local.
 *
 * Lifecycle order mirrors the managed process broker: a provisional entry is
 * registered before the first await, one durable admission decides ownership,
 * the lease is never dropped once admission may have committed, and terminal
 * selection is first-cause.
 */

import { randomBytes } from 'node:crypto';

import type {
  AdmissionCandidate,
  AdmissionRecord,
  RecordExpectation,
} from './admission-types.js';
import { lookupForStart } from './admission-types.js';
import {
  callerHash,
  planDeadlineExtension,
  validateCurrentHandle,
  validateCopyCallerStructure,
  validateRunCallerStructure,
} from './operations.js';
import type {
  CancelToolResult,
  OperationLease,
  RunResult,
  WaitResult,
} from './operations.js';
import type {
  CopyBrokerServices,
  CopyOperationBroker,
  CopyOutcome,
  CopyRunRequest,
  CopyTransferResult,
} from './copy.js';
import type {
  DrainCancellationAuthority,
  DrainCancellationResult,
  DrainFailure,
  DrainSubjectSource,
  DrainTarget,
  DrainTargetObservation,
} from './drain-contract.js';
import { CopyTransfer } from './copy.js';
import { isOwner, isRequestId } from './validation.js';
import { withCurrentOwnerExpiry } from './operation-status-projection.js';
import type { FileCleanupObservation } from './endpoint-contract.js';
import type {
  ByteCounters,
  CopySpec,
  ExactU64,
  Iso8601,
  Lifetime,
  LimitSet,
  OperationError,
  OperationRef,
  OperationState,
  OperationStatus,
  Opaque,
  Owner,
  StreamRef,
  StreamStatus,
  TerminalCause,
  TerminalState,
} from './types.js';

const DIAGNOSTIC_NATIVE_CODES: ReadonlySet<string> = new Set([
  ...ERROR_CODES,
  'DEADLINE_ELAPSED',
  ...Object.keys(diagnosticOsConstants.errno),
]);

/** A late failure must not grow a status payload without bound. */
const MAX_SECONDARY_ERRORS = 4;
/** Local proof budget for file cleanup after a terminal. */
const CLEANUP_BUDGET_MS = 5_000;

interface Deferred {
  readonly promise: Promise<void>;
  resolve(): void;
}

function deferred(): Deferred {
  let resolve: () => void = () => undefined;
  const promise = new Promise<void>((done) => {
    resolve = done;
  });
  return { promise, resolve: () => resolve() };
}

interface CopyResult {
  readonly bytes: ExactU64;
  readonly digest: { algorithm: 'sha-256'; hex: string } | null;
  readonly partialPath: string | null;
  /** Proved owned publication; null for borrowed or unsettled publication. */
  readonly committed: boolean | null;
}

interface CopyEntry {
  readonly operationId: string;
  readonly requestId: string;
  /** Captured session owner once the lease is acquired. */
  owner: Owner;
  configVersion: number;
  cwd: string;
  /** Typed session environment baseline, never an invented projection. */
  readonly envBaselineId: Opaque;
  limits: LimitSet;
  readonly lifetime: Lifetime;
  readonly canonicalHash: string;
  readonly admissionIso: Iso8601;
  readonly admissionNativeAnchor: number;
  deadlineMs: number;
  deadlineAt: Iso8601;
  state: OperationState;
  terminal: TerminalState | null;
  terminalCause: TerminalCause | null;
  secondaryErrors: OperationError[];
  copyResult: CopyResult | null;
  streams: StreamRef[];
  transfer: CopyTransfer | null;
  transferResult: CopyTransferResult | null;
  /** Latest file-cleanup proof; replaced, never merged with older pending work. */
  cleanup: FileCleanupObservation;
  /** When a release observation last supplied that proof; 0 means never. */
  cleanupObservedAt: number;
  record: AdmissionRecord | null;
  recordVersion: number;
  terminalCommitted: boolean;
  resolveCommitted: boolean;
  ownersReleased: boolean;
  /** The admission decision was a definite rejection: no durable record exists. */
  admissionRejected: boolean;
  /** A pre-admission failure is final and local: no durable record can exist. */
  localFailure: boolean;
  /** run already returned a provisional handle to its caller. */
  returned: boolean;
  /** No further durable work can be attempted for this entry. */
  finalized: boolean;
  settling: Promise<void> | null;
  cancelRequested: boolean;
  cancelRequestedAt: Iso8601 | null;
  /** Exact drain authority that requested cancellation; null for other paths. */
  drainCancel: {
    readonly drainId: string;
    readonly decisionVersion: number;
  } | null;
  startedAt: Iso8601 | null;
  heartbeatAt: Iso8601;
  retireAt: number | null;
  version: number;
  background: Promise<void>;
  prepared: Deferred;
  prepDone: boolean;
  prepError: OperationError | null;
  /** A possibly-durable admission exists; never forget this entry. */
  submitted: boolean;
  outcomeOwned: boolean;
  /** An identical concurrent request won the durable record. */
  retained: OperationStatus | null;
  waiters: Set<() => void>;
  abort: AbortController;
  lease: OperationLease | null;
  cellDetach: (() => void) | null;
  disposed: boolean;
  error: OperationError | null;
  diagnosticError: OperationError | null;
}

function copyError(
  code: OperationError['code'],
  phase: OperationError['phase'],
  message: string,
  certainty: 'proved' | 'uncertain' = 'proved',
): OperationError {
  return { code, phase, message, retryable: false, certainty };
}

function pendingCleanup(
  entry: CopyEntry,
  pending: readonly string[],
): FileCleanupObservation {
  const merged = [...new Set(pending)];
  return {
    complete: false,
    certainty: 'uncertain',
    pending: merged,
  };
}

function asError(
  error: unknown,
  phase: OperationError['phase'],
): OperationError {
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
    phase,
    error instanceof Error ? error.message : String(error),
    'uncertain',
  );
}

function isoAfter(anchor: string, milliseconds: number): string {
  return new Date(Date.parse(anchor) + milliseconds).toISOString();
}

function operationLookup(
  status: OperationStatus,
): AdmissionCandidate['lookup'] {
  return { lookupKind: 'operation', operation: status };
}

function streamStatus(
  stream: StreamRef,
  terminal: TerminalState | null,
  transferred: {
    readonly consumed: ExactU64;
    readonly accepted: ExactU64;
    readonly bytes: ExactU64;
    readonly discarded: ExactU64;
  },
): StreamStatus {
  const counters: ByteCounters = {
    accepted:
      stream.direction === 'in' ? transferred.accepted : transferred.consumed,
    written: transferred.bytes,
    peerRead: null,
    // A user file is not a retained cursor or managed artifact.
    retained: 0,
    discarded: transferred.discarded,
  };
  return {
    stream,
    counterScope: 'operation',
    counters,
    oldestReplayableOffset: null,
    finalOffset: null,
    outputComplete: terminal === 'succeeded',
    disposition: terminal === 'succeeded' ? 'complete' : 'partial',
    gaps: null,
    lineTiming: null,
    artifact: null,
  };
}

function isSafePositive(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value > 0;
}

function validateCopySpec(
  spec: CopySpec,
  services: CopyBrokerServices,
): OperationError | null {
  const structure = validateCopyCallerStructure(spec);
  if (!structure.ok) return structure.error;
  if ('path' in spec.source) {
    if (
      typeof spec.source.path !== 'string' ||
      spec.source.path.length === 0 ||
      spec.source.path.includes('\0')
    ) {
      return copyError(
        'ARGUMENT_INVALID',
        'admission',
        'invalid copy source path',
      );
    }
    if (services.files === null || services.identity === null) {
      return copyError(
        'CAPABILITY_UNAVAILABLE',
        'admission',
        'the file backend is not connected',
      );
    }
  } else if (services.endpoints === null) {
    return copyError(
      'CAPABILITY_UNAVAILABLE',
      'admission',
      'endpoint borrowing is not connected',
    );
  }
  if ('path' in spec.sink) {
    if (
      typeof spec.sink.path !== 'string' ||
      spec.sink.path.length === 0 ||
      spec.sink.path.includes('\0')
    ) {
      return copyError(
        'ARGUMENT_INVALID',
        'admission',
        'invalid copy sink path',
      );
    }
    if (services.files === null || services.identity === null) {
      return copyError(
        'CAPABILITY_UNAVAILABLE',
        'admission',
        'the file backend is not connected',
      );
    }
  } else if (services.endpoints === null) {
    return copyError(
      'CAPABILITY_UNAVAILABLE',
      'admission',
      'endpoint borrowing is not connected',
    );
  }
  if (spec.hash !== undefined && spec.hash !== 'sha-256') {
    return copyError('ARGUMENT_INVALID', 'admission', 'unsupported copy hash');
  }
  if (
    spec.lifetime !== undefined &&
    spec.lifetime !== 'session' &&
    spec.lifetime !== 'cell'
  ) {
    return copyError(
      'ARGUMENT_INVALID',
      'admission',
      'unsupported copy lifetime',
    );
  }
  if (spec.deadlineMs !== undefined && !isSafePositive(spec.deadlineMs)) {
    return copyError(
      'ARGUMENT_INVALID',
      'admission',
      'deadlineMs must be a positive exact millisecond count',
    );
  }
  return null;
}

export class CopyOperationBrokerImpl implements CopyOperationBroker {
  private readonly entries = new Map<string, CopyEntry>();
  private readonly byRequest = new Map<string, string>();
  /**
   * Identity-exact completed observations for captured targets whose retained
   * entry retired. Bounded by the producer's maximum concurrent operations; an
   * evicted identity reports unavailable rather than inventing proof.
   */
  private readonly completedDrainObservations = new Map<
    string,
    Extract<DrainTargetObservation, { kind: 'observed' }>
  >();
  private closing = false;

  constructor(private readonly services: CopyBrokerServices) {}

  private nowMs(): number {
    return this.services.identity?.clock().nowMs() ?? performance.now();
  }

  private cleanupDeadline(): number {
    return this.nowMs() + CLEANUP_BUDGET_MS;
  }

  /** The live admission-anchored deadline, never a cleanup budget. */
  private operationDeadline(entry: CopyEntry): number {
    return entry.admissionNativeAnchor + entry.deadlineMs;
  }

  /**
   * Bounded wait that always clears its timer, so a caller's promise lifetime
   * never depends on elapsed timers.
   */
  private async within<T>(
    work: Promise<T>,
    milliseconds: number,
  ): Promise<T | null> {
    let timer: ReturnType<typeof setTimeout> | null = null;
    try {
      return await Promise.race<T | null>([
        work,
        new Promise<null>((resolve) => {
          timer = setTimeout(() => resolve(null), Math.max(0, milliseconds));
        }),
      ]);
    } finally {
      if (timer !== null) clearTimeout(timer);
    }
  }

  async run(request: CopyRunRequest): Promise<CopyOutcome<RunResult>> {
    // Structure is context-independent and wins over shutdown and every
    // request-ID conflict. It creates no owner, lease or file effect.
    const structural = validateRunCallerStructure({
      session: request.session,
      requestId: request.requestId,
      spec: { ...request.spec, kind: 'copy' },
    });
    if (!structural.ok) return { ok: false, error: structural.error };
    if (this.closing) {
      return {
        ok: false,
        error: copyError(
          'OPERATION_TERMINAL',
          'admission',
          'the copy broker is closing',
        ),
      };
    }
    // The observation window starts with the request, before any lookup.
    const windowStartedAt = this.nowMs();
    const hash = callerHash(request.session, request.requestId, {
      ...request.spec,
      kind: 'copy',
    });

    const notify = (status: OperationStatus) =>
      request.origin?.onOperation(this.operationRef(status));

    // The current-generation fence precedes provisional and retained
    // resolution. Closed and expired sessions still pass; a stale generation or
    // an unknown/foreign handle fails first.
    const current = validateCurrentHandle(
      this.services.registry,
      request.session,
    );
    if (!current.ok) return { ok: false, error: current.error };
    let descriptor = current.result;

    const quickPending = this.pendingResult(request.requestId, hash, notify);
    if (quickPending !== null) return quickPending;

    const { retained, ageRefusal } = await lookupForStart(
      this.services.admission,
      request.requestId,
    );
    if (this.closing) {
      return {
        ok: false,
        error: copyError(
          'OPERATION_TERMINAL',
          'admission',
          'the copy broker is closing',
        ),
      };
    }
    // Recheck the exact handle and the provisional entry after the await.
    const recheck = validateCurrentHandle(
      this.services.registry,
      request.session,
    );
    if (!recheck.ok) return { ok: false, error: recheck.error };
    descriptor = recheck.result;
    const pending = this.pendingResult(request.requestId, hash, notify);
    if (pending !== null) return pending;

    if (retained !== null) {
      // Same-owner applicability, including the exact generation, precedes
      // caller equality so a foreign owner never appears as a parameter
      // conflict.
      if (
        retained.owner === null ||
        retained.owner.hostId !== descriptor.hostId ||
        retained.owner.brokerInstance !== descriptor.brokerInstance ||
        retained.owner.sessionId !== descriptor.sessionId ||
        retained.owner.generation !== descriptor.generation
      ) {
        return {
          ok: false,
          error: copyError(
            'REQUEST_CONFLICT',
            'admission',
            'the retained request ID belongs to another owner',
          ),
        };
      }
      if (retained.canonicalHash !== hash) {
        return {
          ok: false,
          error: copyError(
            'REQUEST_CONFLICT',
            'admission',
            'the request ID was used with different arguments',
          ),
        };
      }
      const status = this.retainedStatus(retained);
      if (status === null) {
        return {
          ok: false,
          error: copyError(
            'REQUEST_CONFLICT',
            'admission',
            'the request ID belongs to another retained resource',
          ),
        };
      }
      request.origin?.onOperation(this.operationRef(status));
      return {
        ok: true,
        value: { operation: this.operationRef(status), status },
      };
    }

    // Fresh admission needs a live origin; a completed cell can only observe
    // what its predecessor already accepted.
    if (request.origin !== undefined && !request.origin.isActive()) {
      return {
        ok: false,
        error: copyError(
          'SESSION_RESET',
          'admission',
          'the originating execution ended before copy ownership was established',
        ),
      };
    }
    const lifetime: Lifetime =
      request.lifetime ??
      (request.spec.lifetime === 'cell' ? 'cell' : 'session');
    const completion = request.origin?.completion;
    if (lifetime === 'cell' && completion === undefined) {
      return {
        ok: false,
        error: {
          ...copyError(
            'CAPABILITY_UNAVAILABLE',
            'launch',
            'cell lifetime requires a real originating cell binding',
          ),
          capability: 'io.copy',
          nextStep: 'Use lifetime "session".',
        },
      };
    }
    if (lifetime === 'cell' && completion?.aborted) {
      return {
        ok: false,
        error: copyError(
          'SESSION_RESET',
          'admission',
          'the originating cell ended before the copy was admitted',
        ),
      };
    }

    const invalid = validateCopySpec(request.spec, this.services);
    if (invalid !== null) return { ok: false, error: invalid };
    // The request-ID age rule refuses before any provisional copy owner.
    if (ageRefusal !== null) return { ok: false, error: ageRefusal };

    this.prune();
    if (this.entries.size >= request.limits.records.maxRecords) {
      return {
        ok: false,
        error: {
          ...copyError(
            'CAPACITY_EXCEEDED',
            'admission',
            'copy record retention is full',
          ),
          retryable: true,
        },
      };
    }

    const operationId = 'op.' + randomBytes(16).toString('hex');
    const admissionIso = new Date().toISOString();
    const admissionNativeAnchor = this.nowMs();
    const deadlineMs =
      request.deadlineMs ?? request.limits.operations.deadlineDefaultMs;
    const entry: CopyEntry = {
      operationId,
      requestId: request.requestId,
      owner: { ...request.owner },
      configVersion: request.configVersion,
      cwd: request.cwd,
      envBaselineId: descriptor.envBaselineId,
      limits: request.limits,
      lifetime,
      canonicalHash: hash,
      admissionIso,
      admissionNativeAnchor,
      deadlineMs,
      deadlineAt: isoAfter(admissionIso, deadlineMs),
      state: 'queued',
      terminal: null,
      terminalCause: null,
      secondaryErrors: [],
      copyResult: null,
      streams: [],
      transfer: null,
      transferResult: null,
      // Nothing is proved before an observation arrives.
      cleanup: { complete: false, certainty: 'uncertain', pending: [] },
      cleanupObservedAt: 0,
      record: null,
      recordVersion: 0,
      terminalCommitted: false,
      resolveCommitted: false,
      ownersReleased: false,
      admissionRejected: false,
      localFailure: false,
      returned: false,
      finalized: false,
      settling: null,
      cancelRequested: false,
      cancelRequestedAt: null,
      drainCancel: null,
      startedAt: null,
      heartbeatAt: admissionIso,
      retireAt: null,
      version: 0,
      background: Promise.resolve(),
      prepared: deferred(),
      prepDone: false,
      prepError: null,
      submitted: false,
      outcomeOwned: false,
      retained: null,
      waiters: new Set(),
      abort: new AbortController(),
      lease: null,
      cellDetach: null,
      disposed: false,
      error: null,
      diagnosticError: null,
    };
    this.entries.set(operationId, entry);
    this.byRequest.set(request.requestId, operationId);
    if (lifetime === 'cell' && completion !== undefined) {
      const onAbort = () => {
        entry.cancelRequested = true;
        entry.cancelRequestedAt ??= new Date().toISOString();
        entry.abort.abort();
      };
      completion.addEventListener('abort', onAbort, { once: true });
      entry.cellDetach = () => completion.removeEventListener('abort', onAbort);
    }
    // No await separates the active-cell check, owner insertion and reference
    // publication.
    request.origin?.onOperation(this.operationRef(this.statusOf(entry)));
    entry.background = this.prepare(entry, request).catch((error) => {
      entry.prepError ??= asError(error, 'launch');
    });

    const waitMs = Math.min(
      request.waitMs ?? request.limits.operations.runWaitDefaultMs,
      request.limits.operations.runWaitMaxMs,
    );
    await this.within(
      entry.prepared.promise,
      windowStartedAt + waitMs - this.nowMs(),
    );

    if (entry.retained !== null) {
      const status = entry.retained;
      this.forget(entry);
      request.origin?.onOperation(this.operationRef(status));
      return {
        ok: true,
        value: { operation: this.operationRef(status), status },
      };
    }
    if (entry.prepError !== null && !entry.outcomeOwned) {
      this.forget(entry);
      return { ok: false, error: entry.prepError };
    }
    entry.returned = true;
    return this.runResult(entry);
  }

  private pendingResult(
    requestId: string,
    hash: string,
    publish: (status: OperationStatus) => void,
  ): CopyOutcome<RunResult> | null {
    const operationId = this.byRequest.get(requestId);
    if (operationId === undefined) return null;
    const entry = this.entries.get(operationId);
    if (entry === undefined || entry.disposed) {
      this.byRequest.delete(requestId);
      return null;
    }
    if (entry.canonicalHash !== hash) {
      return {
        ok: false,
        error: copyError(
          'REQUEST_CONFLICT',
          'admission',
          'the request ID was used with different arguments',
        ),
      };
    }
    const status = this.statusOf(entry);
    publish(status);
    return {
      ok: true,
      value: { operation: this.operationRef(status), status },
    };
  }

  private retainedStatus(record: AdmissionRecord): OperationStatus | null {
    if (record.lookup.lookupKind !== 'operation') return null;
    const liveId = this.byRequest.get(record.requestId);
    if (liveId !== undefined) {
      const live = this.entries.get(liveId);
      if (live !== undefined) return this.statusOf(live);
    }
    return withCurrentOwnerExpiry(
      record.lookup.operation,
      this.services.registry,
    );
  }

  private runResult(entry: CopyEntry): CopyOutcome<RunResult> {
    const status = this.statusOf(entry);
    return {
      ok: true,
      value: { operation: this.operationRef(status), status },
    };
  }

  /**
   * Acquire the captured launch lease, run the single durable admission, and
   * transfer. The provisional entry already exists, so every failure below is
   * either rolled back (nothing durable) or retained for resolution.
   */
  private async prepare(
    entry: CopyEntry,
    request: CopyRunRequest,
  ): Promise<void> {
    try {
      const ownedCount =
        ('path' in request.spec.source ? 1 : 0) +
        ('path' in request.spec.sink ? 1 : 0);
      const acquired = await this.services.registry.acquireManagedOperation(
        request.session,
        entry.operationId,
        entry.requestId,
        { processes: 0, streams: ownedCount, ptys: 0 },
      );
      if (!acquired.ok) {
        this.failPreparation(entry, acquired.error);
        return;
      }
      const lease = acquired.result;
      entry.lease = lease;
      entry.owner = { ...lease.capture.owner };
      entry.cwd = lease.capture.cwd;
      entry.configVersion = lease.capture.configVersion;
      entry.limits = lease.capture.limits;
      lease.signal.addEventListener(
        'abort',
        () => {
          this.adoptError(entry, asError(lease.signal.reason, 'cleanup'));
          entry.abort.abort();
        },
        { once: true },
      );
      if (this.closing || entry.cancelRequested || entry.disposed) {
        this.failPreparation(
          entry,
          copyError(
            'OPERATION_TERMINAL',
            'admission',
            'the copy broker closed before admission',
          ),
        );
        return;
      }

      // From here a durable write may exist; the lease is never rolled back
      // blindly again.
      entry.submitted = true;
      const admitted = await lease.admit({
        canonicalHash: entry.canonicalHash,
        workerIncarnation: null,
        lookup: operationLookup(this.statusOf(entry)),
      });
      if (admitted.kind === 'rejected') {
        entry.admissionRejected = true;
        this.failPreparation(entry, admitted.error);
        return;
      }
      if (admitted.kind === 'retained') {
        const winner = this.retainedStatus(admitted.record);
        if (winner === null) {
          this.failPreparation(
            entry,
            copyError(
              'REQUEST_CONFLICT',
              'admission',
              'the request ID belongs to another retained resource',
            ),
          );
          return;
        }
        entry.retained = winner;
        this.releaseProvisional(entry);
        return;
      }
      if (admitted.kind === 'uncertain') {
        // The durable outcome is unknown; keep every owner and resolve the
        // entry through the terminal path instead of forgetting it.
        entry.outcomeOwned = true;
        this.adoptError(entry, admitted.error, true);
        entry.record = admitted.record;
        entry.recordVersion = admitted.record?.version ?? 0;
        this.latch(entry, 'lost', { kind: 'lost', reason: 'unknown' });
        this.publish(entry);
        await this.settle(entry);
        return;
      }
      entry.record = admitted.record;
      entry.recordVersion = admitted.record.version;

      const dispatched = await lease.dispatch(
        operationLookup(this.statusOf(entry)),
      );
      if (dispatched.kind !== 'committed') {
        entry.outcomeOwned = true;
        this.adoptError(entry, dispatched.error, true);
        this.latch(entry, 'lost', { kind: 'lost', reason: 'unknown' });
        this.publish(entry);
        await this.settle(entry);
        return;
      }
      entry.record = dispatched.record;
      entry.recordVersion = dispatched.record.version;
      lease.assertLaunchable();

      entry.state = 'running';
      entry.startedAt = new Date().toISOString();
      entry.heartbeatAt = entry.startedAt;
      this.publish(entry);
      entry.prepared.resolve();
      await this.transfer(entry, request);
    } catch (error) {
      const failure = asError(error, entry.submitted ? 'running' : 'launch');
      if (!entry.submitted) this.failPreparation(entry, failure);
      else await this.fail(entry, failure);
    } finally {
      entry.prepDone = true;
      entry.prepared.resolve();
    }
  }

  /**
   * Nothing durable was admitted: release the reservation and report the
   * failure directly instead of keeping an operation that never existed.
   */
  private failPreparation(entry: CopyEntry, error: OperationError): void {
    error = this.withEntryFacts(entry, error);
    entry.prepError = error;
    entry.state = 'draining';
    this.note(entry, error);
    const localFailure = entry.admissionRejected || !entry.submitted;
    this.releaseProvisional(entry);
    if (localFailure) {
      entry.localFailure = true;
      // A rejected or never-submitted admission cannot own a durable record and
      // the lease released itself (or was rolled back), so this failure is the
      // final observable fact even when it lands after run returned.
      entry.ownersReleased = true;
    }
    if (entry.returned && entry.terminal === null) {
      this.adoptError(entry, error);
      this.latch(entry, 'failed', { kind: 'launch-failure', error });
      void this.settle(entry);
    }
  }

  /**
   * Only reached while the claim is still fresh. The managed lease releases its
   * own admission on a rejected, retained or uncertain decision (and in
   * dispatch's finally), so rollbackUnsubmitted is illegal after admit.
   */
  private releaseProvisional(entry: CopyEntry): void {
    if (!entry.submitted) {
      try {
        entry.lease?.rollbackUnsubmitted();
      } catch (error) {
        this.adoptError(entry, asError(error, 'cleanup'));
      }
    }
    this.detachCell(entry);
    entry.prepared.resolve();
  }

  private async transfer(
    entry: CopyEntry,
    request: CopyRunRequest,
  ): Promise<void> {
    const signals = [entry.abort.signal];
    if (entry.lease !== null) signals.push(entry.lease.signal);
    if (entry.lifetime === 'cell' && request.origin?.completion !== undefined) {
      signals.push(request.origin.completion);
    }
    const transfer = new CopyTransfer({
      operationId: entry.operationId,
      requestId: entry.requestId,
      session: request.session,
      owner: entry.owner,
      cwd: entry.cwd,
      spec: request.spec,
      limits: entry.limits,
      deadlineNativeMs: () => entry.admissionNativeAnchor + entry.deadlineMs,
      signal: AbortSignal.any(signals),
      nowMs: () => this.nowMs(),
      files: this.services.files,
      identity: this.services.identity,
      borrower: this.services.endpoints,
    });
    entry.transfer = transfer;
    const opened = await transfer.open();
    entry.streams = [...transfer.streams];
    this.publish(entry);
    if (opened !== null) {
      await this.fail(entry, opened);
      return;
    }
    if (entry.cancelRequested || entry.abort.signal.aborted) {
      await this.cancelTransfer(entry);
      return;
    }

    const result = await transfer.pump();
    entry.transferResult = result;
    if (result.error !== null) {
      entry.copyResult = {
        bytes: result.bytes,
        digest: null,
        partialPath: result.partialPath,
        committed: result.committed,
      };
      await this.fail(entry, result.error);
      return;
    }
    // A cancellation observed before the commit keeps the partial file; the
    // owned commit never turns a requested cancel into a success.
    if (entry.cancelRequested || entry.abort.signal.aborted) {
      await this.cancelTransfer(entry);
      return;
    }

    const commitError = await transfer.commitOwned(
      this.operationDeadline(entry),
    );
    if (commitError !== null) {
      entry.copyResult = {
        bytes: transfer.result.bytes,
        digest: null,
        partialPath: transfer.result.partialPath,
        committed: transfer.result.committed,
      };
      await this.fail(entry, commitError);
      return;
    }
    // The file is committed: report the honest result even if a cancellation
    // latched first while the commit was in flight.
    entry.copyResult = {
      bytes: transfer.result.bytes,
      digest: transfer.result.digest,
      partialPath: transfer.result.partialPath,
      committed: transfer.result.committed,
    };
    this.latch(entry, 'succeeded', { kind: 'completed' });
    this.detachCell(entry);
    this.publish(entry);
    await this.settle(entry);
  }

  private async cancelTransfer(entry: CopyEntry): Promise<void> {
    if (entry.transfer !== null) {
      try {
        await entry.transfer.cancelOwned(this.cleanupDeadline());
      } catch (error) {
        this.note(entry, asError(error, 'cleanup'));
      }
    }
    await this.latchCancelled(entry);
  }

  private async fail(entry: CopyEntry, error: OperationError): Promise<void> {
    if (entry.terminal !== null) {
      this.note(entry, error);
      this.publish(entry);
      return;
    }
    const cancelRequested =
      entry.cancelRequested || error.code === 'SESSION_RESET';
    if (cancelRequested) {
      await this.latchCancelled(entry);
      return;
    }
    const terminal: TerminalState =
      error.code === 'DEADLINE_EXPIRED' ? 'timed_out' : 'failed';
    const cause: TerminalCause =
      terminal === 'timed_out'
        ? { kind: 'deadline' }
        : error.code === 'DISK_FULL' ||
            error.code === 'RESOURCE_LIMIT' ||
            error.code === 'CAPACITY_EXCEEDED'
          ? { kind: 'resource', error }
          : { kind: 'launch-failure', error };
    this.adoptError(entry, error, true);
    entry.copyResult = {
      bytes: entry.transfer?.bytes ?? 0,
      digest: null,
      partialPath: entry.transfer?.result.partialPath ?? null,
      committed: entry.transfer?.result.committed ?? null,
    };
    this.latch(entry, terminal, cause);
    if (entry.transfer !== null) {
      try {
        await entry.transfer.cancelOwned(this.cleanupDeadline());
      } catch (cleanupError) {
        this.note(entry, asError(cleanupError, 'cleanup'));
      }
    }
    this.detachCell(entry);
    this.publish(entry);
    await this.settle(entry);
  }

  private async latchCancelled(entry: CopyEntry): Promise<void> {
    if (
      !this.latch(entry, 'cancelled', {
        kind: 'cancelled',
        requestedAt: entry.cancelRequestedAt ?? new Date().toISOString(),
      })
    ) {
      return;
    }
    entry.copyResult = {
      bytes: entry.transfer?.bytes ?? 0,
      digest: null,
      partialPath: entry.transfer?.result.partialPath ?? null,
      committed: entry.transfer?.result.committed ?? null,
    };
    this.detachCell(entry);
    this.publish(entry);
    await this.settle(entry);
  }

  /** First terminal cause wins; a later cause is retained as a secondary note. */
  private latch(
    entry: CopyEntry,
    terminal: TerminalState,
    cause: TerminalCause,
  ): boolean {
    if (entry.terminal !== null) return false;
    entry.terminal = terminal;
    entry.terminalCause = cause;
    entry.state = 'draining';
    entry.retireAt = this.nowMs() + entry.limits.records.completedRetentionMs;
    return true;
  }

  /**
   * Attach only the facts this entry already proves at the failure boundary:
   * the drain decision that owns the cancellation, and a release observation
   * that really supplied a cleanup proof. File cleanup has no job scope.
   */
  private withEntryFacts(
    entry: CopyEntry,
    failure: OperationError,
  ): OperationError {
    let next = failure;
    if (next.drainId === undefined && entry.drainCancel !== null) {
      next = { ...next, drainId: entry.drainCancel.drainId };
    }
    if (next.cleanup === undefined && entry.cleanupObservedAt > 0) {
      next = {
        ...next,
        cleanup: { scope: null, complete: entry.cleanup.complete },
      };
    }
    return next;
  }

  /** Record actual failures once per adopted occurrence, never during projection. */
  private adoptError(
    entry: CopyEntry,
    failure: OperationError,
    replace = false,
  ): void {
    failure = this.withEntryFacts(entry, failure);
    const previous = entry.error;
    if (replace || previous === null) entry.error = failure;
    this.observeError(entry, failure, previous);
  }

  private observeError(
    entry: CopyEntry,
    failure: OperationError,
    previous: OperationError | null = entry.error,
  ): void {
    if (
      entry.diagnosticError === failure ||
      previous === failure ||
      entry.secondaryErrors.includes(failure)
    )
      return;
    entry.diagnosticError = failure;
    try {
      const observer = this.services.diagnostics;
      if (
        observer === undefined ||
        !ERROR_CODES.includes(failure.code) ||
        ![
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
        ].includes(failure.phase)
      )
        return;
      const fact: DiagnosticErrorFact = {
        code: failure.code,
        phase: failure.phase,
        at: new Date().toISOString(),
        requestId: entry.requestId,
        operationId: entry.operationId,
        owner: {
          sessionId: entry.owner.sessionId,
          generation: entry.owner.generation,
        },
        ...(failure.certainty === 'proved' || failure.certainty === 'uncertain'
          ? { certainty: failure.certainty }
          : {}),
        ...((typeof failure.nativeCode === 'number' &&
          Number.isSafeInteger(failure.nativeCode)) ||
        (typeof failure.nativeCode === 'string' &&
          DIAGNOSTIC_NATIVE_CODES.has(failure.nativeCode))
          ? { nativeCode: failure.nativeCode }
          : {}),
        ...(failure.cleanup == null ||
        ![null, 'job', 'cgroup', 'process-group'].includes(
          failure.cleanup.scope,
        ) ||
        typeof failure.cleanup.complete !== 'boolean'
          ? {}
          : {
              cleanup: {
                scope: failure.cleanup.scope,
                complete: failure.cleanup.complete,
              },
            }),
      };
      const retainedBytes = failure.partialOutput?.retainedBytes;
      observer.error(
        typeof retainedBytes === 'number' &&
          Number.isSafeInteger(retainedBytes) &&
          retainedBytes >= 0
          ? { ...fact, partialOutput: { retainedBytes } }
          : fact,
      );
    } catch {
      // Diagnostics cannot change ownership, first cause or cleanup.
    }
  }

  private note(entry: CopyEntry, error: OperationError): void {
    error = this.withEntryFacts(entry, error);
    this.observeError(entry, error);
    if (entry.secondaryErrors.length < MAX_SECONDARY_ERRORS) {
      entry.secondaryErrors.push(error);
    }
  }

  /**
   * Replace the cleanup proof, commit the durable terminal, resolve it, and
   * release the lease. Safe to call repeatedly: each stage is idempotent.
   */
  private async settle(entry: CopyEntry): Promise<void> {
    if (entry.settling !== null) {
      await entry.settling;
      return;
    }
    const task = (async () => {
      let observation: FileCleanupObservation = {
        complete: true,
        certainty: 'proved',
        pending: [],
      };
      if (entry.transfer !== null) {
        try {
          observation = await entry.transfer.release(this.cleanupDeadline());
        } catch (error) {
          this.observeError(entry, asError(error, 'cleanup'));
          observation = {
            complete: false,
            certainty: 'uncertain',
            pending: [asError(error, 'cleanup').message],
          };
        }
      }
      const pending = observation.complete
        ? []
        : [
            ...new Set(
              observation.pending.length > 0
                ? observation.pending
                : ['cleanup:' + entry.operationId],
            ),
          ];
      entry.cleanup = {
        complete: observation.complete,
        certainty: observation.certainty,
        pending,
      };
      entry.cleanupObservedAt = this.nowMs();
      if (entry.terminal !== null) {
        // Release can recover an eventual commit fact and the exact bytes. The
        // durable terminal must carry them, and digest stays private unless the
        // copy itself succeeded and the publication is not proved unpublished.
        if (entry.transfer !== null) {
          const current = entry.transfer.result;
          entry.transferResult = current;
          entry.copyResult = {
            bytes: current.bytes,
            digest:
              entry.terminal === 'succeeded' && current.committed !== false
                ? current.digest
                : null,
            partialPath: current.partialPath,
            committed: current.committed,
          };
        }
        // A null record means the durable outcome is unknown, not absent.
        // Reconcile the exact identity within a bound before deciding anything.
        await this.reconcile(entry);
        // The first terminal may become durable early; resolution and the
        // lease release require the full cleanup proof.
        try {
          await this.commitTerminal(entry);
        } catch (error) {
          this.adoptError(entry, asError(error, 'cleanup'));
        }
        const proved = this.cleanupProved(entry);
        if (proved && entry.terminalCommitted) {
          try {
            await this.commitResolve(entry);
          } catch (error) {
            this.adoptError(entry, asError(error, 'cleanup'));
          }
          this.releaseOwners(entry);
        }
        if (!proved) {
          // Pending ownership is published, including an unresolved admission
          // whose record may still appear.
          if (!this.admissionProved(entry)) {
            entry.cleanup = pendingCleanup(entry, [
              ...entry.cleanup.pending,
              'admission:' + entry.operationId,
            ]);
          }
        }
      }
      entry.finalized =
        entry.terminal !== null &&
        entry.cleanup.complete &&
        entry.cleanup.pending.length === 0 &&
        (entry.localFailure ||
          (entry.resolveCommitted && entry.ownersReleased));
      this.publish(entry);
    })();
    const guard = task.then(
      () => undefined,
      () => undefined,
    );
    entry.settling = guard;
    try {
      await guard;
    } finally {
      if (entry.settling === guard) entry.settling = null;
    }
  }

  private async commitTerminal(entry: CopyEntry): Promise<void> {
    if (entry.terminalCommitted || entry.record === null) return;
    const expectation: RecordExpectation = {
      requestId: entry.requestId,
      version: entry.record.version,
      owner: entry.record.owner ?? entry.owner,
      workerIncarnation: null,
    };
    const decision = await this.services.admission.transition(expectation, {
      kind: 'terminal',
      lookup: operationLookup(this.statusOf(entry)),
    });
    if (decision.kind === 'committed') {
      entry.record = decision.record;
      entry.recordVersion = decision.record.version;
      entry.terminalCommitted = true;
    } else if (decision.kind === 'uncertain') {
      this.adoptError(entry, decision.error);
    }
  }

  private async commitResolve(entry: CopyEntry): Promise<void> {
    if (
      entry.resolveCommitted ||
      !entry.terminalCommitted ||
      entry.record === null
    ) {
      return;
    }
    // Resolution proves cleanup and settled I/O; a terminal may commit earlier.
    if (!this.cleanupProved(entry)) return;
    const expectation: RecordExpectation = {
      requestId: entry.requestId,
      version: entry.record.version,
      owner: entry.record.owner ?? entry.owner,
      workerIncarnation: null,
    };
    const decision = await this.services.admission.transition(expectation, {
      kind: 'resolve',
      lookup: operationLookup(this.statusOf(entry)),
    });
    if (decision.kind !== 'committed') {
      if (decision.kind === 'uncertain') this.adoptError(entry, decision.error);
      return;
    }
    entry.record = decision.record;
    entry.recordVersion = decision.record.version;
    entry.resolveCommitted = true;
  }

  private cleanupProved(entry: CopyEntry): boolean {
    return entry.cleanup.complete && entry.cleanup.pending.length === 0;
  }

  /** A rejected or never-submitted admission can never own a durable record. */
  private admissionProved(entry: CopyEntry): boolean {
    return entry.localFailure || entry.record !== null;
  }

  /**
   * Bounded reconciliation of a record-less uncertain admission. Only the exact
   * request, canonical hash, owner and operation identity are adopted. A null
   * lookup is never treated as proof that nothing was written.
   */
  private async reconcile(entry: CopyEntry): Promise<void> {
    if (entry.record !== null || !entry.submitted || entry.localFailure) return;
    if (entry.terminal === null) return;
    let found: AdmissionRecord | null = null;
    try {
      const lookup = Promise.resolve(
        this.services.admission.lookup(entry.requestId),
      ).then((record) => ({ record }));
      const settled = await this.within(
        lookup,
        Math.min(CLEANUP_BUDGET_MS, 250),
      );
      if (settled === null) return;
      found = settled.record;
    } catch {
      return;
    }
    if (found === null) return;
    if (found.requestId !== entry.requestId) return;
    if (found.canonicalHash !== entry.canonicalHash) return;
    if (found.owner === null) return;
    if (
      found.owner.hostId !== entry.owner.hostId ||
      found.owner.brokerInstance !== entry.owner.brokerInstance ||
      found.owner.sessionId !== entry.owner.sessionId ||
      found.owner.generation !== entry.owner.generation
    ) {
      return;
    }
    if (found.lookup.lookupKind !== 'operation') return;
    if (found.lookup.operation.operationId !== entry.operationId) return;
    entry.record = found;
    entry.recordVersion = found.version;
  }

  /**
   * Release the captured lease only after a committed resolve. A throw keeps
   * the claim so the next status/dispose attempt can retry it.
   */
  private releaseOwners(entry: CopyEntry): void {
    if (entry.ownersReleased) return;
    if (!this.cleanupProved(entry)) return;
    if (!entry.resolveCommitted || entry.record === null) return;
    try {
      entry.lease?.releaseAfterResolution({
        kind: 'committed',
        record: entry.record,
      });
      entry.ownersReleased = true;
    } catch (error) {
      this.adoptError(entry, asError(error, 'cleanup'));
    }
  }

  private detachCell(entry: CopyEntry): void {
    const detach = entry.cellDetach;
    if (detach === null) return;
    entry.cellDetach = null;
    detach();
  }

  private publish(entry: CopyEntry): void {
    entry.version += 1;
    entry.heartbeatAt = new Date().toISOString();
    for (const waiter of entry.waiters) waiter();
    entry.waiters.clear();
  }

  private forget(entry: CopyEntry): void {
    this.recordCompletedDrainObservation(entry);
    entry.disposed = true;
    if (this.entries.get(entry.operationId) === entry) {
      this.entries.delete(entry.operationId);
    }
    if (this.byRequest.get(entry.requestId) === entry.operationId) {
      this.byRequest.delete(entry.requestId);
    }
    this.detachCell(entry);
    entry.prepared.resolve();
  }

  /** Drop resolved entries once the completed-retention window has passed. */
  private prune(): void {
    const now = this.nowMs();
    for (const entry of [...this.entries.values()]) {
      if (
        entry.terminal === null ||
        entry.retireAt === null ||
        now < entry.retireAt ||
        !entry.finalized ||
        !entry.cleanup.complete ||
        entry.cleanup.pending.length > 0 ||
        !entry.ownersReleased
      ) {
        continue;
      }
      this.recordCompletedDrainObservation(entry);
      entry.disposed = true;
      this.entries.delete(entry.operationId);
      if (this.byRequest.get(entry.requestId) === entry.operationId) {
        this.byRequest.delete(entry.requestId);
      }
      this.detachCell(entry);
    }
  }

  private owns(entry: CopyEntry, session: string): boolean {
    const descriptor = this.services.registry.describe(session);
    return (
      descriptor !== null &&
      entry.owner.hostId === descriptor.hostId &&
      entry.owner.brokerInstance === descriptor.brokerInstance &&
      entry.owner.sessionId === descriptor.sessionId &&
      entry.owner.generation === descriptor.generation
    );
  }

  private statusOf(entry: CopyEntry): OperationStatus {
    const cleanupComplete =
      entry.terminal !== null && entry.cleanup.complete && entry.ownersReleased;
    return {
      version: entry.version,
      owner: { ...entry.owner },
      // A host-managed copy has no single worker: stream refs carry their own
      // native workers, and borrowed streams can differ from the owned side.
      workerIncarnation: null,
      operationId: entry.operationId,
      requestId: entry.requestId,
      lifetime: entry.lifetime,
      state: entry.state,
      terminal: entry.terminal,
      terminalCause: entry.terminalCause,
      ...(entry.copyResult === null ? {} : { copyResult: entry.copyResult }),
      secondaryErrors: [...entry.secondaryErrors],
      cleanupComplete,
      cleanupScope: null,
      // An incomplete cleanup can never be proved, whatever the record holds.
      cleanupCertainty: cleanupComplete ? entry.cleanup.certainty : 'uncertain',
      outputComplete: entry.terminal === 'succeeded',
      // A host-managed copy has no native cleanup predicate report.
      cleanupPredicates: null,
      milestones: {
        processExitAt: null,
        treeExitAt: null,
        outputEofAt: { stdout: null, stderr: null },
      },
      streams: entry.streams.map((stream) =>
        streamStatus(stream, entry.terminal, {
          consumed: entry.transfer?.consumed ?? 0,
          accepted: entry.transfer?.accepted ?? 0,
          bytes: entry.transfer?.bytes ?? 0,
          discarded: entry.transfer?.discarded ?? 0,
        }),
      ),
      stages: [],
      startedAt: entry.startedAt,
      deadlineAt: entry.deadlineAt,
      expiresAt:
        this.services.registry.describeOwner?.(entry.owner)?.expiresAt ?? null,
      heartbeatAt: entry.heartbeatAt,
      resolved: {
        program: null,
        cwd: entry.cwd,
        envBaselineId: entry.envBaselineId,
        engine: null,
        profile: null,
        interactive: null,
        backend: null,
        cleanupScope: null,
      },
      retainedRange: null,
      artifacts: [],
      nativeError: entry.error,
    };
  }

  private operationRef(status: OperationStatus): OperationRef {
    return {
      owner: status.owner,
      workerIncarnation: status.workerIncarnation,
      operationId: status.operationId,
      requestId: status.requestId,
      lifetime: status.lifetime,
      state: status.state,
      terminal: status.terminal,
    };
  }

  status(operationId: string): OperationStatus | null {
    const entry = this.entries.get(operationId);
    if (entry === undefined) return null;
    if (
      entry.terminal !== null &&
      !entry.finalized &&
      entry.settling === null
    ) {
      void this.settle(entry);
    }
    return this.statusOf(entry);
  }

  async wait(input: {
    readonly session: string;
    readonly operation: string;
    readonly timeoutMs?: number;
    readonly afterVersion?: number;
  }): Promise<CopyOutcome<WaitResult>> {
    const entry = this.entries.get(input.operation);
    if (
      entry === undefined ||
      entry.disposed ||
      !this.owns(entry, input.session)
    ) {
      return {
        ok: false,
        error: copyError(
          'OPERATION_UNKNOWN',
          'lookup',
          'no such copy operation',
        ),
      };
    }
    const startVersion = input.afterVersion ?? entry.version;
    const timeout = Math.min(
      input.timeoutMs ?? entry.limits.operations.runWaitMaxMs,
      entry.limits.operations.runWaitMaxMs,
    );
    if (entry.version === startVersion && entry.terminal === null) {
      let release: () => void = () => undefined;
      const changed = new Promise<void>((resolve) => {
        release = () => resolve();
        entry.waiters.add(release);
      });
      try {
        await this.within(changed, timeout);
      } finally {
        entry.waiters.delete(release);
      }
    }
    const status = this.statusOf(entry);
    return {
      ok: true,
      value: { status, cursor: {}, changed: entry.version !== startVersion },
    };
  }

  async cancel(input: {
    readonly session: string;
    readonly operation: string;
  }): Promise<CopyOutcome<CancelToolResult>> {
    const entry = this.entries.get(input.operation);
    if (
      entry === undefined ||
      entry.disposed ||
      !this.owns(entry, input.session)
    ) {
      return {
        ok: false,
        error: copyError(
          'OPERATION_UNKNOWN',
          'lookup',
          'no such copy operation',
        ),
      };
    }
    if (entry.terminal === null) {
      entry.cancelRequested = true;
      entry.cancelRequestedAt ??= new Date().toISOString();
      entry.abort.abort();
      await this.within(
        entry.background,
        this.cleanupDeadline() - this.nowMs(),
      );
      if (entry.terminal === null) await this.latchCancelled(entry);
      else await this.settle(entry);
    } else if (!entry.finalized) {
      await this.settle(entry);
    }
    const complete =
      entry.terminal !== null && entry.cleanup.complete && entry.ownersReleased;
    return {
      ok: true,
      value: {
        requested: true,
        acknowledgedAt: new Date().toISOString(),
        cleanup: complete
          ? entry.cleanup.certainty === 'proved'
            ? 'complete'
            : 'uncertain'
          : entry.cleanupObservedAt > 0 &&
              entry.cleanup.certainty === 'uncertain'
            ? 'uncertain'
            : 'pending',
        scope: null,
        discarded: null,
      },
    };
  }

  async extendDeadline(input: {
    readonly session: string;
    readonly operation: string;
    readonly totalMsFromAdmission: number;
  }): Promise<
    CopyOutcome<{ readonly deadlineAt: string; readonly accepted: boolean }>
  > {
    const entry = this.entries.get(input.operation);
    if (
      entry === undefined ||
      entry.disposed ||
      !this.owns(entry, input.session)
    ) {
      return {
        ok: false,
        error: copyError(
          'OPERATION_UNKNOWN',
          'lookup',
          'no such copy operation',
        ),
      };
    }
    const now = this.nowMs();
    if (entry.admissionNativeAnchor + entry.deadlineMs <= now) {
      return {
        ok: false,
        error: copyError(
          'DEADLINE_EXTENSION_REFUSED',
          'running',
          'the old deadline already elapsed; elapsed work is never revived',
        ),
      };
    }
    const planned = planDeadlineExtension({
      admissionAt: Math.round(entry.admissionNativeAnchor),
      requestedTotalMs: input.totalMsFromAdmission,
      now: Math.round(now),
      terminal: entry.terminal,
      committing: entry.terminalCommitted,
    });
    if (!planned.ok) {
      return { ok: false, error: planned.error };
    }
    if (
      planned.value.deadlineAt <=
      entry.admissionNativeAnchor + entry.deadlineMs
    ) {
      // Success is always accepted:true; a non-extension is a refusal envelope.
      return {
        ok: false,
        error: copyError(
          'DEADLINE_EXTENSION_REFUSED',
          'running',
          'the requested deadline does not extend the admitted deadline',
        ),
      };
    }
    if (
      entry.terminal !== null ||
      entry.terminalCommitted ||
      entry.resolveCommitted
    ) {
      return {
        ok: false,
        error: copyError(
          'DEADLINE_EXTENSION_REFUSED',
          'running',
          'the copy is already terminal or committing',
        ),
      };
    }
    entry.deadlineMs = planned.value.deadlineAt - entry.admissionNativeAnchor;
    entry.deadlineAt = isoAfter(entry.admissionIso, entry.deadlineMs);
    this.publish(entry);
    return {
      ok: true,
      value: { deadlineAt: entry.deadlineAt, accepted: true },
    };
  }

  /**
   * Frozen subject source for the upgrade drain. Capture is synchronous and
   * detached; cancellation uses this broker's existing cancellation path,
   * never a session lookup or generation-wide revoke, and does not await
   * cleanup. The controller owns decisions and passes identity/version, which
   * makes a repeated same-target request idempotent.
   */
  drainSource(): DrainSubjectSource {
    const source: DrainSubjectSource = {
      producer: 'copy',
      capture: () => this.captureDrainTargets(),
      cancelCaptured: (target, authority) =>
        this.cancelCapturedDrainTarget(target, authority),
      observeCaptured: (target) => this.observeCapturedDrainTarget(target),
    };
    return Object.freeze(source);
  }

  private captureDrainTargets(): readonly DrainTarget[] {
    const targets: DrainTarget[] = [];
    for (const entry of this.entries.values()) {
      if (entry.disposed || entry.finalized) continue;
      targets.push(this.drainTargetFor(entry));
    }
    return targets;
  }

  private drainTargetFor(entry: CopyEntry): DrainTarget {
    return {
      producer: 'copy',
      kind: 'copy',
      operationId: entry.operationId,
      requestId: entry.requestId,
      owner: { ...entry.owner },
      workerIncarnation: null,
    };
  }

  private sameDrainTarget(left: DrainTarget, right: DrainTarget): boolean {
    return (
      left.producer === right.producer &&
      left.kind === right.kind &&
      left.operationId === right.operationId &&
      left.requestId === right.requestId &&
      left.owner.hostId === right.owner.hostId &&
      left.owner.brokerInstance === right.owner.brokerInstance &&
      left.owner.sessionId === right.owner.sessionId &&
      left.owner.generation === right.owner.generation &&
      (right.workerIncarnation === null ||
        left.workerIncarnation === right.workerIncarnation)
    );
  }

  private drainTargetUnavailable(
    target: DrainTarget,
    reason: Extract<DrainTargetObservation, { kind: 'unavailable' }>['reason'],
  ): DrainTargetObservation {
    return { kind: 'unavailable', target, reason };
  }

  private observeCapturedDrainTarget(
    target: DrainTarget,
  ): DrainTargetObservation {
    if (
      target.producer !== 'copy' ||
      !isRequestId(target.requestId) ||
      !isOwner(target.owner)
    )
      return this.drainTargetUnavailable(target, 'identity-mismatch');
    const entry = this.entries.get(target.operationId);
    if (entry !== undefined) {
      if (entry.disposed)
        return this.drainTargetUnavailable(target, 'proof-unavailable');
      const live = this.drainTargetFor(entry);
      if (!this.sameDrainTarget(live, target))
        return this.drainTargetUnavailable(target, 'identity-mismatch');
      // Name the exact captured identity, never the live relabel.
      return {
        kind: 'observed',
        target: this.detachedDrainTarget(target),
        state: entry.state,
        terminal: entry.terminal,
        lifecycleResolved: entry.finalized,
        cleanup: {
          complete: entry.cleanup.complete,
          certainty: entry.cleanup.certainty,
          scope: null,
        },
      };
    }
    const completed = this.completedDrainObservations.get(target.operationId);
    if (completed === undefined)
      return this.drainTargetUnavailable(target, 'owner-missing');
    if (!this.sameDrainTarget(completed.target, target))
      return this.drainTargetUnavailable(target, 'identity-mismatch');
    // Detach every mutable branch: the cached proof must not share its target,
    // owner object or cleanup facts with a caller-visible observation.
    return {
      kind: 'observed',
      target: this.detachedDrainTarget(target),
      state: completed.state,
      terminal: completed.terminal,
      lifecycleResolved: completed.lifecycleResolved,
      cleanup: { ...completed.cleanup },
    };
  }

  private detachedDrainTarget(target: DrainTarget): DrainTarget {
    return {
      producer: target.producer,
      kind: target.kind,
      operationId: target.operationId,
      requestId: target.requestId,
      owner: { ...target.owner },
      workerIncarnation: target.workerIncarnation,
    };
  }

  private drainCancellationUnavailable(
    code: DrainFailure['code'],
    message: string,
  ): DrainCancellationResult {
    return {
      kind: 'unavailable',
      error: {
        code,
        phase: 'drain',
        message,
        retryable: false,
        certainty: 'proved',
        retained: null,
      },
    };
  }

  private async cancelCapturedDrainTarget(
    target: DrainTarget,
    authority: DrainCancellationAuthority,
  ): Promise<DrainCancellationResult> {
    if (
      target.producer !== 'copy' ||
      typeof target.operationId !== 'string' ||
      target.operationId.length === 0 ||
      target.operationId.length > 256 ||
      !isRequestId(target.requestId) ||
      !isOwner(target.owner)
    )
      return this.drainCancellationUnavailable(
        'OPERATION_NOT_OWNED',
        'The captured target is not a structurally valid copy subject.',
      );
    const entry = this.entries.get(target.operationId);
    if (entry === undefined) {
      const completed = this.completedDrainObservations.get(target.operationId);
      return completed !== undefined &&
        this.sameDrainTarget(completed.target, target)
        ? { kind: 'already-resolved' }
        : this.drainCancellationUnavailable(
            'OPERATION_UNKNOWN',
            'No live or retained copy ownership matches the captured target.',
          );
    }
    const live = this.drainTargetFor(entry);
    if (!this.sameDrainTarget(live, target))
      return this.drainCancellationUnavailable(
        'OPERATION_NOT_OWNED',
        'The captured target does not match the live owner.',
      );
    if (authority.identity.brokerInstance !== entry.owner.brokerInstance)
      return this.drainCancellationUnavailable(
        'SESSION_WRONG_BROKER',
        'The drain authority belongs to another broker instance.',
      );
    if (entry.finalized) return { kind: 'already-resolved' };
    if (entry.terminal !== null) {
      // Terminal does not imply cleanup or durable resolution. Ask the same
      // owning settle path to retry; no cancel intent is recorded and this
      // hook releases nothing itself.
      void this.settle(entry).catch(() => undefined);
      return { kind: 'already-resolved' };
    }
    const previous = entry.drainCancel;
    if (previous !== null) {
      return previous.drainId === authority.identity.drainId &&
        previous.decisionVersion === authority.decisionVersion
        ? { kind: 'already-requested' }
        : this.drainCancellationUnavailable(
            'DRAIN_EPOCH_STALE',
            'Another drain decision already owns this cancellation.',
          );
    }
    entry.drainCancel = {
      drainId: authority.identity.drainId,
      decisionVersion: authority.decisionVersion,
    };
    const alreadyRequested = entry.cancelRequested;
    entry.cancelRequested = true;
    entry.cancelRequestedAt ??= new Date().toISOString();
    entry.abort.abort();
    // Detached continuation of the existing cancellation path: request the
    // stop now, let this broker's own settle/finalize own every release.
    void (async () => {
      await this.within(
        entry.background,
        this.cleanupDeadline() - this.nowMs(),
      );
      if (entry.terminal === null) await this.latchCancelled(entry);
      else await this.settle(entry);
    })().catch(() => undefined);
    return { kind: alreadyRequested ? 'already-requested' : 'requested' };
  }

  private recordCompletedDrainObservation(entry: CopyEntry): void {
    if (!entry.finalized) return;
    const capacity = Math.max(
      1,
      Math.trunc(entry.limits.operations.activeGlobal),
    );
    while (this.completedDrainObservations.size >= capacity) {
      const oldest = this.completedDrainObservations.keys().next().value;
      if (oldest === undefined) break;
      this.completedDrainObservations.delete(oldest);
    }
    this.completedDrainObservations.set(entry.operationId, {
      kind: 'observed',
      target: this.drainTargetFor(entry),
      state: entry.state,
      terminal: entry.terminal,
      lifecycleResolved: true,
      cleanup: {
        complete: entry.cleanup.complete,
        certainty: entry.cleanup.certainty,
        scope: null,
      },
    });
  }

  list(session: string): OperationStatus[] {
    this.prune();
    return [...this.entries.values()]
      .filter((entry) => !entry.disposed && this.owns(entry, session))
      .sort((left, right) => left.operationId.localeCompare(right.operationId))
      .map((entry) => this.statusOf(entry));
  }

  lookup(requestId: string): OperationStatus | null {
    const operationId = this.byRequest.get(requestId);
    if (operationId === undefined) return null;
    const entry = this.entries.get(operationId);
    return entry === undefined || entry.disposed ? null : this.statusOf(entry);
  }

  async dispose(): Promise<{ readonly pending: string[] }> {
    this.closing = true;
    const entries = [...this.entries.values()];
    for (const entry of entries) {
      if (entry.terminal === null) {
        entry.cancelRequested = true;
        entry.cancelRequestedAt ??= new Date().toISOString();
        entry.abort.abort();
      }
    }
    await Promise.allSettled(
      entries.map(async (entry) => {
        await this.within(entry.background, CLEANUP_BUDGET_MS);
        if (entry.terminal === null) await this.latchCancelled(entry);
        else await this.settle(entry);
      }),
    );
    const pending: string[] = [];
    for (const entry of entries) {
      if (!entry.cleanup.complete) {
        pending.push(
          ...(entry.cleanup.pending.length > 0
            ? entry.cleanup.pending
            : ['cleanup:' + entry.operationId]),
        );
      }
      if (entry.terminal === null) {
        pending.push('pump:' + entry.operationId);
      } else if (
        !entry.resolveCommitted &&
        !entry.localFailure &&
        (entry.record !== null || entry.submitted)
      ) {
        pending.push('admission:' + entry.operationId);
      } else if (entry.resolveCommitted && !entry.ownersReleased) {
        pending.push('release:' + entry.operationId);
      }
    }
    return { pending: [...new Set(pending)] };
  }
}

export function createCopyOperationBroker(
  services: CopyBrokerServices,
): CopyOperationBroker {
  return new CopyOperationBrokerImpl(services);
}
