import type {
  AdmissionCandidate,
  AdmissionDecision,
  AdmissionRecord,
  AdmissionService,
  TransitionDecision,
} from '../io/admission-types.js';
import type { LimitSet, OperationError, Owner } from '../io/types.js';
import { OperationFailure, operationError } from './scheduler.js';

export interface ManagedResources {
  readonly processes: number;
  readonly streams: number;
  readonly ptys: number;
  /** Additive: listeners a caller requests; existing callers default to zero. */
  readonly listeners?: number;
}

export interface ManagedCapture {
  readonly owner: Readonly<Owner>;
  readonly configVersion: number;
  readonly cwd: string;
  readonly env: Readonly<NodeJS.ProcessEnv>;
  readonly limits: Readonly<LimitSet>;
}

type ManagedCandidate = Pick<
  AdmissionCandidate,
  'canonicalHash' | 'workerIncarnation' | 'lookup'
>;

/** A registry-owned launch claim. The fence is released before native effects. */
export interface ManagedOperationLease {
  readonly operationId: string;
  readonly requestId: string;
  readonly capture: ManagedCapture;
  readonly signal: AbortSignal;
  admit(candidate: ManagedCandidate): Promise<AdmissionDecision>;
  dispatch(lookup: AdmissionCandidate['lookup']): Promise<TransitionDecision>;
  /** Call immediately before every asynchronous launch/open handoff. */
  assertLaunchable(): void;
  /** Idempotent; does not release resource or pending-launch reservations. */
  releaseAdmission(): void;
  /** Only valid before submitting admission. */
  rollbackUnsubmitted(): void;
  /** Caller first proves native/sink cleanup, then commits durable resolve. */
  releaseAfterResolution(
    decision: Extract<TransitionDecision, { kind: 'committed' }>,
  ): void;
}

interface Claim {
  readonly operationId: string;
  readonly requestId: string;
  readonly capture: ManagedCapture;
  readonly resources: {
    readonly processes: number;
    readonly streams: number;
    readonly ptys: number;
    readonly listeners: number;
  };
  readonly controller: AbortController;
}

/**
 * A session-owned endpoint capacity hold. It shares revocation and resource
 * totals with operations but consumes no operation slot: an endpoint is not an
 * operation, so it must never fail because the operation table is full.
 */
export interface EndpointClaimHandle {
  readonly endpointId: string;
  readonly requestId: string;
  readonly capture: ManagedCapture;
  readonly signal: AbortSignal;
  /** Releases the capacity hold exactly once. */
  release(): void;
}

/** A listener capacity hold: endpoint-style revocation plus a job and listener slot. */
export type ListenerClaimHandle = EndpointClaimHandle;

/** Per-session capacity and synchronous revocation, independent of journal I/O. */
export class ManagedOperationSet {
  private readonly claims = new Map<string, Claim>();
  private readonly endpoints = new Map<string, Claim>();
  private readonly listeners = new Map<string, Claim>();
  private revokedGeneration = 0;

  constructor(private readonly admission: AdmissionService) {}

  get size(): number {
    return this.claims.size + this.endpoints.size + this.listeners.size;
  }

  /** The same retained claims and job rule used by admission; no lifecycle work. */
  diagnosticCapacity(limits: Readonly<LimitSet>): Array<{
    name: string;
    used: number;
    limit: number;
    scope: 'session';
  }> {
    const totals = this.totals();
    return [
      {
        name: 'operations.activePerSession',
        used: this.claims.size + this.listeners.size,
        limit: limits.operations.activePerSession,
        scope: 'session',
      },
      {
        name: 'processes.perSession',
        used: totals.processes,
        limit: limits.processes.perSession,
        scope: 'session',
      },
      {
        name: 'streams.perSession',
        used: totals.streams,
        limit: limits.streams.perSession,
        scope: 'session',
      },
      {
        name: 'processes.ptyPerSession',
        used: totals.ptys,
        limit: limits.processes.ptyPerSession,
        scope: 'session',
      },
      {
        name: 'listeners.perSession',
        used: totals.listeners,
        limit: limits.listeners.perSession,
        scope: 'session',
      },
    ];
  }

  pending(): string[] {
    return [
      ...this.claims.keys(),
      ...this.endpoints.keys(),
      ...this.listeners.keys(),
    ];
  }

  revoke(generation: number, reason: OperationError): string[] {
    this.revokedGeneration = Math.max(this.revokedGeneration, generation);
    const affected: string[] = [];
    for (const claim of [
      ...this.claims.values(),
      ...this.endpoints.values(),
      ...this.listeners.values(),
    ]) {
      if (claim.capture.owner.generation > generation) continue;
      affected.push(claim.operationId);
      if (!claim.controller.signal.aborted) claim.controller.abort(reason);
    }
    return affected;
  }

  reserve(
    operationId: string,
    requestId: string,
    capture: ManagedCapture,
    resources: ManagedResources,
    unlock: () => void,
  ): ManagedOperationLease {
    if (
      !operationId ||
      operationId.length > 256 ||
      !requestId ||
      requestId.length > 256
    )
      throw new OperationFailure(
        operationError(
          'ARGUMENT_INVALID',
          'admission',
          'Operation identity is not bounded.',
        ),
      );
    if (capture.owner.generation <= this.revokedGeneration)
      throw new OperationFailure(
        operationError(
          'SESSION_RESET',
          'admission',
          'The captured generation has been revoked.',
        ),
      );
    if (
      this.claims.has(operationId) ||
      this.endpoints.has(operationId) ||
      this.listeners.has(operationId)
    )
      throw new OperationFailure(
        operationError(
          'REQUEST_CONFLICT',
          'admission',
          'An operation already owns this launch claim.',
        ),
      );
    const normalized = normalizeResources(resources);
    const totals = this.totals();
    totals.processes += normalized.processes;
    totals.streams += normalized.streams;
    totals.ptys += normalized.ptys;
    totals.listeners += normalized.listeners;
    const limits = capture.limits;
    const bounds = [
      [
        'operations.activePerSession',
        this.claims.size + this.listeners.size + 1,
        limits.operations.activePerSession,
      ],
      ['processes.perSession', totals.processes, limits.processes.perSession],
      ['streams.perSession', totals.streams, limits.streams.perSession],
      ['processes.ptyPerSession', totals.ptys, limits.processes.ptyPerSession],
      ['listeners.perSession', totals.listeners, limits.listeners.perSession],
    ] as const;
    for (const [dimension, used, limit] of bounds) {
      if (used > limit)
        throw new OperationFailure(
          operationError(
            'CAPACITY_EXCEEDED',
            'admission',
            'Session resource capacity is exhausted.',
            { dimension, scope: 'session', retryable: true },
          ),
        );
    }
    const claim: Claim = {
      operationId,
      requestId,
      capture,
      resources: normalized,
      controller: new AbortController(),
    };
    this.claims.set(operationId, claim);
    let held = true;
    let state:
      | 'fresh'
      | 'pending'
      | 'admitted'
      | 'dispatching'
      | 'started'
      | 'uncertain'
      | 'released' = 'fresh';
    let record: AdmissionRecord | undefined;
    let startToken: string | undefined;
    const releaseAdmission = () => {
      if (held) {
        held = false;
        unlock();
      }
    };
    const remove = () => {
      this.claims.delete(operationId);
      state = 'released';
      releaseAdmission();
    };
    const revoked = (): OperationError =>
      claim.controller.signal.aborted
        ? structuredClone(claim.controller.signal.reason as OperationError)
        : operationError(
            'SESSION_RESET',
            'admission',
            'The operation launch claim is not dispatchable.',
          );
    const checkLookup = (lookup: AdmissionCandidate['lookup']): void => {
      if (
        lookup.lookupKind !== 'operation' ||
        lookup.operation.operationId !== operationId
      )
        throw new OperationFailure(
          operationError(
            'ARGUMENT_INVALID',
            'admission',
            'The lookup must identify the captured operation.',
          ),
        );
    };
    const assertLaunchable = () => {
      if (state !== 'started' || claim.controller.signal.aborted)
        throw new OperationFailure(revoked());
    };
    return {
      operationId,
      requestId,
      capture,
      signal: claim.controller.signal,
      releaseAdmission,
      assertLaunchable,
      rollbackUnsubmitted: () => {
        if (state !== 'fresh')
          throw new Error(
            'Submitted operation claims require durable resolution.',
          );
        remove();
      },
      admit: async (candidate) => {
        if (!held || state !== 'fresh')
          throw new Error('Admission requires the original held launch lease.');
        if (claim.controller.signal.aborted) {
          remove();
          return { kind: 'rejected', error: revoked() };
        }
        checkLookup(candidate.lookup);
        const capturedCandidate = structuredClone(candidate);
        state = 'pending';
        let decision: AdmissionDecision;
        try {
          decision = await this.admission.admitOrResolve({
            ...capturedCandidate,
            requestId,
            kind: 'operation',
            owner: { ...capture.owner },
            configVersion: capture.configVersion,
            reservations: {
              'operations.activeGlobal': 1,
              'processes.global': claim.resources.processes,
              'streams.global': claim.resources.streams,
              'processes.ptyGlobal': claim.resources.ptys,
              ...(claim.resources.listeners === 0
                ? {}
                : {
                    'listeners.global': claim.resources.listeners,
                  }),
            },
          });
        } catch (error) {
          state = 'uncertain';
          releaseAdmission();
          throw error;
        }
        if (decision.kind === 'committed') {
          record = structuredClone(decision.record);
          startToken = decision.startToken;
          state = 'admitted';
        } else if (decision.kind === 'uncertain') {
          record =
            decision.record === null
              ? undefined
              : structuredClone(decision.record);
          state = 'uncertain';
          releaseAdmission();
        } else remove();
        return decision;
      },
      dispatch: async (lookup) => {
        if (
          !held ||
          state !== 'admitted' ||
          record === undefined ||
          startToken === undefined
        )
          throw new Error(
            "Dispatch requires this lease's acknowledged admission.",
          );
        if (claim.controller.signal.aborted) {
          releaseAdmission();
          return { kind: 'rejected', error: revoked() };
        }
        checkLookup(lookup);
        const capturedLookup = structuredClone(lookup);
        state = 'dispatching';
        try {
          const decision = await this.admission.transition(
            {
              requestId,
              version: record.version,
              owner: record.owner,
              workerIncarnation: record.workerIncarnation,
            },
            { kind: 'dispatch', startToken, lookup: capturedLookup },
          );
          if (decision.kind === 'committed') {
            record = structuredClone(decision.record);
            state = 'started';
          } else
            state = decision.kind === 'uncertain' ? 'uncertain' : 'admitted';
          return decision;
        } catch (error) {
          state = 'uncertain';
          throw error;
        } finally {
          releaseAdmission();
        }
      },
      releaseAfterResolution: (decision) => {
        const resolved = decision.record;
        if (state === 'released') return;
        if (
          state === 'fresh' ||
          state === 'pending' ||
          state === 'dispatching' ||
          resolved.requestId !== requestId ||
          resolved.kind !== 'operation' ||
          resolved.lookup.lookupKind !== 'operation' ||
          resolved.lookup.operation.operationId !== operationId ||
          !resolved.reservationsReleased ||
          resolved.lifecycleResolvedAt === null ||
          (resolved.phase !== 'terminal' && resolved.phase !== 'lost') ||
          !sameOwner(resolved.owner, capture.owner) ||
          resolved.configVersion !== capture.configVersion ||
          (record !== undefined &&
            (resolved.version <= record.version ||
              resolved.workerIncarnation !== record.workerIncarnation))
        )
          throw new Error(
            'The operation claim requires a matching committed lifecycle resolution.',
          );
        remove();
      },
    };
  }

  /**
   * Reserve stream capacity for a standalone endpoint. The endpoint shares the
   * session's totals and revocation with operations, but never consumes the
   * operation table, so a full operation set does not block an endpoint.
   */
  reserveEndpoint(
    endpointId: string,
    requestId: string,
    capture: ManagedCapture,
    resources: ManagedResources,
    unlock: () => void,
  ): EndpointClaimHandle {
    if (
      !endpointId ||
      endpointId.length > 256 ||
      !requestId ||
      requestId.length > 256
    )
      throw new OperationFailure(
        operationError(
          'ARGUMENT_INVALID',
          'admission',
          'Endpoint identity is not bounded.',
        ),
      );
    if (capture.owner.generation <= this.revokedGeneration)
      throw new OperationFailure(
        operationError(
          'SESSION_RESET',
          'admission',
          'The captured generation has been revoked.',
        ),
      );
    if (
      this.claims.has(endpointId) ||
      this.endpoints.has(endpointId) ||
      this.listeners.has(endpointId)
    )
      throw new OperationFailure(
        operationError(
          'REQUEST_CONFLICT',
          'admission',
          'An operation or endpoint already owns this identity.',
        ),
      );
    const normalized = normalizeResources(resources);
    const totals = this.totals();
    totals.processes += normalized.processes;
    totals.streams += normalized.streams;
    totals.ptys += normalized.ptys;
    totals.listeners += normalized.listeners;
    const limits = capture.limits;
    const bounds = [
      ['processes.perSession', totals.processes, limits.processes.perSession],
      ['streams.perSession', totals.streams, limits.streams.perSession],
      ['processes.ptyPerSession', totals.ptys, limits.processes.ptyPerSession],
      ['listeners.perSession', totals.listeners, limits.listeners.perSession],
    ] as const;
    for (const [dimension, used, limit] of bounds) {
      if (used > limit)
        throw new OperationFailure(
          operationError(
            'CAPACITY_EXCEEDED',
            'admission',
            'Session resource capacity is exhausted.',
            { dimension, scope: 'session', retryable: true },
          ),
        );
    }
    const claim: Claim = {
      operationId: endpointId,
      requestId,
      capture,
      resources: normalized,
      controller: new AbortController(),
    };
    this.endpoints.set(endpointId, claim);
    // The session lifecycle fence covers only the synchronous registration.
    // Releasing it here keeps an endpoint from owning the session mutex for its
    // whole lifetime, which would block the next evaluation from admitting.
    unlock();
    let held = true;
    return {
      endpointId,
      requestId,
      capture,
      signal: claim.controller.signal,
      release: () => {
        if (!held) return;
        held = false;
        if (this.endpoints.get(endpointId) === claim) {
          this.endpoints.delete(endpointId);
        }
      },
    };
  }

  /**
   * Reserve one listener: a session job/active-operation slot plus one listener
   * slot. The listener remains an endpoint admission; this layer only holds
   * capacity and revocation. The fence is released with the synchronous
   * registration, and the capacity hold is released exactly once by the caller
   * after cleanup and durable resolution are proved.
   */
  reserveListener(
    listenerId: string,
    requestId: string,
    capture: ManagedCapture,
    resources: ManagedResources,
    unlock: () => void,
  ): ListenerClaimHandle {
    if (
      !listenerId ||
      listenerId.length > 256 ||
      !requestId ||
      requestId.length > 256
    )
      throw new OperationFailure(
        operationError(
          'ARGUMENT_INVALID',
          'admission',
          'Listener identity is not bounded.',
        ),
      );
    if (capture.owner.generation <= this.revokedGeneration)
      throw new OperationFailure(
        operationError(
          'SESSION_RESET',
          'admission',
          'The captured generation has been revoked.',
        ),
      );
    if (
      this.claims.has(listenerId) ||
      this.endpoints.has(listenerId) ||
      this.listeners.has(listenerId)
    )
      throw new OperationFailure(
        operationError(
          'REQUEST_CONFLICT',
          'admission',
          'An operation, endpoint or listener already owns this identity.',
        ),
      );
    const normalized = normalizeResources({
      ...resources,
      listeners: resources.listeners === undefined ? 1 : resources.listeners,
    });
    if (normalized.listeners !== 1)
      throw new OperationFailure(
        operationError(
          'ARGUMENT_INVALID',
          'admission',
          'A listener reservation must own exactly one listener slot.',
        ),
      );
    const totals = this.totals();
    totals.processes += normalized.processes;
    totals.streams += normalized.streams;
    totals.ptys += normalized.ptys;
    totals.listeners += normalized.listeners;
    const limits = capture.limits;
    const bounds = [
      [
        'operations.activePerSession',
        this.claims.size + this.listeners.size + 1,
        limits.operations.activePerSession,
      ],
      ['processes.perSession', totals.processes, limits.processes.perSession],
      ['streams.perSession', totals.streams, limits.streams.perSession],
      ['processes.ptyPerSession', totals.ptys, limits.processes.ptyPerSession],
      ['listeners.perSession', totals.listeners, limits.listeners.perSession],
    ] as const;
    for (const [dimension, used, limit] of bounds) {
      if (used > limit)
        throw new OperationFailure(
          operationError(
            'CAPACITY_EXCEEDED',
            'admission',
            'Session resource capacity is exhausted.',
            { dimension, scope: 'session', retryable: true },
          ),
        );
    }
    const claim: Claim = {
      operationId: listenerId,
      requestId,
      capture,
      resources: normalized,
      controller: new AbortController(),
    };
    this.listeners.set(listenerId, claim);
    // The lifecycle fence covers only the synchronous registration.
    unlock();
    let held = true;
    return {
      endpointId: listenerId,
      requestId,
      capture,
      signal: claim.controller.signal,
      release: () => {
        if (!held) return;
        held = false;
        if (this.listeners.get(listenerId) === claim) {
          this.listeners.delete(listenerId);
        }
      },
    };
  }

  private totals(): {
    processes: number;
    streams: number;
    ptys: number;
    listeners: number;
  } {
    const totals = { processes: 0, streams: 0, ptys: 0, listeners: 0 };
    for (const claim of [
      ...this.claims.values(),
      ...this.endpoints.values(),
      ...this.listeners.values(),
    ]) {
      totals.processes += claim.resources.processes;
      totals.streams += claim.resources.streams;
      totals.ptys += claim.resources.ptys;
      totals.listeners += claim.resources.listeners;
    }
    return totals;
  }
}

function normalizeResources(resources: ManagedResources): {
  readonly processes: number;
  readonly streams: number;
  readonly ptys: number;
  readonly listeners: number;
} {
  const normalized = {
    processes: resources.processes,
    streams: resources.streams,
    ptys: resources.ptys,
    listeners: resources.listeners === undefined ? 0 : resources.listeners,
  };
  for (const value of Object.values(normalized)) {
    if (!Number.isSafeInteger(value) || value < 0)
      throw new OperationFailure(
        operationError(
          'ARGUMENT_INVALID',
          'admission',
          'Resource reservations must be exact non-negative integers.',
        ),
      );
  }
  return normalized;
}

function sameOwner(a: Owner | null, b: Readonly<Owner>): boolean {
  return (
    a !== null &&
    a.hostId === b.hostId &&
    a.brokerInstance === b.brokerInstance &&
    a.sessionId === b.sessionId &&
    a.generation === b.generation
  );
}

/** Freeze an owned copy; callers cannot mutate a captured config through aliases. */
export function freezeCapture(value: ManagedCapture): ManagedCapture {
  const copy = structuredClone(value);
  const freeze = (object: object): void => {
    for (const child of Object.values(object))
      if (child && typeof child === 'object') freeze(child);
    Object.freeze(object);
  };
  freeze(copy);
  return copy;
}
