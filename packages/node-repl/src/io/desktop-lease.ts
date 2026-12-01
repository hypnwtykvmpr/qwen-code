/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * One desktop lease coordinator per broker process.
 *
 * A physical desktop is shared state: independent JS heaps do not create
 * independent desktops, so only one holder may drive it at a time. Every
 * mutating call carries the caller's session and generation; a non-holder is
 * refused and a stale generation is reported as such.
 *
 * Scope: single process. Cross-process coordination is I53-B.
 */

import { randomBytes } from 'node:crypto';

import type {
  DesktopLockBinding,
  DesktopLockHandoffCall,
} from './native-ownership.js';
import type {
  CapabilityName,
  CapabilitySet,
  DesktopLease,
  DesktopReleaseResult,
  DesktopPreviousHolder,
  DesktopStatus,
  OperationError,
  Owner,
} from './types.js';

export type DesktopLeaseOutcome<T> =
  | { ok: true; value: T }
  | { ok: false; error: OperationError };

/** Every mutating call names its caller; the leaseId alone is never authority. */
export interface DesktopCaller {
  readonly sessionId: string;
  readonly generation: number;
}

const DEFAULT_LEASE_MS = 30_000;
const MAX_RENEW_AHEAD_MS = 120_000;
const DEFAULT_QUIESCE_MS = 5_000;
const MAX_RECORDS = 256;
const RETRY_AFTER_MS = 250;

/** The login/display this process drives; a lease belongs to exactly one. */
export interface DesktopSessionIdentity {
  loginSession: string;
  display: string;
}

/**
 * The native lock scope a coordinator uses. Without an injected identity the
 * native lock derives the login and display from the process itself; with one,
 * the namespace is keyed by that identity.
 */
export function desktopLockScope(
  base: string,
  identity?: DesktopSessionIdentity,
): string {
  if (identity === undefined) return base;
  const safe = (text: string) => text.replace(/[^A-Za-z0-9-]/g, '-');
  return `${base}_login-${safe(identity.loginSession)}${
    identity.display === '' ? '' : `_display-${safe(identity.display)}`
  }`;
}

interface HeldLease {
  leaseId: string;
  epoch: string;
  owner: Owner;
  requestId: string;
  acquiredAt: string;
  expiresAtMs: number;
  inFlightActions: number;
  draining: boolean;
  quarantine: boolean;
  /** An admitted action was abandoned: its native end was never observed. */
  abandoned: boolean;
  lockHeld: boolean;
  previousHolder?: DesktopPreviousHolder;
  identity?: DesktopSessionIdentity;
}

interface Waiter {
  resolve(granted: boolean): void;
  timer: NodeJS.Timeout;
}

interface ReplayRecord {
  ownerKey: string;
  kind: 'acquire' | 'handoff' | 'pause';
  params: string;
  leaseId: string | null;
  result: unknown | null;
}

export interface DesktopLeaseCoordinatorOptions {
  readonly hostId: string;
  readonly brokerInstance: string;
  readonly now: () => number;
  readonly wallClock?: () => Date;
  readonly capabilities: () => CapabilitySet;
  readonly defaultLeaseMs?: number;
  readonly maxRenewAheadMs?: number;
  readonly quiesceMs?: number;
  /** Optional per-login native lock; without it the lease stays single-process. */
  readonly lock?: DesktopLockBinding;
  /** Lock scope, normally the installation id. */
  readonly lockScope?: string;
  /**
   * Which desktop functions the gate may admit. Defaults to the reported
   * capability; a broker whose facade is gated but untested on this host admits
   * through the lease while reporting the function as unsupported.
   */
  readonly admits?: (capability: CapabilityName) => boolean;
  /**
   * Test-only seam: the login and display this coordinator drives, standing in
   * for the identity the native lock reads from the process. No server sets it,
   * so no MCP request can reach it.
   */
  readonly identitySource?: () => DesktopSessionIdentity;
}

/**
 * An admitted action names its caller too: the bridge supplies the session and
 * generation that own the kernel, so an action taken with a leaseId that moved
 * to another session is refused instead of charged to the successor.
 */
export interface DesktopLeaseAdmit {
  readonly leaseId: string;
  readonly caller: DesktopCaller;
  readonly capability: CapabilityName;
  /**
   * The observation generation an element reference was taken under; a later
   * input outside the lease refuses it.
   */
  readonly observation?: number;
}

function leaseError(
  code: OperationError['code'],
  phase: OperationError['phase'],
  message: string,
  extra: Partial<OperationError> = {},
): OperationError {
  return { code, phase, message, retryable: false, ...extra };
}

const ownerKey = (caller: DesktopCaller): string =>
  `${caller.sessionId}#${caller.generation}`;

export class DesktopLeaseCoordinator {
  private lease: HeldLease | null = null;
  private epochCounter = 0;
  private readonly records = new Map<string, ReplayRecord>();
  private readonly waiters = new Set<Waiter>();
  private expiryTimer: NodeJS.Timeout | null = null;
  private handoffCounter = 0;
  /** An abandoned holder's unknown quiescence, reported to the next grant. */
  private carriedUncertainty: DesktopPreviousHolder | null = null;
  /** Bumped by every input outside the lease that this coordinator learns of. */
  private observationGeneration = 0;
  private lastExternalInput: 'legacy' | 'external' | null = null;
  private readonly defaultLeaseMs: number;
  private readonly maxRenewAheadMs: number;
  private readonly quiesceMs: number;
  private readonly wallClock: () => Date;

  constructor(private readonly options: DesktopLeaseCoordinatorOptions) {
    this.defaultLeaseMs = options.defaultLeaseMs ?? DEFAULT_LEASE_MS;
    this.maxRenewAheadMs = options.maxRenewAheadMs ?? MAX_RENEW_AHEAD_MS;
    this.quiesceMs = options.quiesceMs ?? DEFAULT_QUIESCE_MS;
    this.wallClock = options.wallClock ?? (() => new Date());
  }

  status(input: {
    leaseId?: string;
    caller: DesktopCaller;
  }): DesktopLeaseOutcome<DesktopStatus> {
    this.reconcile();
    const lease = this.lease;
    if (
      input.leaseId !== undefined &&
      (lease === null || lease.leaseId !== input.leaseId)
    )
      return { ok: false, error: this.notOwned() };
    const holder = lease === null ? null : this.snapshot(lease);
    const isHolder = lease !== null && this.holds(lease, input.caller);
    return {
      ok: true,
      value: {
        epoch: lease === null ? this.epochName() : lease.epoch,
        state:
          lease === null ? 'free' : lease.quarantine ? 'uncertain' : 'held',
        ...(lease?.previousHolder === undefined
          ? {}
          : { previousHolder: lease.previousHolder }),
        // A non-holder never receives a usable leaseId.
        holder:
          holder === null || isHolder ? holder : { ...holder, leaseId: '' },
        inFlightActions: lease?.inFlightActions ?? 0,
        waiters: this.waiters.size,
        capabilities: structuredClone(this.options.capabilities()),
      },
    };
  }

  async acquire(input: {
    requestId: string;
    caller: DesktopCaller;
    deadlineMs?: number;
    /** A cancelled request is never granted, even if the desktop frees later. */
    signal?: AbortSignal;
  }): Promise<DesktopLeaseOutcome<DesktopLease>> {
    this.reconcile();
    const signal = input.signal;
    const aborted = (): boolean => signal?.aborted === true;
    if (aborted()) return { ok: false, error: this.cancelled() };
    const replay = this.replay(
      input.requestId,
      input.caller,
      'acquire',
      'acquire',
    );
    if (replay.kind === 'error') return replay;
    if (replay.kind === 'lease') return replay;
    if (this.lease !== null) {
      if (input.deadlineMs === undefined)
        return { ok: false, error: this.busy() };
      const granted = await this.waitForRelease(input.deadlineMs, signal);
      if (aborted()) return { ok: false, error: this.cancelled() };
      this.reconcile();
      // A concurrent waiter with the same requestId replays the grant.
      const late = this.replay(
        input.requestId,
        input.caller,
        'acquire',
        'acquire',
      );
      if (late.kind === 'error') return late;
      if (late.kind === 'lease') return late;
      if (!granted || this.lease !== null)
        return { ok: false, error: this.deadline('acquire') };
    }
    const granted = this.grant(input.requestId, input.caller);
    if (!granted.ok) return granted;
    const lease = granted.value;
    this.remember(
      input.requestId,
      input.caller,
      'acquire',
      'acquire',
      lease.leaseId,
      null,
    );
    return { ok: true, value: this.snapshot(lease) };
  }

  renew(input: {
    leaseId: string;
    caller: DesktopCaller;
    aheadMs?: number;
  }): DesktopLeaseOutcome<DesktopLease> {
    this.reconcile();
    const lease = this.require(input.leaseId, input.caller);
    if (!lease.ok) return lease;
    if (input.aheadMs !== undefined) {
      if (
        !Number.isSafeInteger(input.aheadMs) ||
        input.aheadMs <= 0 ||
        input.aheadMs > this.maxRenewAheadMs
      )
        return {
          ok: false,
          error: leaseError(
            'ARGUMENT_INVALID',
            'admission',
            `aheadMs must be an exact positive count up to ${this.maxRenewAheadMs}.`,
            { dimension: 'aheadMs' },
          ),
        };
    }
    lease.value.expiresAtMs =
      this.options.now() + (input.aheadMs ?? this.defaultLeaseMs);
    this.scheduleExpiry();
    return { ok: true, value: this.snapshot(lease.value) };
  }

  async release(input: {
    leaseId: string;
    caller: DesktopCaller;
    quiesce?: boolean;
  }): Promise<DesktopLeaseOutcome<DesktopReleaseResult>> {
    this.reconcile();
    const known = this.require(input.leaseId, input.caller);
    if (!known.ok) return known;
    const lease = known.value;
    if (lease.inFlightActions > 0) {
      if (input.quiesce !== true) return { ok: false, error: this.busy() };
      lease.draining = true;
      const drained = await this.waitForQuiescence(lease);
      if (this.lease !== lease) {
        lease.draining = false;
        return { ok: false, error: this.changedDuringDrain() };
      }
      if (!drained) {
        lease.draining = false;
        return {
          ok: false,
          error: this.deadline('release', lease.inFlightActions),
        };
      }
    }
    if (this.lease !== lease)
      return { ok: false, error: this.changedDuringDrain() };
    const result: DesktopReleaseResult = {
      leaseId: lease.leaseId,
      releasedAt: this.wallClock().toISOString(),
      quiesced: lease.inFlightActions === 0,
      inFlightActions: lease.inFlightActions,
    };
    this.free();
    return { ok: true, value: result };
  }

  async handoff(input: {
    leaseId: string;
    caller: DesktopCaller;
    toSession: string;
    toGeneration: number;
    requestId: string;
  }): Promise<DesktopLeaseOutcome<DesktopLease>> {
    this.reconcile();
    const params = `${input.toSession}#${input.toGeneration}`;
    // A successful handoff replays before the old leaseId is required.
    const replay = this.replay(
      input.requestId,
      input.caller,
      'handoff',
      params,
    );
    if (replay.kind === 'error') return replay;
    if (replay.kind === 'lease') return replay;
    const known = this.require(input.leaseId, input.caller);
    if (!known.ok) return known;
    if (known.value.inFlightActions > 0)
      return { ok: false, error: this.busy() };
    const predecessor = known.value;
    const lock = this.options.lock;
    const leaseId = 'lease.' + randomBytes(16).toString('hex');
    if (lock !== undefined) {
      // A handoff cannot move the lease to another login or display, and the
      // record moves to the successor before the local lease does, so a failed
      // check or rewrite leaves the predecessor holding both.
      const identityFailure = this.checkLockIdentity(lock);
      if (identityFailure !== null)
        return { ok: false, error: identityFailure };
      const failure = this.rewriteLockRecord(
        lock,
        input.toSession,
        input.toGeneration,
        leaseId,
      );
      if (failure !== null) return { ok: false, error: failure };
    }
    this.free({ keepLock: lock !== undefined });
    const nextGrant = this.grant(
      input.requestId,
      { sessionId: input.toSession, generation: input.toGeneration },
      {
        handoff: {
          base: predecessor.epoch.replace(/\.h\d+$/, ''),
          leaseId,
          ...(predecessor.previousHolder === undefined
            ? {}
            : { previousHolder: predecessor.previousHolder }),
        },
      },
    );
    if (!nextGrant.ok) return nextGrant;
    const next = nextGrant.value;
    this.remember(
      input.requestId,
      input.caller,
      'handoff',
      params,
      next.leaseId,
      null,
    );
    return { ok: true, value: this.snapshot(next) };
  }

  async pause(input: {
    requestId: string;
    caller: DesktopCaller;
    deadlineMs?: number;
  }): Promise<DesktopLeaseOutcome<{ pausedAt: string; epoch: string }>> {
    this.reconcile();
    const replay = this.replay(input.requestId, input.caller, 'pause', 'pause');
    if (replay.kind === 'error') return replay;
    if (replay.kind === 'value')
      return {
        ok: true,
        value: replay.value as { pausedAt: string; epoch: string },
      };
    const lease = this.lease;
    if (lease === null) {
      const value = {
        pausedAt: this.wallClock().toISOString(),
        epoch: this.epochName(),
      };
      this.remember(
        input.requestId,
        input.caller,
        'pause',
        'pause',
        null,
        value,
      );
      return { ok: true, value: { ...value } };
    }
    const owned = this.require(lease.leaseId, input.caller);
    if (!owned.ok) return owned;
    if (lease.inFlightActions > 0) {
      lease.draining = true;
      const drained = await this.waitForQuiescence(
        lease,
        input.deadlineMs ?? this.quiesceMs,
      );
      if (this.lease !== lease) {
        lease.draining = false;
        return { ok: false, error: this.changedDuringDrain() };
      }
      if (!drained) {
        lease.draining = false;
        return { ok: false, error: this.deadline('pause') };
      }
    }
    if (this.lease !== lease)
      return { ok: false, error: this.changedDuringDrain() };
    this.free();
    const value = {
      pausedAt: this.wallClock().toISOString(),
      epoch: this.epochName(),
    };
    this.remember(input.requestId, input.caller, 'pause', 'pause', null, value);
    return { ok: true, value: { ...value } };
  }

  admitAction(
    input: DesktopLeaseAdmit,
  ): DesktopLeaseOutcome<{ leaseId: string; observation: number }> {
    this.reconcile();
    const known = this.require(input.leaseId, input.caller);
    if (!known.ok) return known;
    const lease = known.value;
    if (lease.draining)
      return { ok: false, error: this.busy('A desktop drain is in progress.') };
    if (lease.quarantine) return { ok: false, error: this.uncertain() };
    const capability = this.options.capabilities().features[input.capability];
    const admissible =
      this.options.admits === undefined
        ? capability !== undefined && capability.supported
        : this.options.admits(input.capability);
    if (!admissible)
      return {
        ok: false,
        error: leaseError(
          'CAPABILITY_UNAVAILABLE',
          'admission',
          'The requested desktop function is not supported on this host.',
          { capability: input.capability, certainty: 'proved' },
        ),
      };
    if (
      input.observation !== undefined &&
      input.observation !== this.observationGeneration
    )
      return {
        ok: false,
        error: leaseError(
          'ARGUMENT_INVALID',
          'admission',
          `${this.lastExternalInput === 'legacy' ? 'Legacy' : 'External'} input outside the desktop lease may have changed the desktop since this element reference was observed; observe again before acting on it.`,
          { dimension: 'element', certainty: 'proved' },
        ),
      };
    lease.inFlightActions += 1;
    return {
      ok: true,
      value: {
        leaseId: lease.leaseId,
        observation: this.observationGeneration,
      },
    };
  }

  /**
   * Record input that did not pass the lease: a legacy kernel's ungated driver
   * or an external event. Every earlier observation stops vouching for the
   * element references taken from it.
   */
  noteExternalInput(input: { source: 'legacy' | 'external' }): void {
    this.observationGeneration += 1;
    this.lastExternalInput = input.source;
  }

  /**
   * Only the holder that admitted an action settles it. A predecessor kernel
   * that still carries a handed-off leaseId must not release the successor's
   * in-flight count, or a drain would prove a quiescence nobody observed.
   */
  settleAction(input: { leaseId: string; caller: DesktopCaller }): boolean {
    const lease = this.lease;
    if (lease === null || lease.leaseId !== input.leaseId) return false;
    if (!this.holds(lease, input.caller)) return false;
    lease.inFlightActions = Math.max(0, lease.inFlightActions - 1);
    return true;
  }

  /**
   * The manager owns in-flight accounting: when a kernel dies, its admitted
   * actions can no longer be settled by that kernel. Decrement them and mark
   * the lease uncertain so ownership is not claimed while quiescence is unproved.
   */
  abandonActions(input: { leaseId: string; count: number }): void {
    const lease = this.lease;
    if (lease === null || lease.leaseId !== input.leaseId) return;
    lease.inFlightActions = Math.max(
      0,
      lease.inFlightActions - Math.max(0, input.count),
    );
    lease.quarantine = true;
    lease.abandoned = true;
    this.grantWaiters();
  }

  dispose(): void {
    this.free();
    this.carriedUncertainty = null;
    this.records.clear();
  }

  private grant(
    requestId: string,
    caller: DesktopCaller,
    options: {
      handoff?: {
        base: string;
        leaseId: string;
        previousHolder?: DesktopPreviousHolder;
      };
    } = {},
  ): { ok: true; value: HeldLease } | { ok: false; error: OperationError } {
    const lock = this.options.lock;
    let epochName: string;
    let previousHolder: DesktopPreviousHolder | undefined;
    let lockIdentity: DesktopSessionIdentity | undefined;
    let lockHeld = false;
    if (lock === undefined) {
      epochName = this.epochName();
    } else {
      if (options.handoff !== undefined) {
        this.handoffCounter += 1;
        epochName = `${options.handoff.base}.h${this.handoffCounter}`;
        previousHolder = options.handoff.previousHolder;
        lockHeld = true;
      } else {
        const injected = this.options.identitySource?.();
        const scope = desktopLockScope(
          this.options.lockScope ?? this.options.hostId,
          injected,
        );
        let acquired;
        try {
          acquired = lock.acquire(
            scope,
            caller.sessionId,
            this.options.hostId,
            this.options.brokerInstance,
            caller.generation,
            Date.now(),
          );
        } catch {
          acquired = {
            ok: false as const,
            code: 'CAPABILITY_UNAVAILABLE',
            message: 'The desktop lock failed.',
          };
        }
        if (!acquired.ok)
          return {
            ok: false,
            error: leaseError(
              'CAPABILITY_UNAVAILABLE',
              'admission',
              acquired.message,
              { capability: 'io.desktop.lease', certainty: 'uncertain' },
            ),
          };
        if (!acquired.acquired)
          return {
            ok: false,
            error: leaseError(
              'ENDPOINT_BUSY',
              'admission',
              acquired.holder === null
                ? 'Another process holds the desktop.'
                : `Another process holds the desktop: ${acquired.holder.sessionId}#${acquired.holder.generation}.`,
              {
                retryable: true,
                retryAfterMs: 250,
                certainty: 'proved',
              },
            ),
          };
        lockHeld = true;
        this.handoffCounter = 0;
        epochName = `lock.${acquired.epoch}`;
        previousHolder = this.previousFrom(acquired.prior);
        if (injected !== undefined) lockIdentity = { ...injected };
        else if (
          typeof acquired.loginSession === 'string' &&
          typeof acquired.display === 'string'
        )
          lockIdentity = {
            loginSession: acquired.loginSession,
            display: acquired.display,
          };
      }
    }

    // A predecessor that abandoned an action left quiescence unknown; the next
    // holder is told so, whatever the lock record says about a clean release.
    if (this.carriedUncertainty !== null) {
      previousHolder = this.carriedUncertainty;
      this.carriedUncertainty = null;
    }
    this.epochCounter += 1;
    const lease: HeldLease = {
      leaseId:
        options.handoff?.leaseId ?? 'lease.' + randomBytes(16).toString('hex'),
      epoch: epochName,
      owner: {
        hostId: this.options.hostId as Owner['hostId'],
        brokerInstance: this.options.brokerInstance as Owner['brokerInstance'],
        sessionId: caller.sessionId as Owner['sessionId'],
        generation: caller.generation,
      },
      requestId,
      acquiredAt: this.wallClock().toISOString(),
      expiresAtMs: this.options.now() + this.defaultLeaseMs,
      inFlightActions: 0,
      draining: false,
      // Unknown predecessor quiescence admits no input until this holder cycles.
      quarantine: previousHolder?.inFlight === 'unknown',
      abandoned: false,
      lockHeld,
      ...(previousHolder === undefined ? {} : { previousHolder }),
      ...(lockIdentity === undefined ? {} : { identity: lockIdentity }),
    };
    this.lease = lease;
    this.scheduleExpiry();
    return { ok: true, value: lease };
  }

  private previousFrom(prior: unknown): DesktopPreviousHolder | undefined {
    if (prior === null || typeof prior !== 'object') return undefined;
    const value = prior as {
      state?: unknown;
      left?: unknown;
      holder?: Record<string, unknown>;
    };
    if (value.state === 'unreadable')
      return { identity: null, left: 'unknown', inFlight: 'unknown' };
    if (value.state !== 'known') return undefined;
    const holder = value.holder;
    const left =
      value.left === 'released' || value.left === 'abandoned'
        ? value.left
        : 'unknown';
    const text = (key: string): string | null =>
      holder !== undefined && typeof holder[key] === 'string' && holder[key]
        ? (holder[key] as string)
        : null;
    const count = (key: string): number | null =>
      holder !== undefined &&
      typeof holder[key] === 'number' &&
      Number.isSafeInteger(holder[key])
        ? (holder[key] as number)
        : null;
    const pid = count('pid');
    const hostId = text('hostId');
    const brokerInstance = text('brokerInstance');
    const sessionId = text('sessionId');
    const generation = count('generation');
    const acquiredAtWallMs = count('acquiredAtWallMs');
    const identity =
      pid === null ||
      hostId === null ||
      brokerInstance === null ||
      sessionId === null ||
      generation === null ||
      acquiredAtWallMs === null
        ? null
        : {
            pid,
            hostId,
            brokerInstance,
            sessionId,
            generation,
            acquiredAt: new Date(acquiredAtWallMs).toISOString(),
          };
    return { identity, left, inFlight: left === 'released' ? 0 : 'unknown' };
  }

  /**
   * Refuses a handoff when the process no longer drives the login/display the
   * lease was acquired on. An addon without the identity export, or a lease
   * acquired without one, makes no claim either way.
   */
  private checkLockIdentity(lock: DesktopLockBinding): OperationError | null {
    const source = this.options.identitySource;
    const probe =
      source === undefined
        ? lock.identity
        : () => ({ ok: true as const, ...source() });
    const held = this.lease?.identity;
    if (probe === undefined || held === undefined) return null;
    let current: NonNullable<
      ReturnType<NonNullable<DesktopLockBinding['identity']>>
    >;
    try {
      current = probe();
    } catch {
      return leaseError(
        'CAPABILITY_UNAVAILABLE',
        'admission',
        'The desktop login and display identity could not be read.',
        { capability: 'io.desktop.lease', certainty: 'uncertain' },
      );
    }
    if (!current.ok)
      return leaseError(
        'CAPABILITY_UNAVAILABLE',
        'admission',
        current.message,
        {
          capability: 'io.desktop.lease',
          certainty: 'uncertain',
        },
      );
    if (
      current.loginSession !== held.loginSession ||
      current.display !== held.display
    )
      return leaseError(
        'CAPABILITY_UNAVAILABLE',
        'admission',
        'The desktop lease belongs to a different login or display session.',
        { capability: 'io.desktop.lease', certainty: 'proved' },
      );
    return null;
  }

  /**
   * Moves the native holder record to the successor while this process keeps
   * the lock. An addon without the export leaves the record naming the
   * acquiring session; that limitation is reported in the capability detail.
   */
  private rewriteLockRecord(
    lock: DesktopLockBinding,
    toSession: string,
    toGeneration: number,
    leaseId: string,
  ): OperationError | null {
    const handoff = lock.handoff;
    if (handoff === undefined) return null;
    let outcome: ReturnType<DesktopLockHandoffCall>;
    try {
      outcome = handoff(
        toSession,
        this.options.hostId,
        this.options.brokerInstance,
        toGeneration,
        leaseId,
        Date.now(),
      );
    } catch {
      return leaseError(
        'CAPABILITY_UNAVAILABLE',
        'admission',
        'The desktop lock record could not be handed to the successor.',
        { capability: 'io.desktop.lease', certainty: 'uncertain' },
      );
    }
    if (outcome.ok) return null;
    return leaseError('CAPABILITY_UNAVAILABLE', 'admission', outcome.message, {
      capability: 'io.desktop.lease',
      certainty: 'uncertain',
    });
  }

  private free(options: { keepLock?: boolean } = {}): void {
    const previous = this.lease;
    if (
      options.keepLock !== true &&
      previous !== null &&
      previous.lockHeld &&
      this.options.lock !== undefined
    ) {
      try {
        this.options.lock.release();
      } catch {
        // A failed release leaves cleanup to process exit; the lease is still gone.
      }
    }
    if (previous !== null && previous.abandoned)
      this.carriedUncertainty = {
        identity: {
          pid: process.pid,
          hostId: previous.owner.hostId,
          brokerInstance: previous.owner.brokerInstance,
          sessionId: previous.owner.sessionId,
          generation: previous.owner.generation,
          acquiredAt: previous.acquiredAt,
        },
        left: 'abandoned',
        inFlight: 'unknown',
      };
    this.lease = null;
    if (this.expiryTimer !== null) clearTimeout(this.expiryTimer);
    this.expiryTimer = null;
    if (previous !== null) this.epochCounter += 1;
    this.grantWaiters();
  }

  private reconcile(): void {
    const lease = this.lease;
    if (lease === null) return;
    if (lease.expiresAtMs > this.options.now()) return;
    if (lease.inFlightActions > 0) {
      // Expiry never hands the desktop over while an action is in flight.
      lease.quarantine = true;
      return;
    }
    this.free();
  }

  private scheduleExpiry(): void {
    if (this.expiryTimer !== null) clearTimeout(this.expiryTimer);
    const lease = this.lease;
    if (lease === null) return;
    const delay = Math.max(0, lease.expiresAtMs - this.options.now());
    this.expiryTimer = setTimeout(() => {
      this.expiryTimer = null;
      this.reconcile();
    }, delay);
    this.expiryTimer.unref();
  }

  private snapshot(lease: HeldLease): DesktopLease {
    return {
      leaseId: lease.leaseId,
      epoch: lease.epoch,
      owner: { ...lease.owner },
      acquiredAt: lease.acquiredAt,
      ...(lease.previousHolder === undefined
        ? {}
        : { previousHolder: lease.previousHolder }),
      expiresAt: new Date(
        this.wallClock().getTime() + (lease.expiresAtMs - this.options.now()),
      ).toISOString(),
    };
  }

  private epochName(): string {
    return `desktop.${this.epochCounter}`;
  }

  private holds(lease: HeldLease, caller: DesktopCaller): boolean {
    return (
      lease.owner.sessionId === caller.sessionId &&
      lease.owner.generation === caller.generation
    );
  }

  private require(
    leaseId: string,
    caller: DesktopCaller,
  ): DesktopLeaseOutcome<HeldLease> {
    if (
      typeof leaseId !== 'string' ||
      leaseId.length === 0 ||
      leaseId.length > 128
    )
      return {
        ok: false,
        error: leaseError(
          'ARGUMENT_INVALID',
          'admission',
          'leaseId must be a bounded identity.',
        ),
      };
    const lease = this.lease;
    if (lease === null || lease.leaseId !== leaseId)
      return { ok: false, error: this.notOwned() };
    if (lease.owner.sessionId !== caller.sessionId)
      return { ok: false, error: this.notOwned() };
    if (lease.owner.generation !== caller.generation)
      return { ok: false, error: this.staleGeneration() };
    return { ok: true, value: lease };
  }

  private replay(
    requestId: string,
    caller: DesktopCaller,
    kind: ReplayRecord['kind'],
    params: string,
  ):
    | { kind: 'fresh' }
    | { kind: 'lease'; ok: true; value: DesktopLease }
    | { kind: 'value'; ok: true; value: unknown }
    | { kind: 'error'; ok: false; error: OperationError } {
    const recorded = this.records.get(requestId);
    if (recorded === undefined) return { kind: 'fresh' };
    if (
      recorded.ownerKey !== ownerKey(caller) ||
      recorded.kind !== kind ||
      recorded.params !== params
    )
      return { kind: 'error', ok: false, error: this.conflict() };
    if (recorded.result !== null)
      return { kind: 'value', ok: true, value: recorded.result };
    const lease = this.lease;
    if (lease !== null && lease.leaseId === recorded.leaseId)
      return { kind: 'lease', ok: true, value: this.snapshot(lease) };
    return {
      kind: 'error',
      ok: false,
      error: this.conflict(
        'requestId already identified a desktop transition that is no longer live.',
      ),
    };
  }

  private remember(
    requestId: string,
    caller: DesktopCaller,
    kind: ReplayRecord['kind'],
    params: string,
    leaseId: string | null,
    result: unknown | null,
  ): void {
    this.records.set(requestId, {
      ownerKey: ownerKey(caller),
      kind,
      params,
      leaseId,
      result,
    });
    if (this.records.size > MAX_RECORDS) {
      const oldest = this.records.keys().next().value;
      if (oldest !== undefined) this.records.delete(oldest);
    }
  }

  private notOwned(): OperationError {
    return leaseError(
      'OPERATION_NOT_OWNED',
      'admission',
      'The desktop lease is held by another session or does not exist.',
      { certainty: 'proved' },
    );
  }

  private staleGeneration(): OperationError {
    return leaseError(
      'SESSION_GENERATION_STALE',
      'admission',
      "The caller's session generation is older than the lease holder.",
      { certainty: 'proved' },
    );
  }

  private uncertain(): OperationError {
    return leaseError(
      'ENDPOINT_BUSY',
      'admission',
      'Desktop quiescence is uncertain; release or pause before acting.',
      { retryable: true, retryAfterMs: RETRY_AFTER_MS, certainty: 'uncertain' },
    );
  }

  private conflict(
    message = 'requestId was already used with different desktop parameters.',
  ): OperationError {
    return leaseError('REQUEST_CONFLICT', 'admission', message, {
      certainty: 'proved',
    });
  }

  private cancelled(): OperationError {
    return leaseError(
      'DEADLINE_EXPIRED',
      'admission',
      'The desktop acquire request was cancelled; nothing was granted.',
      { certainty: 'proved' },
    );
  }

  private changedDuringDrain(): OperationError {
    return leaseError(
      'OPERATION_NOT_OWNED',
      'admission',
      'The desktop lease changed while waiting; nothing was released.',
      { certainty: 'proved' },
    );
  }

  private busy(
    message = 'The desktop is held by another owner or a drain is in progress.',
  ): OperationError {
    return leaseError('ENDPOINT_BUSY', 'admission', message, {
      retryable: true,
      retryAfterMs: RETRY_AFTER_MS,
      certainty: 'proved',
    });
  }

  private deadline(
    action: 'acquire' | 'release' | 'pause',
    inFlight = 0,
  ): OperationError {
    return leaseError(
      'DEADLINE_EXPIRED',
      'admission',
      `The desktop ${action} wait ended before quiescence.`,
      {
        retryable: true,
        retryAfterMs: RETRY_AFTER_MS,
        certainty: 'uncertain',
        ...(inFlight > 0 ? { dimension: 'inFlightActions' } : {}),
      },
    );
  }

  private waitForRelease(
    deadlineMs: number,
    signal?: AbortSignal,
  ): Promise<boolean> {
    if (!Number.isSafeInteger(deadlineMs) || deadlineMs < 0)
      return Promise.resolve(false);
    return new Promise((resolve) => {
      const finish = (granted: boolean): void => {
        clearTimeout(entry.timer);
        this.waiters.delete(entry);
        signal?.removeEventListener('abort', onAbort);
        resolve(granted);
      };
      const onAbort = (): void => finish(false);
      const entry: Waiter = {
        resolve: finish,
        timer: setTimeout(() => finish(false), deadlineMs),
      };
      entry.timer.unref();
      this.waiters.add(entry);
      signal?.addEventListener('abort', onAbort, { once: true });
      if (this.lease === null) finish(true);
    });
  }

  private waitForQuiescence(
    lease: HeldLease,
    timeoutMs = this.quiesceMs,
  ): Promise<boolean> {
    if (lease.inFlightActions === 0) return Promise.resolve(true);
    const deadline = this.options.now() + Math.max(1, timeoutMs);
    return new Promise((resolve) => {
      const check = (): void => {
        if (this.lease !== lease || lease.inFlightActions === 0) {
          clearInterval(timer);
          resolve(true);
        } else if (this.options.now() >= deadline) {
          clearInterval(timer);
          resolve(false);
        }
      };
      const timer = setInterval(check, 10);
      timer.unref();
    });
  }

  private grantWaiters(): void {
    if (this.lease !== null) return;
    for (const waiter of [...this.waiters]) {
      clearTimeout(waiter.timer);
      this.waiters.delete(waiter);
      waiter.resolve(true);
    }
  }
}

let coordinator: DesktopLeaseCoordinator | null = null;

/** One coordinator per broker process. */
export function setDesktopLeaseCoordinator(
  next: DesktopLeaseCoordinator | null,
): void {
  coordinator?.dispose();
  coordinator = next;
}

export function desktopLeaseCoordinator(): DesktopLeaseCoordinator | null {
  return coordinator;
}
