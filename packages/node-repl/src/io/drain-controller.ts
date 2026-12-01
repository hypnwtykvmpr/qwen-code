/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

import { createHash, randomBytes } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import type {
  DrainAdmissionCoordinator,
  DrainBeginCandidate,
  DrainBeginClaim,
  DrainBeginInput,
  DrainBounds,
  DrainClockSample,
  DrainControlRecord,
  DrainControlStore,
  DrainController,
  DrainDecision,
  DrainFailure,
  DrainIdentity,
  DrainRecordBudget,
  DrainResult,
  DrainStoreCommit,
  DrainStoreWrite,
  DrainSubjectSource,
  DrainTarget,
  DrainTargetObservation,
  DrainTargetProgress,
} from './drain-contract.js';
import { drainRecordBudget } from './drain-store.js';
import type { BrokerInstance, DrainStatus, RequestId } from './types.js';
import {
  isExactU64,
  isIso8601,
  parseRequestIdTimestamp,
} from './validation.js';

export interface DrainControllerOptions {
  readonly store: DrainControlStore;
  readonly admission: DrainAdmissionCoordinator;
  readonly sources: readonly DrainSubjectSource[];
  readonly brokerInstance: BrokerInstance;
  readonly bounds: DrainBounds;
  readonly clock: () => DrainClockSample;
  /** One-shot host scheduling. Return a function that disarms this callback. */
  readonly schedule: (delayMs: number, callback: () => void) => () => void;
}

type WriteKind = 'reserve' | 'freeze' | 'decision' | 'progress' | 'resume';
interface PendingWrite {
  readonly kind: WriteKind;
  readonly proposed: DrainControlRecord;
}
interface Entry {
  record: DrainControlRecord;
  durable: boolean;
  claim: DrainBeginClaim | null;
  reservation: DrainStoreWrite | null;
  pending: PendingWrite | null;
  writing: WriteKind | null;
  frozen: readonly DrainTarget[] | null;
  publish: DrainStoreCommit | null;
  release: DrainStoreCommit | null;
  timer: (() => void) | null;
  deciding: boolean;
  readonly issued: Set<string>;
}

const clone = <T>(value: T): T => structuredClone(value);
const validDrainId = (value: unknown): value is string =>
  typeof value === 'string' &&
  value.length > 0 &&
  Buffer.byteLength(value) <= 256;
const identityKey = (identity: DrainIdentity): string =>
  JSON.stringify([
    identity.installationId,
    identity.brokerInstance,
    identity.epoch,
    identity.drainId,
    identity.requestId,
  ]);
const targetKey = (target: DrainTarget): string =>
  JSON.stringify([
    target.producer,
    target.kind,
    target.operationId,
    target.requestId,
    target.owner.hostId,
    target.owner.brokerInstance,
    target.owner.sessionId,
    target.owner.generation,
    target.workerIncarnation,
  ]);
const resolved = (observation: DrainTargetObservation): boolean =>
  observation.kind === 'observed' &&
  observation.lifecycleResolved &&
  observation.cleanup.complete &&
  observation.cleanup.certainty === 'proved';
const complete = (record: DrainControlRecord): boolean =>
  record.targets !== null &&
  record.targets.every((progress) => resolved(progress.observation));

function failure(
  code: DrainFailure['code'],
  message: string,
  retained: DrainStatus | null = null,
  certainty: DrainFailure['certainty'] = 'proved',
): DrainFailure {
  return {
    code,
    phase: 'drain',
    message,
    retryable: certainty === 'uncertain',
    certainty,
    retained,
    ...(retained === null
      ? {}
      : { drainId: retained.drainId, alternatives: [retained.drainId] }),
  };
}
function validSample(sample: DrainClockSample): boolean {
  return (
    Number.isFinite(sample.continuousMs) &&
    sample.continuousMs >= 0 &&
    sample.continuousMs <= Number.MAX_SAFE_INTEGER &&
    isIso8601(sample.at) &&
    isExactU64(sample.retryTimestamp)
  );
}
function initialRecord(
  candidate: DrainBeginCandidate,
  budget: DrainRecordBudget,
): DrainControlRecord {
  return {
    schemaVersion: 1,
    candidate,
    version: 1,
    budget,
    state: 'stopping',
    admission: 'open',
    decision: null,
    targets: null,
    resumed: false,
    lookupOnly: false,
    lifecycleResolvedAt: null,
  };
}

/** Recovery finishes before the controller can publish or accept a live epoch. */
export async function createDrainController(
  options: DrainControllerOptions,
): Promise<DrainResult<DrainController>> {
  options = {
    ...options,
    bounds: clone(options.bounds),
    sources: [...options.sources],
  };
  const sample = options.clock();
  if (!validSample(sample))
    return {
      ok: false,
      error: failure('INTERNAL', 'Drain clock unavailable.'),
    };
  const recovered = await options.store.recover({
    brokerInstance: options.brokerInstance,
    retryTimestampFloor: sample.retryTimestamp,
  });
  if (!recovered.ok) return recovered;
  const seeded = await options.admission.seedRecovery(recovered.value);
  if (!seeded.ok) return seeded;
  return {
    ok: true,
    value: new LiveDrainController(options, recovered.value.records),
  };
}

class LiveDrainController implements DrainController {
  private readonly entries = new Map<string, Entry>();
  private readonly sources = new Map<
    DrainTarget['producer'],
    DrainSubjectSource
  >();
  private tail: Promise<unknown> = Promise.resolve();
  private transitions = 0;
  private current: string | null = null;
  private closed = false;
  private effects: (() => void) | null = null;

  constructor(
    private readonly options: DrainControllerOptions,
    recovered: readonly DrainControlRecord[],
  ) {
    for (const source of options.sources) {
      if (this.sources.has(source.producer))
        throw new Error('Duplicate drain subject producer.');
      this.sources.set(source.producer, source);
    }
    for (const record of recovered) this.add(record, true);
  }

  private add(record: DrainControlRecord, durable: boolean): Entry {
    const entry: Entry = {
      record: clone(record),
      durable,
      claim: null,
      reservation: null,
      pending: null,
      writing: null,
      frozen: null,
      publish: null,
      release: null,
      timer: null,
      deciding: false,
      issued: new Set(),
    };
    this.entries.set(record.candidate.identity.drainId, entry);
    return entry;
  }

  private enqueue<T>(
    task: () => Promise<DrainResult<T>>,
  ): Promise<DrainResult<T>> {
    this.transitions++;
    const result = this.tail
      .then(task)
      .catch(
        (): DrainResult<T> => ({
          ok: false,
          error: failure(
            'INTERNAL',
            'Drain transition did not settle.',
            null,
            'uncertain',
          ),
        }),
      )
      .finally(() => {
        this.transitions--;
      });
    this.tail = result.then(() => undefined);
    return result;
  }

  private known(drainId: string): DrainResult<Entry> {
    if (!validDrainId(drainId))
      return {
        ok: false,
        error: failure('ARGUMENT_INVALID', 'Invalid drain identity.'),
      };
    const entry = this.entries.get(drainId);
    return entry === undefined || !this.retained(entry)
      ? {
          ok: false,
          error: failure('DRAIN_UNKNOWN', 'Unknown drain identity.'),
        }
      : { ok: true, value: entry };
  }

  /** Logical visibility only: reads never expire disk records or free credit. */
  private retained(entry: Entry): boolean {
    const record = entry.record;
    if (
      !entry.durable ||
      entry.claim !== null ||
      entry.pending !== null ||
      entry.writing !== null ||
      entry.publish !== null ||
      entry.release !== null ||
      record.lifecycleResolvedAt === null ||
      record.admission !== 'open' ||
      (!record.lookupOnly && record.decision === null)
    )
      return true;
    const now = this.options.clock().retryTimestamp;
    return (
      !isExactU64(now) ||
      now -
        Math.max(
          record.candidate.requestIdTimestamp,
          record.lifecycleResolvedAt,
        ) <
        this.options.bounds.requestRetentionMs
    );
  }

  private stale(entry: Entry): boolean {
    if (
      entry.record.lookupOnly ||
      entry.record.candidate.identity.brokerInstance !==
        this.options.brokerInstance
    )
      return true;
    return this.current !== entry.record.candidate.identity.drainId;
  }

  private retainedError(entry: Entry, error: DrainFailure): DrainResult<never> {
    return {
      ok: false,
      error: {
        ...clone(error),
        drainId: entry.record.candidate.identity.drainId,
        retained: this.project(entry),
      },
    };
  }

  private project(entry: Entry, index = 0): DrainStatus {
    const record = entry.record;
    const targets =
      record.targets ??
      entry.frozen?.map((target) => ({
        target,
        cancellationRequested: false,
        observation: {
          kind: 'unavailable',
          target,
          reason: 'proof-unavailable',
        } as const,
      })) ??
      null;
    const pending =
      targets
        ?.filter((item) => !resolved(item.observation))
        .map((item) => item.target.operationId) ?? [];
    const scopes = new Set(
      targets?.flatMap((item) =>
        item.observation.kind === 'observed' &&
        item.observation.cleanup.scope !== null
          ? [item.observation.cleanup.scope]
          : [],
      ) ?? [],
    );
    const end = Math.min(
      pending.length,
      index + this.options.bounds.paginationMax,
    );
    const nextCursor =
      end < pending.length
        ? Buffer.from(
            JSON.stringify([
              record.candidate.identity.drainId,
              record.version,
              end,
            ]),
          ).toString('base64url')
        : null;
    const snapshot = this.options.admission.snapshot();
    const ownsLatch =
      snapshot.stopped &&
      identityKey(snapshot.identity) === identityKey(record.candidate.identity);
    const resuming =
      entry.pending?.kind === 'resume' || entry.writing === 'resume';
    return {
      drainId: record.candidate.identity.drainId,
      requestId: record.candidate.identity.requestId,
      brokerInstance: record.candidate.identity.brokerInstance,
      state: resuming ? 'resuming' : record.state,
      beganAt: record.candidate.anchor.at,
      deadlineAt: record.candidate.deadlineAt,
      onDeadline: record.candidate.input.onDeadline,
      admission: resuming
        ? 'resuming'
        : ownsLatch
          ? 'stopped'
          : record.admission,
      committed: record.decision?.kind ?? 'none',
      cleanup: {
        complete: targets !== null && pending.length === 0,
        pending,
        scope: scopes.size === 1 ? [...scopes][0]! : null,
        certainty:
          targets !== null &&
          targets.every(
            (item) =>
              item.observation.kind === 'observed' &&
              item.observation.cleanup.certainty === 'proved',
          )
            ? 'proved'
            : 'uncertain',
      },
      remaining: {
        operations: pending.slice(index, end),
        nextCursor,
        total: pending.length,
      },
      resultAt: record.decision?.at ?? null,
    };
  }

  private observe(target: DrainTarget): DrainTargetObservation {
    try {
      const observation = this.sources
        .get(target.producer)
        ?.observeCaptured(clone(target));
      if (
        observation !== undefined &&
        targetKey(observation.target) === targetKey(target)
      )
        return clone(observation);
    } catch {
      /* Missing proof cannot be turned into cleanup completion. */
    }
    return {
      kind: 'unavailable',
      target: clone(target),
      reason: 'proof-unavailable',
    };
  }

  private accepted(
    entry: Entry,
    kind: WriteKind,
    commit: DrainStoreCommit,
  ): void {
    entry.record = clone(commit.record);
    entry.durable = true;
    entry.pending = null;
    if (commit.record.decision !== null) {
      entry.timer?.();
      entry.timer = null;
    }
    if (kind === 'reserve')
      entry.reservation = { kind: 'committed', commit: clone(commit) };
    else entry.publish = clone(commit);
    if (
      (kind === 'decision' && commit.record.decision?.kind === 'abort') ||
      kind === 'resume' ||
      entry.release !== null
    )
      entry.release = clone(commit);
  }

  private async write(
    entry: Entry,
    kind: Exclude<WriteKind, 'reserve'>,
    next: DrainControlRecord,
  ): Promise<DrainResult<void>> {
    let outcome: DrainStoreWrite;
    entry.writing = kind;
    try {
      outcome = await this.options.store.put(
        {
          identity: entry.record.candidate.identity,
          version: entry.record.version,
        },
        next,
        this.options.clock().retryTimestamp,
      );
    } catch {
      outcome = {
        kind: 'uncertain',
        record: null,
        error: failure(
          'INTERNAL',
          'Drain persistence is uncertain.',
          null,
          'uncertain',
        ),
      };
    }
    entry.writing = null;
    if (outcome.kind === 'committed') {
      this.accepted(entry, kind, outcome.commit);
      return { ok: true, value: undefined };
    }
    if (outcome.kind === 'uncertain')
      entry.pending = { kind, proposed: clone(next) };
    return this.retainedError(entry, outcome.error);
  }

  /** Reconciliation is scoped to this retained write; it never chooses a policy. */
  private async settle(
    entry: Entry,
    capture = true,
  ): Promise<DrainResult<void>> {
    if (entry.pending !== null) {
      const kind = entry.pending.kind;
      const reconciled = await this.options.store.reconcile(
        entry.record.candidate.identity,
      );
      if (reconciled.kind !== 'committed')
        return this.retainedError(entry, reconciled.error);
      if (!isDeepStrictEqual(reconciled.commit.record, entry.pending.proposed))
        return this.retainedError(
          entry,
          failure(
            'INTERNAL',
            'Drain write reconciliation did not prove the pending transition.',
            null,
            'uncertain',
          ),
        );
      this.accepted(entry, kind, reconciled.commit);
    }
    if (entry.claim !== null) {
      if (entry.reservation === null || entry.reservation.kind === 'uncertain')
        return this.retainedError(
          entry,
          failure(
            'INTERNAL',
            'Drain reservation is pending.',
            null,
            'uncertain',
          ),
        );
      const settled = await this.options.admission.settleBeginClaim(
        entry.claim,
        entry.reservation,
      );
      if (!settled.ok) return this.retainedError(entry, settled.error);
      entry.claim = null;
      if (entry.reservation.kind === 'rejected') {
        this.entries.delete(entry.record.candidate.identity.drainId);
        if (this.current === entry.record.candidate.identity.drainId)
          this.current = null;
        return { ok: false, error: clone(entry.reservation.error) };
      }
    }
    if (entry.record.lookupOnly) return { ok: true, value: undefined };
    if (!entry.durable)
      return this.retainedError(
        entry,
        failure('INTERNAL', 'Drain reservation is pending.', null, 'uncertain'),
      );
    if (
      capture &&
      entry.record.targets === null &&
      entry.record.decision === null
    ) {
      if (entry.frozen === null) {
        const frozen = await this.options.admission.stopAndFreeze(
          {
            record: clone(entry.record),
            retryTimestamp: this.options.clock().retryTimestamp,
          },
          this.options.sources,
        );
        if (!frozen.ok) return this.retainedError(entry, frozen.error);
        entry.frozen = clone(frozen.value.targets);
      }
      const targets = [...entry.frozen].sort((a, b) =>
        a.operationId.localeCompare(b.operationId),
      );
      const written = await this.write(entry, 'freeze', {
        ...entry.record,
        version: entry.record.version + 1,
        state: 'stopped',
        admission: 'stopped',
        targets: targets.map((target) => ({
          target,
          cancellationRequested: false,
          observation: this.observe(target),
        })),
      });
      if (!written.ok) return written;
    }
    if (entry.publish !== null) {
      const published = await this.options.admission.publish(entry.publish);
      if (!published.ok) return this.retainedError(entry, published.error);
      entry.publish = null;
    }
    if (entry.release !== null) {
      const released = await this.options.admission.releaseLatch(entry.release);
      if (!released.ok) return this.retainedError(entry, released.error);
      entry.release = null;
    }
    this.arm(entry);
    this.scheduleEffects();
    return { ok: true, value: undefined };
  }

  private arm(entry: Entry): void {
    if (entry.deciding) return;
    entry.timer?.();
    entry.timer = null;
    if (
      this.closed ||
      this.stale(entry) ||
      entry.pending !== null ||
      entry.record.targets === null ||
      entry.record.decision !== null
    )
      return;
    const identity = identityKey(entry.record.candidate.identity);
    const version = entry.record.version;
    const now = this.options.clock();
    if (!validSample(now)) return;
    entry.timer = this.options.schedule(
      Math.min(
        2_147_483_647,
        Math.max(
          0,
          entry.record.candidate.deadlineContinuousMs - now.continuousMs,
        ),
      ),
      () => {
        entry.timer = null;
        void this.enqueue<void>(async () => {
          if (
            this.closed ||
            identity !== identityKey(entry.record.candidate.identity) ||
            version !== entry.record.version ||
            this.stale(entry) ||
            entry.record.decision !== null
          )
            return { ok: true, value: undefined };
          const sample = this.options.clock();
          if (!validSample(sample))
            return {
              ok: false,
              error: failure('INTERNAL', 'Drain clock unavailable.'),
            };
          if (
            sample.continuousMs < entry.record.candidate.deadlineContinuousMs
          ) {
            this.arm(entry);
            return { ok: true, value: undefined };
          }
          const result = await this.decide(
            entry,
            entry.record.candidate.input.onDeadline,
          );
          return result.ok ? { ok: true, value: undefined } : result;
        });
      },
    );
  }

  private scheduleEffects(): void {
    if (
      this.closed ||
      this.effects !== null ||
      ![...this.entries.values()].some(
        (entry) =>
          !this.stale(entry) &&
          entry.pending === null &&
          entry.publish === null &&
          entry.record.decision?.kind === 'cancel' &&
          entry.record.targets?.some(
            (item) =>
              item.cancellationRequested &&
              !resolved(item.observation) &&
              !entry.issued.has(targetKey(item.target)),
          ),
      )
    )
      return;
    this.effects = this.options.schedule(0, () => {
      this.effects = null;
      if (this.closed) return;
      for (const entry of this.entries.values()) {
        const decision = entry.record.decision;
        if (
          this.stale(entry) ||
          entry.pending !== null ||
          entry.publish !== null ||
          decision?.kind !== 'cancel'
        )
          continue;
        for (const progress of entry.record.targets ?? []) {
          const key = targetKey(progress.target);
          if (
            !progress.cancellationRequested ||
            resolved(progress.observation) ||
            entry.issued.has(key)
          )
            continue;
          entry.issued.add(key);
          const source = this.sources.get(progress.target.producer);
          // This call and its promise are outside the transition queue. Its
          // settlement is not owning-lifecycle cleanup proof.
          void Promise.resolve()
            .then(() => {
              if (this.closed) return undefined;
              return source?.cancelCaptured(clone(progress.target), {
                identity: clone(entry.record.candidate.identity),
                decisionVersion: decision.version,
              });
            })
            .catch(() => undefined)
            .then(() => {
              if (!this.closed)
                void this.enqueue<void>(async () => {
                  const settled = await this.settle(entry);
                  return settled.ok ? this.refresh(entry) : settled;
                });
            });
        }
      }
    });
  }

  private async refresh(entry: Entry): Promise<DrainResult<void>> {
    if (entry.record.lookupOnly || entry.record.targets === null)
      return { ok: true, value: undefined };
    const targets: DrainTargetProgress[] = entry.record.targets.map(
      (progress) => ({
        ...progress,
        observation: resolved(progress.observation)
          ? progress.observation
          : this.observe(progress.target),
      }),
    );
    if (isDeepStrictEqual(targets, entry.record.targets))
      return { ok: true, value: undefined };
    const allResolved = targets.every((progress) =>
      resolved(progress.observation),
    );
    const next: DrainControlRecord = {
      ...entry.record,
      version: entry.record.version + 1,
      targets,
      ...(entry.record.decision?.kind === 'cancel' && allResolved
        ? {
            state: 'finished',
            lifecycleResolvedAt:
              entry.record.lifecycleResolvedAt ??
              this.options.clock().retryTimestamp,
          }
        : {}),
    };
    const written = await this.write(entry, 'progress', next);
    return written.ok ? this.settle(entry) : written;
  }

  begin(input: DrainBeginInput): Promise<DrainResult<DrainStatus>> {
    if (
      typeof input !== 'object' ||
      input === null ||
      Object.keys(input).sort().join(',') !==
        'deadlineMs,onDeadline,requestId' ||
      parseRequestIdTimestamp(input.requestId) === null ||
      !Number.isSafeInteger(input.deadlineMs) ||
      input.deadlineMs < 0 ||
      (input.onDeadline !== 'abort' && input.onDeadline !== 'cancel')
    )
      return Promise.resolve({
        ok: false,
        error: failure('ARGUMENT_INVALID', 'Invalid drain begin arguments.'),
      });
    const captured = clone(input);
    return this.enqueue<DrainStatus>(async () => {
      const canonicalHash = createHash('sha256')
        .update(JSON.stringify([captured.deadlineMs, captured.onDeadline]))
        .digest('hex');
      const previous = [...this.entries.values()].find(
        (entry) =>
          entry.record.candidate.identity.requestId === captured.requestId,
      );
      if (previous !== undefined && this.retained(previous)) {
        if (previous.record.candidate.canonicalHash !== canonicalHash)
          return this.retainedError(
            previous,
            failure('REQUEST_CONFLICT', 'Drain request parameters changed.'),
          );
        if (!previous.record.lookupOnly && !this.closed) {
          const settled = await this.settle(previous);
          if (!settled.ok) return settled;
        }
        return { ok: true, value: this.project(previous) };
      }
      if (this.closed)
        return {
          ok: false,
          error: failure('CAPACITY_EXCEEDED', 'Drain controller is closed.'),
        };
      let budget: DrainRecordBudget;
      try {
        budget = drainRecordBudget(this.options.bounds);
        // Full pending IDs plus one page, with worst-case escaped 256-byte IDs.
        const resultBytes =
          4096 +
          1540 *
            (this.options.bounds.maxTargets +
              Math.min(
                this.options.bounds.maxTargets,
                this.options.bounds.paginationMax,
              ));
        if (
          resultBytes > budget.resultMaxBytes ||
          resultBytes + 2048 > this.options.bounds.errorMaxBytes
        )
          throw new RangeError('Unfunded drain result.');
      } catch {
        return {
          ok: false,
          error: failure(
            'CONTROL_CAPACITY',
            'Drain control/result reservation cannot be funded.',
          ),
        };
      }
      const anchor = clone(this.options.clock());
      const deadlineUtc = Date.parse(anchor.at) + captured.deadlineMs;
      if (
        !validSample(anchor) ||
        !Number.isFinite(anchor.continuousMs + captured.deadlineMs) ||
        !Number.isFinite(new Date(deadlineUtc).getTime())
      )
        return {
          ok: false,
          error: failure(
            'ARGUMENT_INVALID',
            'Drain deadline cannot be represented.',
          ),
        };
      const candidate: DrainBeginCandidate = {
        identity: {
          installationId: this.options.store.installationId,
          brokerInstance: this.options.brokerInstance,
          epoch: randomBytes(16).toString('hex'),
          drainId: `drain.${randomBytes(16).toString('hex')}`,
          requestId: captured.requestId,
        },
        canonicalHash,
        input: captured,
        anchor,
        requestIdTimestamp: parseRequestIdTimestamp(captured.requestId)!,
        deadlineAt: new Date(deadlineUtc).toISOString(),
        deadlineContinuousMs: anchor.continuousMs + captured.deadlineMs,
      };
      const expired = await this.options.store.expire(anchor.retryTimestamp);
      if (!expired.ok) return expired;
      for (const [id, retained] of this.entries) {
        if (
          retained.durable &&
          retained.pending === null &&
          (id !== this.current ||
            (retained.record.decision !== null && retained.release === null)) &&
          this.options.store.read(id) === null
        ) {
          this.entries.delete(id);
          if (this.current === id) this.current = null;
        }
      }
      const claimed = await this.options.admission.claimBegin(candidate);
      if (claimed.kind === 'rejected')
        return { ok: false, error: claimed.error };
      if (claimed.kind === 'retained') {
        const retained = this.add(claimed.record, true);
        return { ok: true, value: this.project(retained) };
      }
      if (claimed.kind === 'pending')
        return {
          ok: false,
          error: {
            ...failure(
              'CONTROL_CAPACITY',
              'Drain reservation is pending.',
              null,
              'uncertain',
            ),
            drainId: claimed.identity.drainId,
          },
        };
      const entry = this.add(initialRecord(candidate, budget), false);
      entry.claim = claimed.claim;
      this.current = candidate.identity.drainId;
      let reserved: DrainStoreWrite;
      try {
        reserved = await this.options.store.reserve(candidate, budget);
      } catch {
        reserved = {
          kind: 'uncertain',
          record: null,
          error: failure(
            'INTERNAL',
            'Drain reservation is uncertain.',
            null,
            'uncertain',
          ),
        };
      }
      entry.reservation = clone(reserved);
      if (reserved.kind === 'rejected') {
        const released = await this.options.admission.settleBeginClaim(
          claimed.claim,
          reserved,
        );
        if (!released.ok) return this.retainedError(entry, released.error);
        this.entries.delete(candidate.identity.drainId);
        this.current = null;
        return { ok: false, error: reserved.error };
      }
      if (reserved.kind === 'uncertain') {
        entry.pending = { kind: 'reserve', proposed: entry.record };
        await this.options.admission.settleBeginClaim(claimed.claim, reserved);
        return this.retainedError(entry, reserved.error);
      }
      this.accepted(entry, 'reserve', reserved.commit);
      const settled = await this.settle(entry);
      return settled.ok ? { ok: true, value: this.project(entry) } : settled;
    });
  }

  status(input: {
    readonly drainId: string;
    readonly cursor?: string;
  }): Promise<DrainResult<DrainStatus>> {
    const captured = { ...input };
    if (this.closed || this.transitions > 0)
      return Promise.resolve(this.statusView(captured));
    const before = this.known(captured.drainId);
    if (!before.ok) return Promise.resolve(before);
    if (before.value.record.lookupOnly)
      return Promise.resolve(this.statusView(captured));
    // At most one idle observation starts a refresh. Later observers use the
    // retained view while it owns the transition queue, including after timeout.
    const refresh = this.enqueue<void>(async () => {
      const found = this.known(captured.drainId);
      if (!found.ok) return found;
      const entry = found.value;
      if (!this.closed && !entry.record.lookupOnly) {
        const settled = await this.settle(entry);
        if (!settled.ok) return settled;
        return this.refresh(entry);
      }
      return { ok: true, value: undefined };
    });
    let disarm: (() => void) | null = null;
    const budget = new Promise<null>((resolve) => {
      disarm = this.options.schedule(250, () => resolve(null));
    });
    return Promise.race([refresh, budget])
      .then((settled) =>
        settled !== null && !settled.ok ? settled : this.statusView(captured),
      )
      .finally(() => {
        disarm?.();
      });
  }

  private statusView(input: {
    readonly drainId: string;
    readonly cursor?: string;
  }): DrainResult<DrainStatus> {
    const found = this.known(input.drainId);
    if (!found.ok) return found;
    const entry = found.value;
    let index = 0;
    if (input.cursor !== undefined) {
      try {
        if (input.cursor.length > 1024) throw new Error();
        const value: unknown = JSON.parse(
          Buffer.from(input.cursor, 'base64url').toString('utf8'),
        );
        if (
          !Array.isArray(value) ||
          value.length !== 3 ||
          value[0] !== input.drainId ||
          value[1] !== entry.record.version ||
          !Number.isSafeInteger(value[2]) ||
          value[2] < 0 ||
          value[2] >= this.project(entry).remaining.total
        )
          throw new Error();
        index = value[2] as number;
      } catch {
        return this.retainedError(
          entry,
          failure('ARGUMENT_INVALID', 'Drain cursor is stale or invalid.'),
        );
      }
    }
    return { ok: true, value: this.project(entry, index) };
  }

  private async decide(
    entry: Entry,
    kind: DrainDecision['kind'],
  ): Promise<DrainResult<DrainStatus>> {
    entry.deciding = true;
    try {
      return await this.decideInternal(entry, kind);
    } finally {
      entry.deciding = false;
    }
  }

  private async decideInternal(
    entry: Entry,
    kind: DrainDecision['kind'],
  ): Promise<DrainResult<DrainStatus>> {
    if (entry.record.lookupOnly)
      return this.retainedError(
        entry,
        failure('DRAIN_EPOCH_STALE', 'Drain is lookup-only.'),
      );
    const settled = await this.settle(entry, kind !== 'abort');
    if (!settled.ok) return settled;
    if (entry.record.decision !== null)
      return { ok: true, value: this.project(entry) };
    if (this.stale(entry))
      return this.retainedError(
        entry,
        failure('DRAIN_EPOCH_STALE', 'Drain epoch is stale.'),
      );
    const refreshed = await this.refresh(entry);
    if (!refreshed.ok) return refreshed;
    const sample = this.options.clock();
    const version = entry.record.version + 1;
    const targets =
      entry.record.targets?.map((progress) => ({
        ...progress,
        cancellationRequested:
          kind === 'cancel' && !resolved(progress.observation),
      })) ?? null;
    const next: DrainControlRecord = {
      ...entry.record,
      version,
      targets,
      decision: { kind, version, at: sample.at },
      state:
        kind === 'abort'
          ? 'aborted'
          : kind === 'cancel' && !complete(entry.record)
            ? 'cancelling'
            : 'finished',
      admission: kind === 'abort' ? 'open' : 'stopped',
      lifecycleResolvedAt:
        kind !== 'cancel' || complete(entry.record)
          ? sample.retryTimestamp
          : null,
    };
    const written = await this.write(entry, 'decision', next);
    if (!written.ok) return written;
    const published = await this.settle(entry);
    return published.ok ? { ok: true, value: this.project(entry) } : published;
  }

  private mutation(
    drainId: string,
    kind: DrainDecision['kind'],
  ): Promise<DrainResult<DrainStatus>> {
    return this.enqueue<DrainStatus>(async () => {
      const found = this.known(drainId);
      if (!found.ok) return found;
      if (this.closed)
        return this.retainedError(
          found.value,
          failure('CAPACITY_EXCEEDED', 'Drain controller is closed.'),
        );
      return this.decide(found.value, kind);
    });
  }
  abort(input: {
    readonly drainId: string;
  }): Promise<DrainResult<DrainStatus>> {
    return this.mutation(input.drainId, 'abort');
  }
  finish(input: {
    readonly drainId: string;
    readonly cancelRemaining: boolean;
  }): Promise<DrainResult<DrainStatus>> {
    if (typeof input.cancelRemaining !== 'boolean')
      return Promise.resolve({
        ok: false,
        error: failure('ARGUMENT_INVALID', 'cancelRemaining must be boolean.'),
      });
    return this.mutation(
      input.drainId,
      input.cancelRemaining ? 'cancel' : 'finish',
    );
  }

  resume(input: {
    readonly drainId: string;
  }): Promise<DrainResult<DrainStatus>> {
    const drainId = input.drainId;
    if (!validDrainId(drainId))
      return Promise.resolve({
        ok: false,
        error: failure('ARGUMENT_INVALID', 'Invalid drain identity.'),
      });
    return this.enqueue<DrainStatus>(async () => {
      const found = this.known(drainId);
      if (!found.ok) return found;
      const entry = found.value;
      if (this.closed)
        return this.retainedError(
          entry,
          failure('CAPACITY_EXCEEDED', 'Drain controller is closed.'),
        );
      if (this.stale(entry))
        return this.retainedError(
          entry,
          failure('DRAIN_EPOCH_STALE', 'Drain epoch is stale.'),
        );
      const settled = await this.settle(entry);
      if (!settled.ok) return settled;
      if (entry.record.decision === null)
        return this.retainedError(
          entry,
          failure('DRAIN_NOT_DECIDED', 'Drain has no committed decision.'),
        );
      if (!entry.record.resumed) {
        const refreshed = await this.refresh(entry);
        if (!refreshed.ok) return refreshed;
        if (entry.record.decision.kind === 'cancel' && !complete(entry.record))
          return this.retainedError(
            entry,
            failure(
              'DRAIN_NOT_QUIESCENT',
              'Captured operation cleanup remains pending.',
            ),
          );
        const written = await this.write(entry, 'resume', {
          ...entry.record,
          version: entry.record.version + 1,
          resumed: true,
          admission: 'open',
          lifecycleResolvedAt:
            entry.record.lifecycleResolvedAt ??
            this.options.clock().retryTimestamp,
        });
        if (!written.ok) return written;
      }
      const released = await this.settle(entry);
      return released.ok ? { ok: true, value: this.project(entry) } : released;
    });
  }

  lookup(requestId: RequestId): Readonly<DrainStatus> | null {
    const entry = [...this.entries.values()].find(
      (item) => item.record.candidate.identity.requestId === requestId,
    );
    return entry === undefined || !this.retained(entry)
      ? null
      : this.project(entry);
  }
  diagnosticSnapshot() {
    const entry =
      this.current === null ? undefined : this.entries.get(this.current);
    const active =
      entry !== undefined &&
      (entry.record.decision === null ||
        this.options.admission.snapshot().stopped)
        ? this.project(entry)
        : null;
    return {
      implemented: true as const,
      active,
      retained: this.options.store.snapshot().retained,
      cap: this.options.bounds.maxRecords,
    };
  }
  close(): Promise<DrainResult<void>> {
    this.closed = true;
    this.effects?.();
    this.effects = null;
    for (const entry of this.entries.values()) {
      entry.timer?.();
      entry.timer = null;
    }
    return this.enqueue<void>(async () => {
      for (const entry of this.entries.values()) {
        if (entry.pending === null) continue;
        const reconciled = await this.options.store.reconcile(
          entry.record.candidate.identity,
        );
        if (reconciled.kind !== 'committed')
          return this.retainedError(entry, reconciled.error);
        if (
          !isDeepStrictEqual(reconciled.commit.record, entry.pending.proposed)
        )
          return this.retainedError(
            entry,
            failure(
              'INTERNAL',
              'Drain write reconciliation did not prove the pending transition.',
              null,
              'uncertain',
            ),
          );
        this.accepted(entry, entry.pending.kind, reconciled.commit);
      }
      return { ok: true, value: undefined };
    });
  }
}
