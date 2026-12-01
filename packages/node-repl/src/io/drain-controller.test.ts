/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

import { describe, expect, it, vi } from 'vitest';
import { createDrainController } from './drain-controller.js';
import type {
  DrainAdmissionCoordinator,
  DrainAdmissionSnapshot,
  DrainBeginCandidate,
  DrainBounds,
  DrainCancellationResult,
  DrainControlRecord,
  DrainControlStore,
  DrainController,
  DrainFailure,
  DrainIdentity,
  DrainRecordBudget,
  DrainStoreWrite,
  DrainSubjectSource,
  DrainTarget,
  DrainTargetObservation,
} from './drain-contract.js';

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((done) => {
    resolve = done;
  });
  return { promise, resolve };
}
const detached = <T>(value: T): T => structuredClone(value);
const requestId = (n = 1) => `r1.100000.${n.toString(16).padStart(32, '0')}`;
const beginInput = (n = 1, onDeadline: 'abort' | 'cancel' = 'abort') => ({
  requestId: requestId(n),
  deadlineMs: 1000,
  onDeadline,
});
const target = (n: number, generation = 1): DrainTarget => ({
  producer: 'managed',
  kind: 'spawn',
  operationId: `op.${n.toString(16).padStart(32, '0')}`,
  requestId: requestId(n + 20),
  owner: {
    hostId: 'host',
    brokerInstance: 'broker',
    sessionId: 'session',
    generation,
  },
  workerIncarnation: null,
});
const observation = (
  selected: DrainTarget,
  done = false,
): DrainTargetObservation => ({
  kind: 'observed',
  target: detached(selected),
  state: done ? 'draining' : 'running',
  terminal: done ? 'succeeded' : null,
  lifecycleResolved: done,
  cleanup: { complete: done, certainty: 'proved', scope: 'job' },
});
const problem = (
  certainty: 'proved' | 'uncertain' = 'proved',
): DrainFailure => ({
  code: 'CONTROL_CAPACITY',
  phase: 'drain',
  message: 'Injected bounded storage refusal.',
  retryable: certainty === 'uncertain',
  certainty,
  retained: null,
});
const bounds: DrainBounds = {
  maxRecords: 16,
  maxTargets: 4,
  maxRecordBytes: 262144,
  maxStoreBytes: 16777216,
  resultMaxBytes: 65536,
  errorMaxBytes: 65536,
  paginationMax: 1,
  requestRetentionMs: 86400000,
};

class TestStore implements DrainControlStore {
  readonly installationId = 'installation';
  readonly records = new Map<string, DrainControlRecord>();
  readonly events: string[] = [];
  pending: DrainControlRecord | null = null;
  reserveGate: Promise<void> | null = null;
  putGate: Promise<void> | null = null;
  refuseReserve = false;
  uncertainReserve = false;
  uncertainNextPut = false;
  refuseNextPut = false;
  heldReconcile = false;
  private commit(record: DrainControlRecord): DrainStoreWrite {
    this.records.set(record.candidate.identity.drainId, detached(record));
    return {
      kind: 'committed',
      commit: { record: detached(record), retryTimestamp: 100000 },
    };
  }
  async recover() {
    this.events.push('recover');
    return {
      ok: true as const,
      value: {
        records: [...this.records.values()].map(detached),
        retryTimestamp: 100000,
      },
    };
  }
  async reserve(
    candidate: DrainBeginCandidate,
    budget: DrainRecordBudget,
  ): Promise<DrainStoreWrite> {
    this.events.push('reserve');
    await this.reserveGate;
    if (this.refuseReserve) return { kind: 'rejected', error: problem() };
    const record: DrainControlRecord = {
      schemaVersion: 1,
      candidate: detached(candidate),
      version: 1,
      budget: detached(budget),
      state: 'stopping',
      admission: 'open',
      decision: null,
      targets: null,
      resumed: false,
      lookupOnly: false,
      lifecycleResolvedAt: null,
    };
    if (this.uncertainReserve) {
      this.uncertainReserve = false;
      this.pending = record;
      return { kind: 'uncertain', record: null, error: problem('uncertain') };
    }
    return this.commit(record);
  }
  async put(
    expected: { identity: DrainIdentity; version: number },
    next: DrainControlRecord,
  ): Promise<DrainStoreWrite> {
    this.events.push(`put:${next.decision?.kind ?? next.state}`);
    await this.putGate;
    const before = this.records.get(expected.identity.drainId)!;
    expect(before.version).toBe(expected.version);
    expect(next.version).toBe(before.version + 1);
    if (before.decision !== null)
      expect(next.decision).toEqual(before.decision);
    if (this.refuseNextPut) {
      this.refuseNextPut = false;
      return { kind: 'rejected', error: problem() };
    }
    if (this.uncertainNextPut) {
      this.uncertainNextPut = false;
      this.pending = detached(next);
      return {
        kind: 'uncertain',
        record: detached(before),
        error: problem('uncertain'),
      };
    }
    return this.commit(next);
  }
  lookup(id: string) {
    return detached(
      [...this.records.values()].find(
        (r) => r.candidate.identity.requestId === id,
      ) ?? null,
    );
  }
  read(id: string) {
    return detached(this.records.get(id) ?? null);
  }
  async reconcile(identity: DrainIdentity): Promise<DrainStoreWrite> {
    this.events.push('reconcile');
    if (this.heldReconcile)
      return { kind: 'uncertain', record: null, error: problem('uncertain') };
    const next = this.pending ?? this.records.get(identity.drainId)!;
    this.pending = null;
    return this.commit(next);
  }
  async expire(now: number) {
    this.events.push('expire');
    let removed = 0;
    for (const [id, record] of this.records) {
      if (
        record.lifecycleResolvedAt !== null &&
        record.admission === 'open' &&
        now -
          Math.max(
            record.candidate.requestIdTimestamp,
            record.lifecycleResolvedAt,
          ) >=
          bounds.requestRetentionMs
      ) {
        this.records.delete(id);
        removed++;
      }
    }
    return { ok: true as const, value: removed };
  }
  snapshot() {
    return {
      retained: this.records.size,
      reservedBytes: 0,
      pendingWrites: this.pending === null ? 0 : 1,
    };
  }
  async close() {
    this.events.push('store-close');
    return { ok: true as const, value: undefined };
  }
}

async function fixture(
  initial: DrainTarget[] = [target(1)],
  records: DrainControlRecord[] = [],
) {
  const store = new TestStore();
  for (const record of records)
    store.records.set(record.candidate.identity.drainId, detached(record));
  let now = 0;
  let inventory = detached(initial);
  const observed = new Map(
    initial.map((item) => [item.operationId, observation(item)]),
  );
  let latch: DrainAdmissionSnapshot = { stopped: false, latestEpoch: null };
  let active: DrainIdentity | null = null;
  const calls: Array<{ target: DrainTarget; version: number }> = [];
  let cancellation: Promise<DrainCancellationResult> = Promise.resolve({
    kind: 'requested',
  });
  const source: DrainSubjectSource = {
    producer: 'managed',
    capture: vi.fn<DrainSubjectSource['capture']>(() => detached(inventory)),
    observeCaptured: vi.fn<DrainSubjectSource['observeCaptured']>((selected) =>
      detached(
        observed.get(selected.operationId) ?? {
          kind: 'unavailable',
          target: selected,
          reason: 'owner-missing',
        },
      ),
    ),
    cancelCaptured: vi.fn<DrainSubjectSource['cancelCaptured']>(
      (selected, authority) => {
        const durable = store.read(authority.identity.drainId)!;
        expect(durable.decision?.kind).toBe('cancel');
        expect(durable.decision?.version).toBe(authority.decisionVersion);
        expect(
          durable.targets!.find(
            (p) => p.target.operationId === selected.operationId,
          )!.cancellationRequested,
        ).toBe(true);
        calls.push({
          target: detached(selected),
          version: authority.decisionVersion,
        });
        return cancellation;
      },
    ),
  };
  const admission: DrainAdmissionCoordinator = {
    seedRecovery: vi.fn<DrainAdmissionCoordinator['seedRecovery']>(async () => {
      store.events.push('seed');
      return { ok: true, value: undefined };
    }),
    claimBegin: vi.fn<DrainAdmissionCoordinator['claimBegin']>(
      async (candidate) => {
        store.events.push('claim');
        if (
          100000 + now - candidate.requestIdTimestamp >=
          bounds.requestRetentionMs
        )
          return {
            kind: 'rejected',
            error: { ...problem(), code: 'REQUEST_EXPIRED' },
          };
        if (active !== null)
          return {
            kind: 'rejected',
            error: {
              ...problem(),
              code: 'DRAIN_ALREADY_ACTIVE',
              drainId: active.drainId,
              alternatives: [active.drainId],
            },
          };
        active = detached(candidate.identity);
        return {
          kind: 'claimed',
          claim: {
            identity: detached(candidate.identity),
            canonicalHash: candidate.canonicalHash,
            token: 'claim',
          },
        };
      },
    ),
    settleBeginClaim: vi.fn<DrainAdmissionCoordinator['settleBeginClaim']>(
      async (_claim, write) => {
        store.events.push(`claim:${write.kind}`);
        if (write.kind === 'rejected') active = null;
        if (write.kind === 'committed' && !latch.stopped)
          latch = {
            stopped: false,
            latestEpoch: detached(write.commit.record.candidate.identity),
          };
        return { ok: true, value: undefined };
      },
    ),
    stopAndFreeze: vi.fn<DrainAdmissionCoordinator['stopAndFreeze']>(
      async (reserved, sources) => {
        expect(
          store.read(reserved.record.candidate.identity.drainId),
        ).not.toBeNull();
        store.events.push('stop');
        latch = {
          stopped: true,
          identity: detached(reserved.record.candidate.identity),
        };
        return {
          ok: true,
          value: {
            identity: detached(latch.identity),
            targets: sources.flatMap((s) => s.capture()),
          },
        };
      },
    ),
    publish: vi.fn<DrainAdmissionCoordinator['publish']>(async (commit) => {
      store.events.push(`publish:${commit.record.version}`);
      return { ok: true, value: undefined };
    }),
    releaseLatch: vi.fn<DrainAdmissionCoordinator['releaseLatch']>(
      async (commit) => {
        expect(
          latch.stopped ? latch.identity.epoch : latch.latestEpoch?.epoch,
        ).toBe(commit.record.candidate.identity.epoch);
        expect(
          commit.record.decision?.kind === 'abort' || commit.record.resumed,
        ).toBe(true);
        latch = {
          stopped: false,
          latestEpoch: detached(commit.record.candidate.identity),
        };
        active = null;
        store.events.push('release');
        return { ok: true, value: undefined };
      },
    ),
    snapshot: () => detached(latch),
  };
  const scheduled: Array<{
    at: number;
    callback: () => void;
    cancelled: boolean;
  }> = [];
  const schedule = (delay: number, callback: () => void) => {
    const task = { at: now + delay, callback, cancelled: false };
    scheduled.push(task);
    return () => {
      task.cancelled = true;
    };
  };
  const clock = () => ({
    continuousMs: now,
    at: new Date(1700000000000 + now).toISOString(),
    retryTimestamp: 100000 + now,
  });
  const options = {
    store,
    admission,
    sources: [source],
    brokerInstance: 'broker',
    bounds,
    clock,
    schedule,
  };
  const created = await createDrainController(options);
  expect(created.ok).toBe(true);
  const controller = (created as { ok: true; value: DrainController }).value;
  const tick = async (time = now) => {
    now = time;
    for (const job of [...scheduled])
      if (!job.cancelled && job.at <= now) {
        job.cancelled = true;
        job.callback();
      }
    await new Promise<void>((resolve) => setImmediate(resolve));
  };
  const begin = async (n = 1, mode: 'abort' | 'cancel' = 'abort') => {
    const result = await controller.begin(beginInput(n, mode));
    expect(result.ok).toBe(true);
    if (!result.ok) throw new Error('Fixture begin failed.');
    return result.value;
  };
  return {
    controller,
    store,
    admission,
    source,
    options,
    calls,
    observed,
    begin,
    tick,
    latch: () => latch,
    time: (time: number) => {
      now = time;
    },
    inventory: (value: DrainTarget[]) => {
      inventory = detached(value);
    },
    cancellation: (value: Promise<DrainCancellationResult>) => {
      cancellation = value;
    },
    scheduled,
  };
}

describe('durable broker drain controller', () => {
  it('funds before stop and keeps the original deadline through a held reservation', async () => {
    const f = await fixture();
    const gate = deferred<void>();
    f.store.reserveGate = gate.promise;
    const beginning = f.controller.begin(beginInput());
    for (let i = 0; i < 8; i++) await Promise.resolve();
    expect(f.store.events).toContain('reserve');
    expect(f.latch().stopped).toBe(false);
    f.time(700);
    gate.resolve();
    const result = await beginning;
    expect(result).toMatchObject({
      ok: true,
      value: {
        admission: 'stopped',
        deadlineAt: new Date(1700000001000).toISOString(),
      },
    });
    expect(f.store.events.indexOf('claim:committed')).toBeLessThan(
      f.store.events.indexOf('stop'),
    );
    await f.tick(999);
    expect(f.controller.lookup(requestId())!.committed).toBe('none');
    await f.tick(1000);
    const status = await f.controller.status({
      drainId: f.controller.lookup(requestId())!.drainId,
    });
    expect(status).toMatchObject({
      ok: true,
      value: { committed: 'abort', admission: 'open' },
    });
    expect(f.calls).toEqual([]);
  });

  it('does not stop or retain a definitely refused reservation', async () => {
    const f = await fixture();
    f.store.refuseReserve = true;
    expect(await f.controller.begin(beginInput())).toMatchObject({
      ok: false,
      error: { code: 'CONTROL_CAPACITY', certainty: 'proved' },
    });
    expect(f.latch().stopped).toBe(false);
    expect(f.admission.stopAndFreeze).not.toHaveBeenCalled();
    expect(f.controller.lookup(requestId())).toBeNull();
    f.store.refuseReserve = false;
    await f.begin();
  });

  it('retains an uncertain reservation without stopping until that exact write reconciles', async () => {
    const f = await fixture();
    f.store.uncertainReserve = true;
    f.store.heldReconcile = true;
    const first = await f.controller.begin(beginInput());
    expect(first).toMatchObject({
      ok: false,
      error: {
        certainty: 'uncertain',
        retained: {
          state: 'stopping',
          admission: 'open',
          cleanup: { complete: false },
        },
      },
    });
    const id = f.controller.lookup(requestId())!.drainId;
    expect(f.latch().stopped).toBe(false);
    expect(
      await f.controller.begin({ ...beginInput(), deadlineMs: 2 }),
    ).toMatchObject({ ok: false, error: { code: 'REQUEST_CONFLICT' } });
    expect(await f.controller.begin(beginInput())).toMatchObject({
      ok: false,
      error: { certainty: 'uncertain' },
    });
    f.store.heldReconcile = false;
    expect(await f.controller.begin(beginInput())).toMatchObject({
      ok: true,
      value: { drainId: id, admission: 'stopped' },
    });
    expect(f.store.events.filter((e) => e === 'reserve')).toHaveLength(1);
  });

  it('retains stopped ownership while the captured body is uncertain and never recaptures', async () => {
    const f = await fixture();
    f.store.uncertainNextPut = true;
    f.store.heldReconcile = true;
    const first = await f.controller.begin(beginInput());
    expect(first).toMatchObject({
      ok: false,
      error: {
        retained: {
          admission: 'stopped',
          cleanup: { pending: [target(1).operationId] },
        },
      },
    });
    f.inventory([target(2)]);
    f.store.heldReconcile = false;
    const result = await f.controller.begin(beginInput());
    expect(result).toMatchObject({
      ok: true,
      value: { remaining: { operations: [target(1).operationId] } },
    });
    expect(f.source.capture).toHaveBeenCalledTimes(1);
  });

  it('reconciles the first cancel decision before a later abort and dispatches only captured identities', async () => {
    const f = await fixture([target(1, 3)]);
    const drain = await f.begin();
    f.store.uncertainNextPut = true;
    f.store.heldReconcile = true;
    expect(
      await f.controller.finish({
        drainId: drain.drainId,
        cancelRemaining: true,
      }),
    ).toMatchObject({
      ok: false,
      error: { certainty: 'uncertain', retained: { committed: 'none' } },
    });
    await f.tick();
    expect(f.calls).toEqual([]);
    f.inventory([target(2, 4)]);
    f.store.heldReconcile = false;
    const winner = await f.controller.abort({ drainId: drain.drainId });
    expect(winner).toMatchObject({
      ok: true,
      value: { committed: 'cancel', admission: 'stopped' },
    });
    await f.tick();
    expect(f.calls.map((c) => c.target)).toEqual([target(1, 3)]);
    await f.controller.finish({
      drainId: drain.drainId,
      cancelRemaining: true,
    });
    await f.tick();
    expect(f.calls).toHaveLength(1);
  });

  it('never holds the transition queue over cancellation or treats an ACK as cleanup', async () => {
    const f = await fixture();
    const held = deferred<DrainCancellationResult>();
    f.cancellation(held.promise);
    const drain = await f.begin();
    const decided = await f.controller.finish({
      drainId: drain.drainId,
      cancelRemaining: true,
    });
    expect(decided).toMatchObject({ ok: true, value: { committed: 'cancel' } });
    await f.tick();
    expect(f.calls).toHaveLength(1);
    expect(await f.controller.status({ drainId: drain.drainId })).toMatchObject(
      { ok: true, value: { state: 'cancelling' } },
    );
    expect(await f.controller.resume({ drainId: drain.drainId })).toMatchObject(
      { ok: false, error: { code: 'DRAIN_NOT_QUIESCENT' } },
    );
    held.resolve({ kind: 'already-resolved' });
    await f.tick();
    expect(await f.controller.resume({ drainId: drain.drainId })).toMatchObject(
      { ok: false, error: { code: 'DRAIN_NOT_QUIESCENT' } },
    );
    const nativeOnly = observation(target(1));
    if (nativeOnly.kind !== 'observed') throw new Error();
    f.observed.set(target(1).operationId, {
      ...nativeOnly,
      cleanup: { complete: true, certainty: 'proved', scope: 'job' },
    });
    expect(await f.controller.resume({ drainId: drain.drainId })).toMatchObject(
      { ok: false, error: { code: 'DRAIN_NOT_QUIESCENT' } },
    );
    f.observed.set(target(1).operationId, observation(target(1), true));
    const resumed = await f.controller.resume({ drainId: drain.drainId });
    expect(resumed).toMatchObject({
      ok: true,
      value: {
        committed: 'cancel',
        state: 'finished',
        admission: 'open',
        cleanup: { complete: true },
      },
    });
    if (decided.ok && resumed.ok)
      expect(resumed.value.resultAt).toBe(decided.value.resultAt);
    f.observed.delete(target(1).operationId);
    expect(await f.controller.resume({ drainId: drain.drainId })).toEqual(
      resumed,
    );
  });

  it('preserves a non-cancelling finish and rejects old resume against a newer latch', async () => {
    const f = await fixture();
    const first = await f.begin();
    expect(await f.controller.resume({ drainId: first.drainId })).toMatchObject(
      { ok: false, error: { code: 'DRAIN_NOT_DECIDED' } },
    );
    const finished = await f.controller.finish({
      drainId: first.drainId,
      cancelRemaining: false,
    });
    expect(finished).toMatchObject({
      ok: true,
      value: { committed: 'finish', admission: 'stopped' },
    });
    expect(await f.controller.abort({ drainId: first.drainId })).toEqual(
      finished,
    );
    await f.tick(2000);
    expect(f.calls).toEqual([]);
    expect(f.latch().stopped).toBe(true);
    expect(await f.controller.resume({ drainId: first.drainId })).toMatchObject(
      { ok: true, value: { admission: 'open' } },
    );
    const second = await f.begin(2);
    expect(await f.controller.resume({ drainId: first.drainId })).toMatchObject(
      {
        ok: false,
        error: { code: 'DRAIN_EPOCH_STALE', retained: { committed: 'finish' } },
      },
    );
    expect(f.latch()).toMatchObject({
      stopped: true,
      identity: { drainId: second.drainId },
    });
  });

  it('keeps full pending IDs behind bounded versioned pages and detached diagnostics', async () => {
    const f = await fixture([target(3), target(1), target(2)]);
    const first = await f.begin();
    expect(first.remaining).toMatchObject({
      operations: [target(1).operationId],
      total: 3,
    });
    expect(first.cleanup.pending).toHaveLength(3);
    const second = await f.controller.status({
      drainId: first.drainId,
      cursor: first.remaining.nextCursor!,
    });
    expect(second).toMatchObject({
      ok: true,
      value: {
        remaining: { operations: [target(2).operationId], total: 3 },
        cleanup: { pending: first.cleanup.pending },
      },
    });
    const diagnostic = f.controller.diagnosticSnapshot();
    diagnostic.active!.cleanup.pending.length = 0;
    expect(f.controller.lookup(requestId())!.cleanup.pending).toHaveLength(3);
    f.observed.set(target(1).operationId, observation(target(1), true));
    expect(
      await f.controller.status({
        drainId: first.drainId,
        cursor: first.remaining.nextCursor!,
      }),
    ).toMatchObject({
      ok: false,
      error: {
        code: 'ARGUMENT_INVALID',
        retained: { remaining: { total: 2 } },
      },
    });
  });

  it('recovers old cancellation records lookup-only without replay or inherited latch', async () => {
    const original = await fixture();
    const drain = await original.begin();
    await original.controller.finish({
      drainId: drain.drainId,
      cancelRemaining: true,
    });
    const saved = original.store.read(drain.drainId)!;
    await original.controller.close();
    const recovered: DrainControlRecord = {
      ...saved,
      state: 'lost',
      admission: 'open',
      lookupOnly: true,
      lifecycleResolvedAt: 100001,
    };
    const f = await fixture([target(2, 2)], [recovered]);
    expect(f.store.events.slice(0, 2)).toEqual(['recover', 'seed']);
    await f.tick(4000);
    expect(f.calls).toEqual([]);
    expect(f.controller.lookup(requestId())).toMatchObject({
      state: 'lost',
      committed: 'cancel',
      cleanup: { pending: [target(1).operationId] },
    });
    expect(await f.controller.abort({ drainId: drain.drainId })).toMatchObject({
      ok: false,
      error: { code: 'DRAIN_EPOCH_STALE' },
    });
    expect(await f.controller.resume({ drainId: drain.drainId })).toMatchObject(
      { ok: false, error: { code: 'DRAIN_EPOCH_STALE' } },
    );
    expect(f.latch().stopped).toBe(false);
    await f.begin(2);
  });

  it('refuses unfunded full results before a namespace claim or admission stop', async () => {
    const f = await fixture();
    const created = await createDrainController({
      ...f.options,
      bounds: { ...bounds, errorMaxBytes: 4000 },
    });
    if (!created.ok) throw new Error();
    expect(await created.value.begin(beginInput())).toMatchObject({
      ok: false,
      error: { code: 'CONTROL_CAPACITY' },
    });
    expect(f.admission.claimBegin).not.toHaveBeenCalled();
    expect(f.store.events).not.toContain('reserve');
    expect(f.latch().stopped).toBe(false);
  });

  it('commits an abort once, disarms the deadline, and preserves retained retries', async () => {
    const f = await fixture();
    const drain = await f.begin();
    const abort = await f.controller.abort({ drainId: drain.drainId });
    expect(abort).toMatchObject({
      ok: true,
      value: { committed: 'abort', admission: 'open' },
    });
    await f.tick(2000);
    expect(
      await f.controller.finish({
        drainId: drain.drainId,
        cancelRemaining: true,
      }),
    ).toEqual(abort);
    expect(await f.controller.begin(beginInput())).toEqual(abort);
    expect(f.calls).toEqual([]);
    expect(f.store.events.filter((e) => e === 'put:abort')).toHaveLength(1);
  });

  it('disarms local scheduling on close without cancelling or closing its injected store', async () => {
    const f = await fixture();
    await f.begin(1, 'cancel');
    expect(await f.controller.close()).toEqual({ ok: true, value: undefined });
    await f.tick(2000);
    expect(f.calls).toEqual([]);
    expect(f.store.events).not.toContain('store-close');
    expect(f.controller.lookup(requestId())!.committed).toBe('none');
  });

  it('can durably abort a reserved epoch whose inventory could not freeze, without claiming an empty capture', async () => {
    const f = await fixture();
    vi.mocked(f.admission.stopAndFreeze).mockResolvedValueOnce({
      ok: false,
      error: problem(),
    });
    expect(await f.controller.begin(beginInput())).toMatchObject({ ok: false });
    const id = f.controller.lookup(requestId())!.drainId;
    expect(f.latch().stopped).toBe(false);
    const abort = await f.controller.abort({ drainId: id });
    expect(abort).toMatchObject({
      ok: true,
      value: {
        committed: 'abort',
        admission: 'open',
        cleanup: { complete: false, certainty: 'uncertain' },
      },
    });
    expect(f.store.read(id)!.targets).toBeNull();
    expect(f.admission.stopAndFreeze).toHaveBeenCalledTimes(1);
    await f.begin(2);
  });

  it('keeps resume stopped while its durable transition is uncertain', async () => {
    const f = await fixture([]);
    const drain = await f.begin();
    await f.controller.finish({
      drainId: drain.drainId,
      cancelRemaining: false,
    });
    f.store.uncertainNextPut = true;
    f.store.heldReconcile = true;
    expect(await f.controller.resume({ drainId: drain.drainId })).toMatchObject(
      {
        ok: false,
        error: {
          retained: {
            state: 'resuming',
            admission: 'resuming',
            committed: 'finish',
          },
        },
      },
    );
    expect(f.latch().stopped).toBe(true);
    expect(f.admission.releaseLatch).not.toHaveBeenCalled();
    f.store.heldReconcile = false;
    expect(await f.controller.resume({ drainId: drain.drainId })).toMatchObject(
      { ok: true, value: { admission: 'open', committed: 'finish' } },
    );
    expect(f.admission.releaseLatch).toHaveBeenCalledTimes(1);
  });

  it('defers cross-namespace conflict precedence to the shared admission boundary', async () => {
    const f = await fixture();
    const first = await f.begin();
    expect(await f.controller.begin(beginInput(2))).toMatchObject({
      ok: false,
      error: { code: 'DRAIN_ALREADY_ACTIVE', alternatives: [first.drainId] },
    });
    vi.mocked(f.admission.claimBegin).mockResolvedValueOnce({
      kind: 'rejected',
      error: { ...problem(), code: 'REQUEST_CONFLICT' },
    });
    expect(await f.controller.begin(beginInput(3))).toMatchObject({
      ok: false,
      error: { code: 'REQUEST_CONFLICT' },
    });
    expect(f.store.events.filter((event) => event === 'reserve')).toHaveLength(
      1,
    );
  });

  it('hides expired resolved history on pure reads and sends an identical expired begin through the shared age fence', async () => {
    const f = await fixture();
    const ended = await f.begin();
    await f.controller.abort({ drainId: ended.drainId });
    const stopped = await f.begin(2);
    await f.controller.finish({
      drainId: stopped.drainId,
      cancelRemaining: false,
    });
    const expiryAttempts = f.store.events.filter(
      (event) => event === 'expire',
    ).length;
    f.time(bounds.requestRetentionMs);
    expect(f.controller.lookup(requestId())).toBeNull();
    expect(await f.controller.status({ drainId: ended.drainId })).toMatchObject(
      { ok: false, error: { code: 'DRAIN_UNKNOWN' } },
    );
    expect(f.store.read(ended.drainId)).not.toBeNull();
    expect(f.store.events.filter((event) => event === 'expire')).toHaveLength(
      expiryAttempts,
    );
    expect(f.controller.lookup(requestId(2))).toMatchObject({
      committed: 'finish',
      admission: 'stopped',
    });
    expect(await f.controller.begin(beginInput())).toMatchObject({
      ok: false,
      error: { code: 'REQUEST_EXPIRED' },
    });
    expect(f.store.read(ended.drainId)).toBeNull();
    expect(f.latch()).toMatchObject({
      stopped: true,
      identity: { drainId: stopped.drainId },
    });
  });

  it('returns published facts during held decision and resume writes without exposing a proposed winner', async () => {
    const f = await fixture();
    const drain = await f.begin();
    const decisionGate = deferred<void>();
    f.store.putGate = decisionGate.promise;
    const finishing = f.controller.finish({
      drainId: drain.drainId,
      cancelRemaining: false,
    });
    await f.tick();
    let seen: unknown = null;
    const reading = f.controller
      .status({ drainId: drain.drainId })
      .then((value) => {
        seen = value;
        return value;
      });
    try {
      await f.tick();
      expect(seen).toMatchObject({
        ok: true,
        value: { committed: 'none', admission: 'stopped' },
      });
      expect(f.store.read(drain.drainId)!.decision).toBeNull();
    } finally {
      decisionGate.resolve();
    }
    await reading;
    await finishing;
    const resumeGate = deferred<void>();
    f.store.putGate = resumeGate.promise;
    const resuming = f.controller.resume({ drainId: drain.drainId });
    await f.tick();
    const status = await f.controller.status({ drainId: drain.drainId });
    expect(status).toMatchObject({
      ok: true,
      value: { committed: 'finish', state: 'resuming', admission: 'resuming' },
    });
    expect(f.admission.releaseLatch).not.toHaveBeenCalled();
    resumeGate.resolve();
    await resuming;
  });

  it('bounds the first idle status refresh and coalesces later observers while its fsync remains held', async () => {
    const f = await fixture([target(1), target(2)]);
    const drain = await f.begin();
    const gate = deferred<void>();
    f.store.putGate = gate.promise;
    f.observed.set(target(1).operationId, observation(target(1), true));
    let seen: unknown = null;
    const reading = f.controller
      .status({ drainId: drain.drainId, cursor: drain.remaining.nextCursor! })
      .then((value) => {
        seen = value;
        return value;
      });
    try {
      await f.tick(249);
      expect(seen).toBeNull();
      await f.tick(250);
      expect(seen).toMatchObject({
        ok: true,
        value: {
          remaining: { operations: [target(2).operationId], total: 2 },
          cleanup: { pending: [target(1).operationId, target(2).operationId] },
        },
      });
      const puts = f.store.events.filter((event) =>
        event.startsWith('put:'),
      ).length;
      const observations = vi.mocked(f.source.observeCaptured).mock.calls
        .length;
      for (let index = 0; index < 5; index++)
        expect(
          await f.controller.status({ drainId: drain.drainId }),
        ).toMatchObject({ ok: true, value: { remaining: { total: 2 } } });
      expect(
        f.store.events.filter((event) => event.startsWith('put:')),
      ).toHaveLength(puts);
      expect(f.source.observeCaptured).toHaveBeenCalledTimes(observations);
    } finally {
      gate.resolve();
    }
    await reading;
    await f.tick(250);
    expect(
      await f.controller.status({
        drainId: drain.drainId,
        cursor: drain.remaining.nextCursor!,
      }),
    ).toMatchObject({ ok: false, error: { code: 'ARGUMENT_INVALID' } });
    expect(await f.controller.status({ drainId: drain.drainId })).toMatchObject(
      { ok: true, value: { remaining: { total: 1 } } },
    );
    expect(f.scheduled.filter((task) => !task.cancelled)).toHaveLength(1);
    await f.controller.close();
  });

  it('captures a queued stale resume identity before caller mutation can name the current latch', async () => {
    const f = await fixture();
    const old = await f.begin();
    await f.controller.finish({ drainId: old.drainId, cancelRemaining: false });
    await f.controller.resume({ drainId: old.drainId });
    const current = await f.begin(2);
    const gate = deferred<void>();
    f.store.putGate = gate.promise;
    const finishing = f.controller.finish({
      drainId: current.drainId,
      cancelRemaining: false,
    });
    await f.tick();
    const selector = { drainId: old.drainId };
    const resuming = f.controller.resume(selector);
    selector.drainId = current.drainId;
    gate.resolve();
    await finishing;
    expect(await resuming).toMatchObject({
      ok: false,
      error: { code: 'DRAIN_EPOCH_STALE', retained: { drainId: old.drainId } },
    });
    expect(f.latch()).toMatchObject({
      stopped: true,
      identity: { drainId: current.drainId },
    });
    expect(f.store.read(current.drainId)!.resumed).toBe(false);
  });

  it('does not spin a failed deadline commit into immediate automatic storage retries', async () => {
    const f = await fixture();
    const drain = await f.begin();
    f.store.refuseNextPut = true;
    await f.tick(1000);
    await f.tick(1000);
    expect(f.controller.lookup(requestId())!.committed).toBe('none');
    expect(
      f.store.events.filter((event) => event === 'put:abort'),
    ).toHaveLength(1);
    expect(await f.controller.status({ drainId: drain.drainId })).toMatchObject(
      { ok: true, value: { committed: 'none' } },
    );
    await f.tick(1000);
    expect(await f.controller.status({ drainId: drain.drainId })).toMatchObject(
      { ok: true, value: { committed: 'abort' } },
    );
  });
});
