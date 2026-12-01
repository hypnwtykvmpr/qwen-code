/** SPDX-License-Identifier: Apache-2.0 */
import {
  mkdtemp,
  readdir,
  readFile,
  rm,
  stat,
  writeFile,
} from 'node:fs/promises';
import { spawnSync } from 'node:child_process';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterEach, describe, expect, it } from 'vitest';
import { drainRecordBudget, openDrainControlStore } from './drain-store.js';
import type { DrainStoreOptions } from './drain-store.js';
import type {
  DrainBeginCandidate,
  DrainBounds,
  DrainControlRecord,
  DrainControlStore,
  DrainTargetProgress,
} from './drain-contract.js';

const roots: string[] = [];
const stores: DrainControlStore[] = [];
const bounds: DrainBounds = {
  maxRecords: 2,
  maxTargets: 1,
  maxRecordBytes: 65536,
  maxStoreBytes: 280000,
  resultMaxBytes: 4096,
  errorMaxBytes: 1024,
  paginationMax: 1,
  requestRetentionMs: 1000,
};
afterEach(async () => {
  for (const store of stores.splice(0)) await store.close();
  for (const root of roots.splice(0))
    await rm(root, { recursive: true, force: true });
});
function candidate(id = 'a', time = 1000): DrainBeginCandidate {
  const requestId = `r1.${time}.${id.repeat(32)}`;
  return {
    identity: {
      installationId: 'installation',
      brokerInstance: 'broker',
      epoch: `epoch-${id}`,
      drainId: `drain-${id}`,
      requestId,
    },
    canonicalHash: `hash-${id}`,
    requestIdTimestamp: time,
    input: { requestId, deadlineMs: 100, onDeadline: 'cancel' },
    anchor: {
      continuousMs: 10,
      at: '2026-01-01T00:00:00.000Z',
      retryTimestamp: time,
    },
    deadlineAt: '2026-01-01T00:00:00.100Z',
    deadlineContinuousMs: 110,
  };
}
function target(): DrainTargetProgress {
  const identity = {
    producer: 'managed' as const,
    kind: 'spawn' as const,
    operationId: 'operation',
    requestId: `r1.1000.${'c'.repeat(32)}`,
    owner: {
      hostId: 'host',
      brokerInstance: 'broker',
      sessionId: 'session',
      generation: 1,
    },
    workerIncarnation: null,
  };
  return {
    target: identity,
    cancellationRequested: false,
    observation: {
      kind: 'unavailable',
      target: structuredClone(identity),
      reason: 'proof-unavailable',
    },
  };
}
async function opened(io?: DrainStoreOptions['io']) {
  const directory = await mkdtemp(join(tmpdir(), 'drain-store-'));
  roots.push(directory);
  const store = await openDrainControlStore({
    directory,
    installationId: 'installation',
    bounds,
    ...(io === undefined ? {} : { io }),
  });
  stores.push(store);
  expect(
    await store.recover({
      brokerInstance: 'broker',
      retryTimestampFloor: 1000,
    }),
  ).toMatchObject({ ok: true });
  return { store, directory };
}
async function reserved(
  store: DrainControlStore,
  input = candidate(),
): Promise<DrainControlRecord> {
  const result = await store.reserve(input, drainRecordBudget(bounds));
  expect(result.kind).toBe('committed');
  if (result.kind !== 'committed')
    throw new Error('reservation fixture failed');
  return result.commit.record;
}
async function put(
  store: DrainControlStore,
  before: DrainControlRecord,
  patch: Partial<DrainControlRecord>,
  time = 1000,
) {
  return store.put(
    { identity: before.candidate.identity, version: before.version },
    { ...structuredClone(before), ...patch, version: before.version + 1 },
    time,
  );
}

describe('dedicated drain store', () => {
  it.each(['larger-response', 'zero-records'] as const)(
    'preserves original funded history with changed %s admission bounds',
    async (change) => {
      const { store, directory } = await opened();
      const initial = await reserved(store);
      expect(await store.close()).toMatchObject({ ok: true });
      const nextBounds =
        change === 'zero-records'
          ? { ...bounds, maxRecords: 0, maxStoreBytes: 8192 }
          : {
              ...bounds,
              maxRecordBytes: 131072,
              resultMaxBytes: 8192,
              maxStoreBytes: 540000,
            };
      const restarted = await openDrainControlStore({
        directory,
        installationId: 'installation',
        bounds: nextBounds,
      });
      stores.push(restarted);
      expect(
        await restarted.recover({
          brokerInstance: 'new-broker',
          retryTimestampFloor: 1200,
        }),
      ).toMatchObject({ ok: true });
      expect(restarted.read('drain-a')).toMatchObject({
        candidate: initial.candidate,
        budget: initial.budget,
        lookupOnly: true,
        state: 'reconciled',
      });
      const fresh = {
        ...candidate('b', 1200),
        identity: {
          ...candidate('b', 1200).identity,
          brokerInstance: 'new-broker',
        },
      };
      if (change === 'zero-records') {
        expect(await restarted.reserve(fresh, initial.budget)).toMatchObject({
          kind: 'rejected',
          error: { code: 'CONTROL_CAPACITY' },
        });
        expect(restarted.snapshot().retained).toBe(1);
      } else {
        expect(
          await restarted.reserve(fresh, drainRecordBudget(nextBounds)),
        ).toMatchObject({
          kind: 'committed',
          commit: { record: { budget: drainRecordBudget(nextBounds) } },
        });
      }
    },
  );

  it('reports a smaller physical recovery bound as capacity without changing intact files', async () => {
    const { store, directory } = await opened();
    const input = candidate();
    const large = {
      ...input,
      canonicalHash: '\u0001'.repeat(256),
      identity: {
        ...input.identity,
        epoch: '\u0002'.repeat(256),
        drainId: '\u0003'.repeat(256),
      },
    };
    await reserved(store, large);
    await store.close();
    const names = await readdir(directory);
    const before = await Promise.all(
      names.map((name) => readFile(join(directory, name))),
    );
    expect(Math.max(...before.map((bytes) => bytes.length))).toBeGreaterThan(
      4096,
    );
    const restarted = await openDrainControlStore({
      directory,
      installationId: 'installation',
      bounds: { ...bounds, maxRecords: 0, maxStoreBytes: 8192 },
    });
    stores.push(restarted);
    expect(
      await restarted.recover({
        brokerInstance: 'new-broker',
        retryTimestampFloor: 1200,
      }),
    ).toMatchObject({
      ok: false,
      error: {
        code: 'CONTROL_CAPACITY',
        dimension: 'drain.storage.recovery-capacity',
      },
    });
    const after = await Promise.all(
      names.map((name) => readFile(join(directory, name))),
    );
    expect(after.map((bytes, index) => bytes.equals(before[index]!))).toEqual([
      true,
      true,
    ]);
  });

  it('retains a failed second initialization sync and repairs only its exact live proposal', async () => {
    const directory = await mkdtemp(join(tmpdir(), 'drain-store-'));
    roots.push(directory);
    let syncs = 0;
    const store = await openDrainControlStore({
      directory,
      installationId: 'installation',
      bounds,
      io: {
        sync: async (handle) => {
          syncs++;
          if (syncs === 2) throw new Error('injected second sync');
          await handle.sync();
        },
      },
    });
    stores.push(store);
    expect(
      await store.recover({
        brokerInstance: 'broker',
        retryTimestampFloor: 1000,
      }),
    ).toMatchObject({
      ok: false,
      error: { dimension: 'drain.storage.sync-failed' },
    });
    expect(store.snapshot().pendingWrites).toBe(1);
    expect(
      await store.reserve(candidate(), drainRecordBudget(bounds)),
    ).toMatchObject({ kind: 'rejected' });
    const first = await readFile(join(directory, 'drain-control.v1.0'));
    expect(
      await store.recover({
        brokerInstance: 'broker',
        retryTimestampFloor: 1000,
      }),
    ).toMatchObject({ ok: true });
    expect(await readFile(join(directory, 'drain-control.v1.0'))).toEqual(
      first,
    );
    expect(syncs).toBe(3);
  });
  it.each(['truncate', 'remove'] as const)(
    'refuses an acknowledged bank that was %sd without recreating it',
    async (damage) => {
      const { store, directory } = await opened();
      const initial = await reserved(store);
      expect(
        await put(
          store,
          initial,
          {
            state: 'cancelling',
            admission: 'stopped',
            decision: {
              kind: 'cancel',
              version: 2,
              at: initial.candidate.anchor.at,
            },
            targets: [{ ...target(), cancellationRequested: true }],
          },
          1500,
        ),
      ).toMatchObject({ kind: 'committed' });
      expect(await store.close()).toMatchObject({ ok: true });
      const names = await readdir(directory);
      const frames = await Promise.all(
        names.map(async (name) => ({
          name,
          bytes: await readFile(join(directory, name)),
        })),
      );
      const newest = frames.sort(
        (a, b) =>
          JSON.parse(b.bytes.subarray(64).toString()).revision -
          JSON.parse(a.bytes.subarray(64).toString()).revision,
      )[0]!;
      if (damage === 'remove') await rm(join(directory, newest.name));
      else await writeFile(join(directory, newest.name), Buffer.alloc(0));
      const surviving = await readdir(directory);
      const before = await Promise.all(
        surviving.map((name) => readFile(join(directory, name))),
      );
      const restarted = await openDrainControlStore({
        directory,
        installationId: 'installation',
        bounds,
      });
      stores.push(restarted);
      const result = await restarted.recover({
        brokerInstance: 'new-broker',
        retryTimestampFloor: 2000,
      });
      expect.soft(await readdir(directory)).toEqual(surviving);
      const after = await Promise.all(
        surviving.map((name) => readFile(join(directory, name))),
      );
      expect
        .soft(after.map((bytes, index) => bytes.equals(before[index]!)))
        .toEqual(surviving.map(() => true));
      expect(result).toMatchObject({
        ok: false,
        error: { dimension: 'drain.storage.corrupt', certainty: 'uncertain' },
      });
    },
  );

  it('initializes both valid banks before successful recovery and refuses an interrupted incomplete pair', async () => {
    const { store, directory } = await opened();
    const names = await readdir(directory);
    expect(names).toHaveLength(2);
    const frames = await Promise.all(
      names.map((name) => readFile(join(directory, name))),
    );
    expect(
      frames.every(
        (bytes) =>
          bytes.length >= 64 && bytes.subarray(0, 8).toString() === 'DRCTL001',
      ),
    ).toBe(true);
    await store.close();
    // This incomplete pair could be interrupted initialization or destroyed history.
    await writeFile(join(directory, names[0]!), Buffer.alloc(0));
    await rm(join(directory, names[1]!));
    const restarted = await openDrainControlStore({
      directory,
      installationId: 'installation',
      bounds,
    });
    stores.push(restarted);
    expect(
      await restarted.recover({
        brokerInstance: 'new-broker',
        retryTimestampFloor: 2000,
      }),
    ).toMatchObject({
      ok: false,
      error: { dimension: 'drain.storage.corrupt' },
    });
    expect(await readdir(directory)).toEqual([names[0]]);
    expect((await stat(join(directory, names[0]!))).size).toBe(0);
  });
  it('reconciles startup uncertainty after close requested and never discards a higher recovery floor', async () => {
    const directory = await mkdtemp(join(tmpdir(), 'drain-store-'));
    roots.push(directory);
    let failSync = true;
    const store = await openDrainControlStore({
      directory,
      installationId: 'installation',
      bounds,
      io: {
        sync: async (handle) => {
          if (failSync) throw new Error('injected initial sync');
          await handle.sync();
        },
      },
    });
    stores.push(store);
    expect(
      await store.recover({
        brokerInstance: 'broker',
        retryTimestampFloor: 1000,
      }),
    ).toMatchObject({
      ok: false,
      error: { dimension: 'drain.storage.sync-failed', certainty: 'uncertain' },
    });
    expect(await store.close()).toMatchObject({ ok: false });
    failSync = false;
    expect(
      await store.recover({
        brokerInstance: 'broker',
        retryTimestampFloor: 1500,
      }),
    ).toMatchObject({ ok: true, value: { retryTimestamp: 1500 } });
    expect(await store.close()).toMatchObject({ ok: true });
    const restarted = await openDrainControlStore({
      directory,
      installationId: 'installation',
      bounds,
    });
    stores.push(restarted);
    expect(
      await restarted.recover({
        brokerInstance: 'other',
        retryTimestampFloor: 0,
      }),
    ).toMatchObject({ ok: true, value: { retryTimestamp: 1500 } });
    const request = {
      ...candidate('b', 1500),
      identity: { ...candidate('b', 1500).identity, brokerInstance: 'other' },
    };
    await reserved(restarted, request);
    expect(
      await restarted.recover({
        brokerInstance: 'other',
        retryTimestampFloor: 1600,
      }),
    ).toMatchObject({ ok: true, value: { retryTimestamp: 1600 } });
    expect(restarted.read('drain-b')!.lookupOnly).toBe(false);
  });

  it('funds aggregate records and advances pending maintenance to the supplied retry floor', async () => {
    let failSync = false;
    const { store } = await opened({
      sync: async (handle) => {
        if (failSync) throw new Error('injected sync');
        await handle.sync();
      },
    });
    await reserved(store);
    await reserved(store, candidate('b'));
    expect(
      await store.reserve(candidate('c'), drainRecordBudget(bounds)),
    ).toMatchObject({ kind: 'rejected', error: { code: 'CONTROL_CAPACITY' } });
    expect(store.snapshot()).toEqual({
      retained: 2,
      reservedBytes: 262148,
      pendingWrites: 0,
    });
    failSync = true;
    expect(await store.expire(2000)).toMatchObject({ ok: false });
    failSync = false;
    expect(await store.expire(3000)).toEqual({ ok: true, value: 0 });
    expect(
      await store.recover({ brokerInstance: 'broker', retryTimestampFloor: 0 }),
    ).toMatchObject({ ok: true, value: { retryTimestamp: 3000 } });
  });
  it('retains a failed sync and failed close until exact retries settle', async () => {
    let failSync = false;
    let failClose = false;
    let syncs = 0;
    let closes = 0;
    const { store } = await opened({
      sync: async (handle) => {
        syncs++;
        if (failSync)
          throw Object.assign(new Error('injected sync'), { code: 'EIO' });
        await handle.sync();
      },
      close: async (handle) => {
        closes++;
        if (failClose)
          throw Object.assign(new Error('injected close'), { code: 'EBUSY' });
        await handle.close();
      },
    });
    failSync = true;
    const input = candidate();
    const written = await store.reserve(input, drainRecordBudget(bounds));
    expect(written).toMatchObject({
      kind: 'uncertain',
      error: { dimension: 'drain.storage.sync-failed', certainty: 'uncertain' },
    });
    expect(store.read('drain-a')).toBeNull();
    expect(await store.close()).toMatchObject({
      ok: false,
      error: { dimension: 'drain.storage.sync-failed' },
    });
    expect(closes).toBe(0);
    const before = syncs;
    expect(
      await store.reconcile({ ...input.identity, epoch: 'wrong' }),
    ).toMatchObject({ kind: 'rejected' });
    expect(syncs).toBe(before);
    failSync = false;
    expect(await store.reconcile(input.identity)).toMatchObject({
      kind: 'committed',
      commit: { record: { version: 1 } },
    });
    failClose = true;
    expect(await store.close()).toMatchObject({
      ok: false,
      error: { dimension: 'drain.storage.close-failed' },
    });
    expect(closes).toBe(2);
    failClose = false;
    expect(await store.close()).toMatchObject({ ok: true });
    expect(closes).toBe(4);
    expect(
      await store.reserve(candidate('b'), drainRecordBudget(bounds)),
    ).toMatchObject({
      kind: 'rejected',
      error: { dimension: 'drain.storage.closed' },
    });
    expect(store.read('drain-a')!.version).toBe(1);
  });

  it.each(['reserve', 'cancel'] as const)(
    'refuses corrupted acknowledged %s instead of rolling back to an older bank',
    async (latest) => {
      const { store, directory } = await opened();
      const initial = await reserved(store);
      if (latest === 'cancel') {
        expect(
          await put(
            store,
            initial,
            {
              state: 'cancelling',
              admission: 'stopped',
              decision: {
                kind: 'cancel',
                version: 2,
                at: initial.candidate.anchor.at,
              },
              targets: [{ ...target(), cancellationRequested: true }],
            },
            1500,
          ),
        ).toMatchObject({ kind: 'committed' });
      }
      expect(store.read('drain-a')).toMatchObject({
        version: latest === 'cancel' ? 2 : 1,
        decision: latest === 'cancel' ? { kind: 'cancel' } : null,
      });
      expect(await store.close()).toMatchObject({ ok: true });
      const names = await readdir(directory);
      const frames = await Promise.all(
        names.map(async (name) => ({
          name,
          bytes: await readFile(join(directory, name)),
        })),
      );
      const newest = frames.sort(
        (a, b) =>
          JSON.parse(b.bytes.subarray(64).toString()).revision -
          JSON.parse(a.bytes.subarray(64).toString()).revision,
      )[0]!;
      newest.bytes[newest.bytes.length - 1] =
        newest.bytes[newest.bytes.length - 1]! ^ 1;
      await writeFile(join(directory, newest.name), newest.bytes);
      const before = await Promise.all(
        names.map((name) => readFile(join(directory, name))),
      );
      const restarted = await openDrainControlStore({
        directory,
        installationId: 'installation',
        bounds,
      });
      stores.push(restarted);
      const result = await restarted.recover({
        brokerInstance: 'new-broker',
        retryTimestampFloor: 2000,
      });
      const after = await Promise.all(
        names.map((name) => readFile(join(directory, name))),
      );
      expect
        .soft(after.map((bytes, index) => bytes.equals(before[index]!)))
        .toEqual([true, true]);
      expect(result).toMatchObject({
        ok: false,
        error: { dimension: 'drain.storage.corrupt', certainty: 'uncertain' },
      });
      expect(restarted.read('drain-a')).toBeNull();
    },
  );

  it('refuses an ambiguous short bank beside a valid bank without rewriting either', async () => {
    const { store, directory } = await opened();
    await reserved(store);
    await store.close();
    // There is no durable witness proving this damaged bank was not acknowledged.
    await writeFile(join(directory, 'drain-control.v1.0'), Buffer.from('torn'));
    const names = await readdir(directory);
    const before = await Promise.all(
      names.map((name) => readFile(join(directory, name))),
    );
    const restarted = await openDrainControlStore({
      directory,
      installationId: 'installation',
      bounds,
    });
    stores.push(restarted);
    const result = await restarted.recover({
      brokerInstance: 'new-broker',
      retryTimestampFloor: 1200,
    });
    const after = await Promise.all(
      names.map((name) => readFile(join(directory, name))),
    );
    expect
      .soft(after.map((bytes, index) => bytes.equals(before[index]!)))
      .toEqual([true, true]);
    expect(result).toMatchObject({
      ok: false,
      error: { dimension: 'drain.storage.corrupt', certainty: 'uncertain' },
    });
  });

  it('opens with zero record capacity and refuses fresh reservations without writing', async () => {
    const directory = await mkdtemp(join(tmpdir(), 'drain-store-'));
    roots.push(directory);
    const disabled = { ...bounds, maxRecords: 0 };
    const store = await openDrainControlStore({
      directory,
      installationId: 'installation',
      bounds: disabled,
    });
    stores.push(store);
    expect(
      await store.recover({
        brokerInstance: 'broker',
        retryTimestampFloor: 1000,
      }),
    ).toMatchObject({ ok: true, value: { records: [] } });
    const names = await readdir(directory);
    const before = await Promise.all(
      names.map((name) => readFile(join(directory, name))),
    );
    expect(
      await store.reserve(candidate(), drainRecordBudget(disabled)),
    ).toMatchObject({ kind: 'rejected', error: { code: 'CONTROL_CAPACITY' } });
    expect(
      await Promise.all(names.map((name) => readFile(join(directory, name)))),
    ).toEqual(before);
    expect(store.snapshot()).toEqual({
      retained: 0,
      reservedBytes: 0,
      pendingWrites: 0,
    });
  });

  it('recovers valid history and commits no-effect abort without inventing targets', async () => {
    const { store, directory } = await opened();
    const initial = await reserved(store);
    await store.close();
    const restarted = await openDrainControlStore({
      directory,
      installationId: 'installation',
      bounds,
    });
    stores.push(restarted);
    expect(
      await restarted.recover({
        brokerInstance: 'new-broker',
        retryTimestampFloor: 1200,
      }),
    ).toMatchObject({ ok: true });
    expect(restarted.read('drain-a')).toMatchObject({
      lookupOnly: true,
      state: 'reconciled',
      targets: null,
      decision: null,
      lifecycleResolvedAt: 1200,
    });
    const fresh = {
      ...candidate('b', 1200),
      identity: {
        ...candidate('b', 1200).identity,
        brokerInstance: 'new-broker',
      },
    };
    const before = await reserved(restarted, fresh);
    expect(
      await put(
        restarted,
        before,
        {
          state: 'aborted',
          decision: {
            kind: 'abort',
            version: 2,
            at: initial.candidate.anchor.at,
          },
          lifecycleResolvedAt: 1200,
        },
        1200,
      ),
    ).toMatchObject({
      kind: 'committed',
      commit: { record: { targets: null, admission: 'open' } },
    });
  });

  it('retains capacity and checkpoint across an uncertain expiry until that exact maintenance retry', async () => {
    let failSync = false;
    const { store } = await opened({
      sync: async (handle) => {
        if (failSync) throw new Error('injected sync');
        await handle.sync();
      },
    });
    const before = await reserved(store);
    const aborted = await put(store, before, {
      state: 'aborted',
      decision: { kind: 'abort', version: 2, at: before.candidate.anchor.at },
      lifecycleResolvedAt: 1000,
    });
    expect(aborted.kind).toBe('committed');
    failSync = true;
    expect(await store.expire(2000)).toMatchObject({
      ok: false,
      error: { certainty: 'uncertain' },
    });
    expect(store.snapshot()).toMatchObject({
      retained: 1,
      reservedBytes: 131074,
      pendingWrites: 1,
    });
    expect(store.read('drain-a')).not.toBeNull();
    expect(
      await store.reserve(candidate('b', 2000), drainRecordBudget(bounds)),
    ).toMatchObject({ kind: 'rejected' });
    expect(await store.close()).toMatchObject({ ok: false });
    failSync = false;
    expect(await store.expire(2000)).toMatchObject({ ok: true, value: 1 });
    expect(store.snapshot()).toEqual({
      retained: 0,
      reservedBytes: 0,
      pendingWrites: 0,
    });
    expect(await store.close()).toMatchObject({ ok: true });
  });
  it('funds future space before publishing and leaves reads detached during held fsync', async () => {
    let hold = false;
    let resume!: () => void;
    let entered!: () => void;
    const gate = new Promise<void>((resolve) => {
      resume = resolve;
    });
    const began = new Promise<void>((resolve) => {
      entered = resolve;
    });
    const { store, directory } = await opened({
      sync: async (handle) => {
        if (hold) {
          entered();
          await gate;
        }
        await handle.sync();
      },
    });
    hold = true;
    const input = candidate();
    const start = store.reserve(input, drainRecordBudget(bounds));
    await began;
    (input.identity as { drainId: string }).drainId = 'mutated';
    expect(store.lookup(input.input.requestId)).toBeNull();
    expect(store.snapshot()).toMatchObject({
      retained: 1,
      pendingWrites: 1,
      reservedBytes: 131074,
    });
    expect(
      (await store.reserve(candidate('b'), drainRecordBudget(bounds))).kind,
    ).toBe('rejected');
    resume();
    const result = await start;
    expect(result.kind).toBe('committed');
    const read = store.read('drain-a')!;
    expect(read.candidate.identity.drainId).toBe('drain-a');
    (read.candidate.identity as { drainId: string }).drainId = 'changed-read';
    expect(store.read('drain-a')!.candidate.identity.drainId).toBe('drain-a');
    const files = await readdir(directory);
    expect(files.sort()).toEqual(['drain-control.v1.0', 'drain-control.v1.1']);
    const sizes = await Promise.all(
      files.map(async (file) => (await stat(join(directory, file))).size),
    );
    expect(sizes.reduce((sum, size) => sum + size, 0)).toBeLessThanOrEqual(
      bounds.maxStoreBytes,
    );
  });

  it('checks exact CAS and immutable candidate, decision and frozen target identity', async () => {
    const { store } = await opened();
    const initial = await reserved(store);
    expect(
      await store.put(
        {
          identity: { ...initial.candidate.identity, epoch: 'foreign' },
          version: 1,
        },
        { ...initial, version: 2 },
        1000,
      ),
    ).toMatchObject({ kind: 'rejected', error: { code: 'REQUEST_CONFLICT' } });
    expect(
      await put(store, initial, {
        candidate: { ...initial.candidate, deadlineContinuousMs: 999 },
      }),
    ).toMatchObject({ kind: 'rejected' });
    const frozen = await put(store, initial, {
      state: 'stopped',
      admission: 'stopped',
      targets: [target()],
    });
    if (frozen.kind !== 'committed') throw new Error('freeze failed');
    const before = frozen.commit.record;
    const cancelled = await put(store, before, {
      state: 'cancelling',
      decision: { kind: 'cancel', version: 3, at: '2026-01-01T00:00:00.050Z' },
      targets: [{ ...target(), cancellationRequested: true }],
    });
    if (cancelled.kind !== 'committed') throw new Error('cancel failed');
    expect(
      await put(store, cancelled.commit.record, {
        decision: { kind: 'abort', version: 4, at: '2026-01-01T00:00:00.060Z' },
      }),
    ).toMatchObject({ kind: 'rejected', error: { code: 'REQUEST_CONFLICT' } });
    const changed = target();
    (changed.target.owner as { generation: number }).generation = 2;
    expect(
      await put(store, cancelled.commit.record, { targets: [changed] }),
    ).toMatchObject({ kind: 'rejected' });
    expect(store.read('drain-a')!.decision?.kind).toBe('cancel');
    expect(await put(store, before, { state: 'finished' })).toMatchObject({
      kind: 'rejected',
      error: { code: 'REQUEST_CONFLICT' },
    });
  });

  it('retains uncertain physical writes and single-flights reconciliation of the exact proposal', async () => {
    let failWrite = false;
    let hold = false;
    let resume!: () => void;
    let entered!: () => void;
    const gate = new Promise<void>((resolve) => {
      resume = resolve;
    });
    const began = new Promise<void>((resolve) => {
      entered = resolve;
    });
    let retries = 0;
    const { store } = await opened({
      write: async (handle, bytes, offset) => {
        if (failWrite) {
          failWrite = false;
          await handle.write(bytes.subarray(0, 13), 0, 13, offset);
          throw Object.assign(new Error('injected write'), { code: 'ENOSPC' });
        }
        if (hold) {
          retries++;
          entered();
          await gate;
        }
        return (await handle.write(bytes, 0, bytes.length, offset))
          .bytesWritten;
      },
    });
    const initial = await reserved(store);
    failWrite = true;
    const update = {
      ...structuredClone(initial),
      version: 2,
      targets: [target()],
      state: 'stopped' as const,
      admission: 'stopped' as const,
    };
    expect(
      await store.put(
        { identity: initial.candidate.identity, version: 1 },
        update,
        1100,
      ),
    ).toMatchObject({
      kind: 'uncertain',
      error: { dimension: 'drain.storage.write-failed' },
    });
    (update.targets[0]!.target.owner as { generation: number }).generation = 9;
    expect(store.read('drain-a')!.version).toBe(1);
    expect(store.snapshot().pendingWrites).toBe(1);
    hold = true;
    const first = store.reconcile(initial.candidate.identity);
    await began;
    const second = store.reconcile(initial.candidate.identity);
    resume();
    expect((await first).kind).toBe('committed');
    expect((await second).kind).toBe('committed');
    expect(retries).toBe(1);
    expect(store.read('drain-a')!.targets![0]!.target.owner.generation).toBe(1);
    expect(store.snapshot().pendingWrites).toBe(0);
  });

  it('recovers lookup-only history without changing decisions or asserting pending cancellation cleanup', async () => {
    const { store, directory } = await opened();
    const initial = await reserved(store);
    const result = await put(
      store,
      initial,
      {
        state: 'cancelling',
        admission: 'stopped',
        decision: {
          kind: 'cancel',
          version: 2,
          at: '2026-01-01T00:00:00.050Z',
        },
        targets: [{ ...target(), cancellationRequested: true }],
      },
      1500,
    );
    expect(result.kind).toBe('committed');
    expect(await store.close()).toMatchObject({ ok: true });
    const restarted = await openDrainControlStore({
      directory,
      installationId: 'installation',
      bounds,
    });
    stores.push(restarted);
    const recovered = await restarted.recover({
      brokerInstance: 'new-broker',
      retryTimestampFloor: 1200,
    });
    expect(recovered).toMatchObject({
      ok: true,
      value: { retryTimestamp: 1500 },
    });
    const old = restarted.read('drain-a')!;
    expect(old).toMatchObject({
      state: 'lost',
      lookupOnly: true,
      admission: 'open',
      decision: { kind: 'cancel', version: 2 },
      lifecycleResolvedAt: 1500,
    });
    expect(old.targets![0]!.observation.kind).toBe('unavailable');
    expect(await put(restarted, old, { resumed: true })).toMatchObject({
      kind: 'rejected',
      error: { code: 'DRAIN_EPOCH_STALE' },
    });
  });

  it('pins live/stopped records and durably retains the retry checkpoint after expiry', async () => {
    const { store, directory } = await opened();
    const initial = await reserved(store);
    expect(await store.expire(5000)).toMatchObject({ ok: true, value: 0 });
    const finish = await put(
      store,
      initial,
      {
        state: 'finished',
        admission: 'stopped',
        targets: [],
        decision: {
          kind: 'finish',
          version: 2,
          at: '2026-01-01T00:00:00.100Z',
        },
        lifecycleResolvedAt: 5000,
      },
      5000,
    );
    if (finish.kind !== 'committed') throw new Error('finish failed');
    expect(await store.expire(7000)).toMatchObject({ ok: true, value: 0 });
    expect(
      (
        await put(
          store,
          finish.commit.record,
          { admission: 'open', resumed: true },
          7000,
        )
      ).kind,
    ).toBe('committed');
    expect(await store.expire(7000)).toMatchObject({ ok: true, value: 1 });
    expect(store.snapshot().reservedBytes).toBe(0);
    await store.close();
    const restarted = await openDrainControlStore({
      directory,
      installationId: 'installation',
      bounds,
    });
    stores.push(restarted);
    expect(
      await restarted.recover({
        brokerInstance: 'other',
        retryTimestampFloor: 0,
      }),
    ).toMatchObject({ ok: true, value: { records: [], retryTimestamp: 7000 } });
  });

  it('rejects sparse or underfunded inputs before disk mutation and refuses wholly corrupt banks', async () => {
    const { store, directory } = await opened();
    expect(
      await store.reserve(candidate(), {
        ...drainRecordBudget(bounds),
        reservedStoreBytes: 1,
      }),
    ).toMatchObject({ kind: 'rejected', error: { code: 'CONTROL_CAPACITY' } });
    const initial = await reserved(store);
    expect(
      await put(store, initial, {
        targets: new Array(1),
        state: 'stopped',
        admission: 'stopped',
      }),
    ).toMatchObject({ kind: 'rejected' });
    await store.close();
    const names = await readdir(directory);
    for (const name of names) await writeFile(join(directory, name), 'corrupt');
    const before = await Promise.all(
      names.map((name) => readFile(join(directory, name))),
    );
    const restarted = await openDrainControlStore({
      directory,
      installationId: 'installation',
      bounds,
    });
    stores.push(restarted);
    expect(
      await restarted.recover({
        brokerInstance: 'other',
        retryTimestampFloor: 2000,
      }),
    ).toMatchObject({
      ok: false,
      error: { dimension: 'drain.storage.corrupt' },
    });
    expect(
      await Promise.all(names.map((name) => readFile(join(directory, name)))),
    ).toEqual(before);
  });
});

describe('drain store recovery failures', () => {
  it('closes every bank handle when recovery refuses a corrupt store', async () => {
    const directory = await mkdtemp(join(tmpdir(), 'drain-store-'));
    roots.push(directory);
    // Two empty banks are corrupt: recovery reads both, then refuses.
    await writeFile(join(directory, 'drain-control.v1.0'), Buffer.alloc(0));
    await writeFile(join(directory, 'drain-control.v1.1'), Buffer.alloc(0));
    const store = await openDrainControlStore({
      directory,
      installationId: 'installation',
      bounds,
    });
    expect(
      await store.recover({
        brokerInstance: 'broker',
        retryTimestampFloor: 1000,
      }),
    ).toMatchObject({
      ok: false,
      error: { dimension: 'drain.storage.corrupt' },
    });
    // Nothing owns this store after the refusal, so only a close releases the
    // banks. A handle left open here is otherwise closed by the GC finalizer,
    // which reports "A FileHandle object was closed during garbage collection".
    const held = (
      store as unknown as { handles: Array<{ close(): Promise<void> } | null> }
    ).handles;
    expect(held).toEqual([null, null]);
    expect(await store.close()).toMatchObject({ ok: true });
  });

  it('leaves no bank handle for the GC finalizer to close in a child process', async () => {
    const directory = await mkdtemp(join(tmpdir(), 'drain-gc-'));
    roots.push(directory);
    await writeFile(join(directory, 'drain-control.v1.0'), Buffer.alloc(0));
    await writeFile(join(directory, 'drain-control.v1.1'), Buffer.alloc(0));
    const script = join(directory, 'gc-probe.mjs');
    await writeFile(
      script,
      [
        'const { openDrainControlStore } = await import(process.argv[2]);',
        'const directory = process.argv[3];',
        'const bounds = JSON.parse(process.argv[4]);',
        'let store = await openDrainControlStore({',
        '  directory,',
        "  installationId: 'installation',",
        '  bounds,',
        '});',
        'const refused = await store.recover({',
        "  brokerInstance: 'broker',",
        '  retryTimestampFloor: 1000,',
        '});',
        "if (refused.ok) throw new Error('expected a refusal');",
        'store = null;',
        'globalThis.gc();',
        'await new Promise((resolve) => setTimeout(resolve, 250));',
        'globalThis.gc();',
        'await new Promise((resolve) => setTimeout(resolve, 100));',
        '',
      ].join('\n'),
    );
    const storeUrl = new URL('./drain-store.ts', import.meta.url).href;
    const child = spawnSync(
      process.execPath,
      [
        '--expose-gc',
        '--import',
        'tsx',
        script,
        storeUrl,
        directory,
        JSON.stringify(bounds),
      ],
      {
        cwd: fileURLToPath(new URL('../../..', import.meta.url)),
        encoding: 'utf8',
      },
    );
    expect(child.status).toBe(0);
    expect(child.stderr).not.toContain(
      'FileHandle object was closed during garbage collection',
    );
  });
});
