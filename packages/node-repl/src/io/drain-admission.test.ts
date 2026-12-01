/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, expect, it } from 'vitest';
import { DurableAdmissionService } from './admission.js';
import type { AdmissionCandidate, AdmissionRecord } from './admission-types.js';
import type {
  DrainAdmissionCoordinator,
  DrainBeginCandidate,
  DrainBounds,
  DrainControlRecord,
  DrainStoreCommit,
  DrainSubjectSource,
  DrainTarget,
} from './drain-contract.js';
import type { OperationStatus, Owner } from './types.js';

const now = 1_800_000_000_000;
const owner: Owner = {
  hostId: 'host',
  brokerInstance: 'broker',
  sessionId: 'session',
  generation: 2,
};
const bounds: DrainBounds = {
  maxRecords: 16,
  maxTargets: 8,
  maxRecordBytes: 65536,
  maxStoreBytes: 2_000_000,
  resultMaxBytes: 65536,
  errorMaxBytes: 65536,
  paginationMax: 4,
  requestRetentionMs: 86400000,
};
const services: DurableAdmissionService[] = [];
const directories: string[] = [];
afterEach(async () => {
  for (const service of services.splice(0)) await service.close();
  for (const directory of directories.splice(0))
    await rm(directory, { recursive: true, force: true });
});
const id = (n: number) => `r1.${now}.${n.toString(16).padStart(32, '0')}`;
async function setup(beforeSync?: () => Promise<void>) {
  const directory = await mkdtemp(join(tmpdir(), 'drain-admission-'));
  directories.push(directory);
  const service = await DurableAdmissionService.open({
    directory,
    capacity: {},
    now: () => now,
    monotonicNow: () => 0,
    beforeSync,
  });
  services.push(service);
  const coordinator = service.createDrainCoordinator({
    brokerInstance: 'broker',
    bounds,
  });
  expect(
    await coordinator.seedRecovery({ records: [], retryTimestamp: now }),
  ).toEqual({ ok: true, value: undefined });
  return { service, coordinator };
}
function operation(n: number): AdmissionCandidate {
  const status: OperationStatus = {
    version: 1,
    owner: { ...owner },
    workerIncarnation: null,
    operationId: `operation-${n}`,
    requestId: id(n),
    lifetime: 'session',
    state: 'starting',
    terminal: null,
    terminalCause: null,
    secondaryErrors: [],
    cleanupComplete: false,
    cleanupScope: null,
    cleanupCertainty: 'uncertain',
    outputComplete: false,
    cleanupPredicates: null,
    milestones: {
      processExitAt: null,
      treeExitAt: null,
      outputEofAt: { stdout: null, stderr: null },
    },
    streams: [],
    stages: [],
    startedAt: null,
    deadlineAt: new Date(now + 10000).toISOString(),
    expiresAt: null,
    heartbeatAt: new Date(now).toISOString(),
    resolved: {
      program: null,
      cwd: '',
      envBaselineId: 'env',
      engine: null,
      profile: null,
      interactive: null,
      backend: null,
      cleanupScope: null,
    },
    retainedRange: null,
    artifacts: [],
    nativeError: null,
  };
  return {
    requestId: id(n),
    kind: 'operation',
    canonicalHash: `sha256:${'a'.repeat(64)}`,
    owner: { ...owner },
    workerIncarnation: null,
    configVersion: 1,
    lookup: { lookupKind: 'operation', operation: status },
    reservations: {},
  };
}
function candidate(
  service: DurableAdmissionService,
  n: number,
): DrainBeginCandidate {
  return {
    identity: {
      installationId: service.installationId,
      brokerInstance: 'broker',
      epoch: `epoch-${n}`,
      drainId: `drain-${n}`,
      requestId: id(n),
    },
    canonicalHash: `sha256:${'b'.repeat(64)}`,
    requestIdTimestamp: now,
    input: { requestId: id(n), deadlineMs: 1000, onDeadline: 'abort' },
    anchor: {
      continuousMs: 0,
      at: new Date(now).toISOString(),
      retryTimestamp: now,
    },
    deadlineAt: new Date(now + 1000).toISOString(),
    deadlineContinuousMs: 1000,
  };
}
function commit(c: DrainBeginCandidate): DrainStoreCommit {
  return {
    retryTimestamp: now,
    record: {
      schemaVersion: 1,
      candidate: c,
      version: 1,
      budget: {
        targetCapacity: 8,
        recordMaxBytes: 65536,
        resultMaxBytes: 65536,
        reservedStoreBytes: 131072,
      },
      state: 'stopping',
      admission: 'open',
      decision: null,
      targets: null,
      resumed: false,
      lookupOnly: false,
      lifecycleResolvedAt: null,
    },
  };
}
async function reserve(
  service: DurableAdmissionService,
  coordinator: DrainAdmissionCoordinator,
  n: number,
) {
  const c = candidate(service, n);
  const claimed = await coordinator.claimBegin(c);
  if (claimed.kind !== 'claimed')
    throw new Error(`expected claim: ${claimed.kind}`);
  const reserved = commit(c);
  expect(
    await coordinator.settleBeginClaim(claimed.claim, {
      kind: 'committed',
      commit: reserved,
    }),
  ).toEqual({ ok: true, value: undefined });
  return reserved;
}
function target(n: number): DrainTarget {
  return {
    producer: 'managed',
    kind: 'spawn',
    operationId: `operation-${n}`,
    requestId: id(n),
    owner: { ...owner },
    workerIncarnation: null,
  };
}
function source(targets: DrainTarget[]): DrainSubjectSource {
  return {
    producer: 'managed',
    capture: () => targets,
    cancelCaptured: async () => {
      throw new Error('admission must never cancel');
    },
    observeCaptured: (t) => ({
      kind: 'unavailable',
      target: t,
      reason: 'proof-unavailable',
    }),
  };
}
async function publish(
  coordinator: DrainAdmissionCoordinator,
  prior: DrainStoreCommit,
  changes: Partial<DrainControlRecord>,
) {
  const next = {
    retryTimestamp: now,
    record: { ...prior.record, ...changes, version: prior.record.version + 1 },
  };
  expect(await coordinator.publish(next)).toEqual({
    ok: true,
    value: undefined,
  });
  return next;
}

it('serializes dedicated identity claims against ordinary admissions before any control write', async () => {
  const { service, coordinator } = await setup();
  const c = candidate(service, 1);
  const claim = await coordinator.claimBegin(c);
  if (claim.kind !== 'claimed') throw new Error('missing claim');
  expect(await service.admitOrResolve(operation(1))).toMatchObject({
    kind: 'rejected',
    error: { code: 'REQUEST_CONFLICT' },
  });
  expect(await coordinator.claimBegin(c)).toMatchObject({
    kind: 'pending',
    identity: c.identity,
  });
  expect((await service.recover()).records).toHaveLength(0);
  expect(
    await coordinator.settleBeginClaim(claim.claim, {
      kind: 'rejected',
      error: {
        code: 'CONTROL_CAPACITY',
        phase: 'admission',
        message: 'full',
        retryable: false,
        certainty: 'proved',
        retained: null,
      },
    }),
  ).toMatchObject({ ok: true });
  expect(await service.admitOrResolve(operation(1))).toMatchObject({
    kind: 'committed',
  });
});

it('rejects a drain identity already durably owned by ordinary work', async () => {
  const { service, coordinator } = await setup();
  expect(await service.admitOrResolve(operation(1))).toMatchObject({
    kind: 'committed',
  });
  expect(await coordinator.claimBegin(candidate(service, 1))).toMatchObject({
    kind: 'rejected',
    error: { code: 'REQUEST_CONFLICT' },
  });
  expect(coordinator.snapshot().stopped).toBe(false);
});

it('waits for an earlier ordinary commit before capturing, then refuses only new admissions', async () => {
  let release!: () => void;
  let entered!: () => void;
  const gate = new Promise<void>((r) => {
    release = r;
  });
  const arrival = new Promise<void>((r) => {
    entered = r;
  });
  let hold = false;
  const { service, coordinator } = await setup(async () => {
    if (hold) {
      entered();
      await gate;
    }
  });
  const reserved = await reserve(service, coordinator, 2);
  hold = true;
  const admitted = service.admitOrResolve(operation(1));
  await arrival;
  let captured = false;
  const ownerSource = source([target(1)]);
  const freezing = coordinator.stopAndFreeze(reserved, [
    {
      ...ownerSource,
      capture: () => {
        captured = true;
        return ownerSource.capture();
      },
    },
  ]);
  await Promise.resolve();
  expect(captured).toBe(false);
  release();
  const first = await admitted;
  if (first.kind !== 'committed') throw new Error('not admitted');
  expect(await freezing).toMatchObject({
    ok: true,
    value: { targets: [target(1)] },
  });
  expect(await service.admitOrResolve(operation(3))).toMatchObject({
    kind: 'rejected',
    error: {
      code: 'CAPACITY_EXCEEDED',
      dimension: 'drain',
      scope: 'global',
      retryable: true,
    },
  });
  expect(await service.admitOrResolve(operation(1))).toMatchObject({
    kind: 'retained',
  });
  expect(
    await service.transition(
      { requestId: id(1), owner, workerIncarnation: null, version: 1 },
      {
        kind: 'dispatch',
        startToken: first.startToken,
        lookup: first.record.lookup,
      },
    ),
  ).toMatchObject({ kind: 'committed' });
});

it('refuses fresh work with the drain hint and reopens only after an abort release', async () => {
  const { service, coordinator } = await setup();
  const reserved = await reserve(service, coordinator, 5);
  expect(
    await coordinator.stopAndFreeze(reserved, [source([target(5)])]),
  ).toMatchObject({ ok: true });
  expect(await service.admitOrResolve(operation(6))).toMatchObject({
    kind: 'rejected',
    error: {
      code: 'CAPACITY_EXCEEDED',
      dimension: 'drain',
      scope: 'global',
      retryable: true,
      retryAfterMs: 250,
      drainId: 'drain-5',
    },
  });
  expect(await service.admitOrResolve(operation(5))).toMatchObject({
    kind: 'rejected',
    error: { code: 'REQUEST_CONFLICT' },
  });
  const aborted = await publish(coordinator, reserved, {
    decision: {
      kind: 'abort',
      version: reserved.record.version + 1,
      at: new Date(now).toISOString(),
    },
    state: 'aborted',
    admission: 'open',
    lifecycleResolvedAt: now,
  });
  expect(await coordinator.releaseLatch(aborted)).toEqual({
    ok: true,
    value: undefined,
  });
  expect(await service.admitOrResolve(operation(7))).toMatchObject({
    kind: 'committed',
  });
});

it('captures provisional old-generation owners, bounds the inventory and never mutates source objects', async () => {
  const { service, coordinator } = await setup();
  const reserved = await reserve(service, coordinator, 4);
  const old = { ...target(1), owner: { ...owner, generation: 1 } };
  const result = await coordinator.stopAndFreeze(reserved, [source([old])]);
  expect(result).toMatchObject({ ok: true, value: { targets: [old] } });
  old.owner.generation = 999;
  expect(await coordinator.stopAndFreeze(reserved, [source([])])).toMatchObject(
    { ok: true, value: { targets: [{ owner: { generation: 1 } }] } },
  );
});

it('refuses an unfunded or missing owning inventory before installing the latch', async () => {
  const { service, coordinator } = await setup();
  const reserved = await reserve(service, coordinator, 4);
  expect(
    await coordinator.stopAndFreeze(reserved, [
      source(Array.from({ length: 9 }, (_, n) => target(n + 10))),
    ]),
  ).toMatchObject({ ok: false, error: { code: 'CONTROL_CAPACITY' } });
  expect(coordinator.snapshot().stopped).toBe(false);
  expect(await service.admitOrResolve(operation(1))).toMatchObject({
    kind: 'committed',
  });
  expect(await coordinator.stopAndFreeze(reserved, [source([])])).toMatchObject(
    { ok: false, error: { code: 'INTERNAL' } },
  );
  expect(coordinator.snapshot().stopped).toBe(false);
});

it('does not let an old abort reopen a newer stopped epoch', async () => {
  const { service, coordinator } = await setup();
  const first = await reserve(service, coordinator, 1);
  expect((await coordinator.stopAndFreeze(first, [source([])])).ok).toBe(true);
  const aborted = await publish(coordinator, first, {
    decision: { kind: 'abort', version: 2, at: new Date(now).toISOString() },
    state: 'aborted',
  });
  expect((await coordinator.releaseLatch(aborted)).ok).toBe(true);
  const second = await reserve(service, coordinator, 2);
  expect((await coordinator.stopAndFreeze(second, [source([])])).ok).toBe(true);
  expect(await coordinator.releaseLatch(aborted)).toMatchObject({
    ok: false,
    error: { code: 'DRAIN_EPOCH_STALE' },
  });
  expect(coordinator.snapshot()).toMatchObject({
    stopped: true,
    identity: { drainId: 'drain-2' },
  });
});

it('keeps a newer pending claim owned and a definite capacity refusal preserves the prior epoch', async () => {
  const { service, coordinator } = await setup();
  const first = await reserve(service, coordinator, 1);
  expect((await coordinator.stopAndFreeze(first, [source([])])).ok).toBe(true);
  const aborted = await publish(coordinator, first, {
    decision: { kind: 'abort', version: 2, at: new Date(now).toISOString() },
    state: 'aborted',
  });
  expect((await coordinator.releaseLatch(aborted)).ok).toBe(true);
  const next = await coordinator.claimBegin(candidate(service, 2));
  if (next.kind !== 'claimed') throw new Error('missing next claim');
  expect(await coordinator.releaseLatch(aborted)).toMatchObject({
    ok: false,
    error: { code: 'DRAIN_EPOCH_STALE' },
  });
  expect(await coordinator.claimBegin(candidate(service, 3))).toMatchObject({
    kind: 'rejected',
    error: { code: 'DRAIN_ALREADY_ACTIVE', drainId: 'drain-2' },
  });
  expect(
    (
      await coordinator.settleBeginClaim(next.claim, {
        kind: 'rejected',
        error: {
          code: 'CONTROL_CAPACITY',
          phase: 'admission',
          message: 'full',
          retryable: false,
          certainty: 'proved',
          retained: null,
        },
      })
    ).ok,
  ).toBe(true);
  expect((await coordinator.releaseLatch(aborted)).ok).toBe(true);
  expect(coordinator.snapshot()).toMatchObject({
    stopped: false,
    latestEpoch: { drainId: 'drain-1' },
  });
});

it('requires exact resolved cleanup before a cancel-resume clears the latch', async () => {
  const { service, coordinator } = await setup();
  const first = await reserve(service, coordinator, 2);
  expect(
    (await coordinator.stopAndFreeze(first, [source([target(1)])])).ok,
  ).toBe(true);
  const cancelled = await publish(coordinator, first, {
    decision: { kind: 'cancel', version: 2, at: new Date(now).toISOString() },
    state: 'cancelling',
    resumed: true,
    targets: [
      {
        target: target(1),
        cancellationRequested: true,
        observation: {
          kind: 'unavailable',
          target: target(1),
          reason: 'proof-unavailable',
        },
      },
    ],
  });
  expect(await coordinator.releaseLatch(cancelled)).toMatchObject({
    ok: false,
    error: { code: 'DRAIN_NOT_QUIESCENT' },
  });
  const resolved = await publish(coordinator, cancelled, {
    state: 'finished',
    targets: [
      {
        target: target(1),
        cancellationRequested: true,
        observation: {
          kind: 'observed',
          target: target(1),
          state: 'draining',
          terminal: 'cancelled',
          lifecycleResolved: true,
          cleanup: { complete: true, certainty: 'proved', scope: 'job' },
        },
      },
    ],
  });
  expect((await coordinator.releaseLatch(resolved)).ok).toBe(true);
  expect(coordinator.snapshot().stopped).toBe(false);
});

it('recovery seeds the shared retry clock and namespace without restoring the old latch', async () => {
  const { service } = await setup();
  const directory = await mkdtemp(join(tmpdir(), 'drain-admission-recovery-'));
  directories.push(directory);
  let elapsed = 0;
  const recovered = await DurableAdmissionService.open({
    directory,
    capacity: {},
    now: () => now,
    monotonicNow: () => elapsed,
  });
  services.push(recovered);
  const coordinator = recovered.createDrainCoordinator({
    brokerInstance: 'broker',
    bounds,
  });
  const saved = commit(candidate(recovered, 1)).record;
  const old = {
    ...saved,
    candidate: {
      ...saved.candidate,
      identity: { ...saved.candidate.identity, brokerInstance: 'old-broker' },
    },
    lookupOnly: true,
    state: 'reconciled' as const,
  };
  expect(
    await coordinator.seedRecovery({
      records: [old],
      retryTimestamp: now + 100,
    }),
  ).toMatchObject({ ok: true });
  expect(recovered.retryTimestamp()).toBe(now + 100);
  elapsed = 10;
  expect(recovered.retryTimestamp()).toBe(now + 110);
  expect(coordinator.snapshot().stopped).toBe(false);
  expect(await recovered.admitOrResolve(operation(1))).toMatchObject({
    kind: 'rejected',
    error: { code: 'REQUEST_CONFLICT' },
  });
  expect(await coordinator.claimBegin(candidate(recovered, 1))).toMatchObject({
    kind: 'retained',
    record: { lookupOnly: true },
  });
  expect((await service.recover()).records).toEqual([] as AdmissionRecord[]);
});
