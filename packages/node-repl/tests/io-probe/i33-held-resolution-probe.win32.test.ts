/**
 * I33 held-resolution integration probe (excluded; no product code).
 *
 * Verifies the launch-continuation guard after awaited preparation steps:
 *  - cancel while `planCmdFile` awaits resolution must stop before the claim;
 *  - a deadline that elapses during resolution (by injected native clock, while
 *    the performance-clock planner budget stays live) must stop before the claim
 *    and never spawn.
 *
 * `resolveExecutable` is replaced with a pass-through gate, so the real
 * `cmd-runtime` and broker code run and only the await is held.
 */

import { mkdtemp, mkdir, rm, writeFile } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';

import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import type {
  AdmissionCandidate,
  AdmissionDecision,
  AdmissionEvent,
  AdmissionRecord,
  AdmissionService,
  AdmissionSnapshot,
  RecordExpectation,
  TransitionDecision,
} from '../../src/io/admission-types.js';
import { openOutputStore } from '../../src/io/output/store.js';
import type {
  OutputReservation,
  OutputStore,
} from '../../src/io/output-contract.js';
import { ArtifactQuota } from '../../src/io/artifacts/quota.js';
import { createDefaultLimits } from '../../src/io/limits.js';
import { ManagedOperationBroker } from '../../src/io/operations.js';
import type {
  OperationLease,
  OperationRegistry,
} from '../../src/io/operations.js';
import type {
  CleanupFacts,
  LaunchClaim,
  ProcessBackend,
  ProcessStreamAllocation,
  SpawnInput,
  StdinFenceOutcome,
  WriteOutcome,
} from '../../src/io/process-contract.js';
import type {
  Owner,
  SessionDescriptor,
  StreamRef,
} from '../../src/io/types.js';
import { withSessionHandle } from '../../src/sessions/handles.js';

const control = vi.hoisted(() => ({
  entered: 0,
  gate: null as Promise<void> | null,
}));

vi.mock('../../src/io/executable.js', async (importOriginal) => {
  const actual =
    await importOriginal<typeof import('../../src/io/executable.js')>();
  return {
    ...actual,
    resolveExecutable: async (
      input: Parameters<typeof actual.resolveExecutable>[0],
    ) => {
      control.entered += 1;
      if (control.gate !== null) await control.gate;
      return actual.resolveExecutable(input);
    },
  };
});

const owner: Owner = {
  hostId: 'held-host',
  brokerInstance: 'held-broker',
  sessionId: 's-11111111-1111-1111-1111-111111111111',
  generation: 1,
};
const limits = createDefaultLimits();
const directories: string[] = [];
const provedFacts: CleanupFacts = {
  scope: 'job',
  complete: true,
  certainty: 'proved',
  pending: [],
};

const emit = (event: string, fields: Record<string, unknown> = {}) =>
  process.stdout.write(JSON.stringify({ event, ...fields }) + '\n');

beforeEach(() => {
  control.entered = 0;
  control.gate = null;
});

afterEach(async () => {
  control.gate = null;
  vi.restoreAllMocks();
  for (const directory of directories.splice(0)) {
    await rm(directory, { recursive: true, force: true }).catch(
      () => undefined,
    );
  }
});

function descriptor(): SessionDescriptor {
  return withSessionHandle({
    hostId: owner.hostId,
    brokerInstance: owner.brokerInstance,
    sessionId: owner.sessionId,
    generation: owner.generation,
    label: null,
    cwd: process.cwd(),
    envBaselineId: 'env',
    configVersion: 1,
    state: 'open',
    backend: {
      broker: { kind: 'typescript', version: 'test' },
      kernel: { kind: 'node-persistent', nodeVersion: 'v22' },
      native: {
        kind: 'node-reference',
        version: 'test',
        workerIncarnation: 'w1',
        cleanupScope: 'job',
      },
    },
    capabilities: {
      features: {} as SessionDescriptor['capabilities']['features'],
    },
    limits,
    activeJobs: 0,
    usage: { rssBytes: null, cpuMs: null, openHandles: null },
    protocolVersion: '1.0',
    createdAt: '2026-01-01T00:00:00.000Z',
    lastActivityAt: '2026-01-01T00:00:00.000Z',
    expiresAt: '2026-01-01T01:00:00.000Z',
  });
}

const sessionHandle = descriptor().handle;

function stream(
  direction: 'in' | 'out',
  streamNumber: number,
  operationId: string,
): StreamRef {
  return {
    owner,
    workerIncarnation: 'w1',
    operationId,
    endpointId: null,
    streamNumber,
    kind:
      direction === 'in'
        ? 'process-stdin'
        : streamNumber === 1
          ? 'process-stdout'
          : 'process-stderr',
    direction,
    media: 'bytes',
    halfClose: 'supported',
    finalOffset: null,
  };
}

function record(input: {
  requestId: string;
  version: number;
  phase: AdmissionRecord['phase'];
  lookup: AdmissionCandidate['lookup'];
}): AdmissionRecord {
  return {
    requestId: input.requestId,
    kind: 'operation',
    canonicalHash: 'hash',
    owner,
    workerIncarnation: 'w1',
    configVersion: 1,
    lookup: input.lookup,
    reservations: {},
    version: input.version,
    phase: input.phase,
    requestIdTimestamp: 1_000,
    admittedAt: 1_000,
    lifecycleResolvedAt: null,
    reservationsReleased: false,
  };
}

class FakeAdmission implements AdmissionService {
  readonly installationId = 'installation';
  readonly records = new Map<string, AdmissionRecord>();
  readonly transitions: string[] = [];

  retryTimestamp(): number {
    return 1_000;
  }

  async admitOrResolve(
    candidate: AdmissionCandidate,
  ): Promise<AdmissionDecision> {
    const admitted = record({
      requestId: candidate.requestId,
      version: 1,
      phase: 'admitted',
      lookup: candidate.lookup,
    });
    const stored = { ...admitted, canonicalHash: candidate.canonicalHash };
    this.records.set(candidate.requestId, stored);
    return { kind: 'committed', record: stored, startToken: 'token' };
  }

  async lookup(id: string): Promise<AdmissionRecord | null> {
    return this.records.get(id) ?? null;
  }

  async transition(
    expected: RecordExpectation,
    event: AdmissionEvent,
  ): Promise<TransitionDecision> {
    this.transitions.push(event.kind);
    const current = this.records.get(expected.requestId);
    if (current === undefined || current.version !== expected.version) {
      return {
        kind: 'rejected',
        error: {
          code: 'REQUEST_CONFLICT',
          phase: 'admission',
          message: 'version mismatch',
          retryable: false,
        },
      };
    }
    const next: AdmissionRecord = {
      ...current,
      version: current.version + 1,
      lookup: event.lookup,
      phase:
        event.kind === 'dispatch'
          ? 'started'
          : event.kind === 'terminal'
            ? 'terminal'
            : event.kind === 'lost'
              ? 'lost'
              : current.phase,
      lifecycleResolvedAt:
        event.kind === 'resolve'
          ? this.retryTimestamp()
          : current.lifecycleResolvedAt,
      reservationsReleased:
        event.kind === 'resolve' ? true : current.reservationsReleased,
    };
    this.records.set(expected.requestId, next);
    return { kind: 'committed', record: next };
  }

  async recover(): Promise<AdmissionSnapshot> {
    return { retryTimestamp: 1_000, records: [], reservations: {} };
  }

  async expire(): Promise<number> {
    return 0;
  }

  async close(): Promise<void> {
    return undefined;
  }
}

class FakeLease implements OperationLease {
  readonly operationId: string;
  readonly requestId: string;
  readonly capture: OperationLease['capture'];
  readonly signal: AbortSignal;
  admitted = false;
  dispatched = false;
  resolved = 0;
  private controller = new AbortController();
  private localRecord: AdmissionRecord | null = null;

  constructor(
    private readonly admission: FakeAdmission,
    operationId: string,
    requestIdValue: string,
    capture: OperationLease['capture'],
  ) {
    this.operationId = operationId;
    this.requestId = requestIdValue;
    this.capture = capture;
    this.signal = controllerSignal(this.controller);
  }

  async admit(candidate: {
    canonicalHash: string;
    workerIncarnation: string | null;
    lookup: AdmissionCandidate['lookup'];
  }): Promise<AdmissionDecision> {
    if (this.controller.signal.aborted) {
      return {
        kind: 'rejected',
        error: {
          code: 'SESSION_RESET',
          phase: 'admission',
          message: 'the launch claim is revoked',
          retryable: false,
        },
      };
    }
    const decision = await this.admission.admitOrResolve({
      ...candidate,
      requestId: this.requestId,
      kind: 'operation',
      owner: { ...owner },
      configVersion: 1,
      reservations: {
        'operations.activeGlobal': 1,
        'processes.global': 1,
        'streams.global': 2,
      },
    } as AdmissionCandidate);
    if (decision.kind === 'committed') {
      this.admitted = true;
      this.localRecord = decision.record;
    }
    return decision;
  }

  async dispatch(
    lookup: AdmissionCandidate['lookup'],
  ): Promise<TransitionDecision> {
    if (this.localRecord === null) {
      throw new Error('dispatch requires admission');
    }
    if (this.controller.signal.aborted) {
      return {
        kind: 'rejected',
        error: {
          code: 'SESSION_RESET',
          phase: 'admission',
          message: 'the launch claim is revoked',
          retryable: false,
        },
      };
    }
    const decision = await this.admission.transition(
      {
        requestId: this.requestId,
        version: this.localRecord.version,
        owner: this.localRecord.owner,
        workerIncarnation: this.localRecord.workerIncarnation,
      },
      { kind: 'dispatch', startToken: 'token', lookup },
    );
    if (decision.kind === 'committed') {
      this.localRecord = decision.record;
      this.dispatched = true;
    }
    return decision;
  }

  assertLaunchable(): void {
    if (!this.dispatched || this.controller.signal.aborted) {
      throw {
        code: 'SESSION_RESET',
        phase: 'launch',
        message: 'not dispatchable',
        retryable: false,
      };
    }
  }

  releaseAdmission(): void {
    return undefined;
  }

  rollbackUnsubmitted(): void {
    return undefined;
  }

  releaseAfterResolution(): void {
    this.resolved += 1;
  }

  revoke(): void {
    this.controller.abort();
  }
}

function controllerSignal(controller: AbortController): AbortSignal {
  return controller.signal;
}

class FakeRegistry implements OperationRegistry {
  readonly leases: FakeLease[] = [];
  cwd = process.cwd();
  env: Record<string, string> = { PATH: process.env['PATH'] ?? '' };

  constructor(private readonly admission: FakeAdmission) {}

  captureManagedConfiguration() {
    return {
      ok: true as const,
      result: { owner, configVersion: 1, cwd: this.cwd, env: this.env, limits },
    };
  }

  describe(): SessionDescriptor | null {
    return descriptor();
  }

  async acquireManagedOperation(
    _handle: string,
    operationId: string,
    requestIdValue: string,
  ): Promise<{ ok: true; result: OperationLease }> {
    const lease = new FakeLease(this.admission, operationId, requestIdValue, {
      owner,
      configVersion: 1,
      cwd: this.cwd,
      env: this.env,
      limits,
    });
    this.leases.push(lease);
    return { ok: true, result: lease };
  }
}

class FakeBackend implements ProcessBackend {
  spawnInput: SpawnInput | null = null;
  spawnCalls = 0;
  /** Native clock sampled at the moment spawn was entered. */
  spawnNow: number | null = null;
  claimCalls = 0;
  allocateCalls = 0;
  cancelCalls = 0;
  releaseCalls = 0;
  /** Injected native clock; the fixture advances it explicitly. */
  nativeNow = Date.now();

  capabilities() {
    return {
      byteSpawn: true,
      rawCommandLine: true,
      ownership: 'job' as const,
      clock: { kind: 'monotonic' as const, suspendAware: true },
      deadlineEnforcedNatively: true,
      detail: null,
    };
  }

  async resolveProgram(): Promise<{ path: string; error: null }> {
    return { path: process.execPath, error: null };
  }

  claim(
    _owner: Owner,
    operationId: string,
    requestIdValue: string,
  ): LaunchClaim {
    this.claimCalls += 1;
    const controller = new AbortController();
    return {
      operationId,
      requestId: requestIdValue,
      signal: controller.signal,
      get revoked() {
        return controller.signal.aborted;
      },
      revoke: () => controller.abort(),
    };
  }

  async allocateStreams(claim: LaunchClaim): Promise<ProcessStreamAllocation> {
    this.allocateCalls += 1;
    return {
      workerIncarnation: 'w1',
      stdin: null,
      stdout: stream('out', 1, claim.operationId),
      stderr: stream('out', 2, claim.operationId),
      outputCredit: {
        stdout: { producerBufferedBytes: 8_192, maxBatchBytes: 65_536 },
        stderr: { producerBufferedBytes: 8_192, maxBatchBytes: 65_536 },
      },
    };
  }

  async spawn(input: SpawnInput): Promise<void> {
    this.spawnCalls += 1;
    this.spawnNow = this.nativeNow;
    this.spawnInput = input;
  }

  async write(): Promise<WriteOutcome> {
    throw new Error('not used');
  }

  async closeStdin(input: { finalOffset: number }): Promise<StdinFenceOutcome> {
    return {
      kind: 'accepted',
      fence: 'queued',
      finalOffset: input.finalOffset,
    };
  }

  async cancel(): Promise<void> {
    this.cancelCalls += 1;
  }

  async extendDeadline(_claim: LaunchClaim, nativeDeadlineMs: number) {
    return { accepted: true, nativeDeadlineMs };
  }

  async cleanup(): Promise<CleanupFacts> {
    return provedFacts;
  }

  async release(): Promise<CleanupFacts> {
    this.releaseCalls += 1;
    return provedFacts;
  }

  clock() {
    return {
      capability: { kind: 'monotonic' as const, suspendAware: true },
      nowMs: () => this.nativeNow,
    };
  }
}

function countingOutput(store: OutputStore): {
  store: OutputStore;
  prepareCalls: () => number;
} {
  let prepared = 0;
  const wrap = (reservation: OutputReservation): OutputReservation => ({
    captures: reservation.captures,
    settleAdmission: (decision) => reservation.settleAdmission(decision),
    rollbackUnsubmitted: () => reservation.rollbackUnsubmitted(),
    openSinks: (dispatch, signal) => reservation.openSinks(dispatch, signal),
    releaseAfterResolution: (record) =>
      reservation.releaseAfterResolution(record),
    closeSinks: () => reservation.closeSinks(),
  });
  return {
    store: {
      prepare: (captures) => {
        prepared += 1;
        const result = store.prepare(captures);
        return result.ok ? { ok: true, value: wrap(result.value) } : result;
      },
      read: (request) => store.read(request),
      preview: (request) => store.preview(request),
      artifact: (receipt) => store.artifact(receipt),
      readArtifact: (request) => store.readArtifact(request),
      listArtifacts: (request) => store.listArtifacts(request),
      exportArtifact: (request) => store.exportArtifact(request),
      releaseArtifact: (receipt) => store.releaseArtifact(receipt),
      expireArtifacts: () => store.expireArtifacts(),
      expireCaptures: () => store.expireCaptures(),
      close: () => store.close(),
    },
    prepareCalls: () => prepared,
  };
}

interface Harness {
  broker: ManagedOperationBroker;
  registry: FakeRegistry;
  backend: FakeBackend;
  admission: FakeAdmission;
  prepareCalls: () => number;
  output: OutputStore;
  anchor: number;
}

async function harness(): Promise<Harness> {
  const root = await mkdtemp(path.join(os.tmpdir(), 'i33-held-'));
  directories.push(root);
  const bin = path.join(root, 'bin');
  await mkdir(bin);
  await writeFile(path.join(bin, 'cmd.exe'), 'fixture; never executed');
  await writeFile(path.join(root, 'tool.cmd'), 'fixture; never executed');
  const admission = new FakeAdmission();
  const quota = new ArtifactQuota({
    installationBytes: limits.artifacts.perInstallationBytes,
    operationBytes: limits.artifacts.perOperationBytes,
  });
  const real = await openOutputStore({
    artifactQuota: quota,
    directory: path.join(root, 'output'),
    installationId: 'installation',
    hostId: owner.hostId,
    brokerInstance: owner.brokerInstance,
    limits,
    retryTimestamp: () => 1_000,
    backend: 'node-reference',
    version: 'test',
  });
  const counted = countingOutput(real);
  const registry = new FakeRegistry(admission);
  registry.cwd = root;
  registry.env = { Path: bin, ComSpec: path.join(bin, 'cmd.exe') };
  const backend = new FakeBackend();
  const broker = new ManagedOperationBroker({
    registry,
    admission,
    output: counted.store,
    backend,
  });
  return {
    broker,
    registry,
    backend,
    admission,
    prepareCalls: counted.prepareCalls,
    output: counted.store,
    anchor: backend.nativeNow,
  };
}

type EntryView = Record<string, unknown>;

function entryView(
  broker: ManagedOperationBroker,
  operationId: string,
): EntryView | null {
  const entries = (broker as unknown as { entries: Map<string, EntryView> })
    .entries;
  const entry = entries.get(operationId);
  if (entry === undefined) return null;
  const keys = [
    'state',
    'terminal',
    'finalized',
    'nativeDeadlineMs',
    'cancelRequested',
    'prepError',
  ];
  return Object.fromEntries(keys.map((key) => [key, entry[key]]));
}

function terminal(
  broker: ManagedOperationBroker,
  operationId: string,
): unknown {
  const result = broker.status({
    session: sessionHandle,
    operation: operationId,
  });
  return result.ok ? result.value.terminal : null;
}

function deferred(): { promise: Promise<void>; open: () => void } {
  let open: () => void = () => undefined;
  const promise = new Promise<void>((resolve) => {
    open = resolve;
  });
  return { promise, open };
}

async function waitUntil(
  predicate: () => boolean,
  timeoutMs = 4_000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error('condition was not met in time');
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

describe('held cmd-file resolution ordering', () => {
  it('cancel while resolution awaits stops before the claim', async () => {
    const value = await harness();
    const requestId = `r1.${Date.now()}.${'f'.repeat(32)}`;
    const gate = deferred();
    control.gate = gate.promise;
    const run = await value.broker.run({
      session: sessionHandle,
      requestId,
      spec: { kind: 'cmd-file', path: 'tool.cmd', deadlineMs: 60_000 } as never,
      waitMs: 5,
    });
    if (!run.ok) throw run.error;
    const operationId = run.value.operation.operationId;
    await waitUntil(() => control.entered > 0);
    await value.broker.cancel({
      session: sessionHandle,
      operation: operationId,
    });
    gate.open();
    await waitUntil(
      () => entryView(value.broker, operationId)?.['finalized'] === true,
      6_000,
    );
    const entry = entryView(value.broker, operationId);
    const lease = value.registry.leases[0];
    const observed = {
      claimCalls: value.backend.claimCalls,
      allocateCalls: value.backend.allocateCalls,
      prepareCalls: value.prepareCalls(),
      admitted: lease?.admitted ?? null,
      dispatched: lease?.dispatched ?? null,
      terminal: terminal(value.broker, operationId),
      finalized: entry?.['finalized'] ?? null,
      prepError: entry?.['prepError'] ?? null,
    };
    emit('cancel-during-resolution', observed);

    expect(observed.claimCalls).toBe(0);
    expect(observed.allocateCalls).toBe(0);
    expect(observed.prepareCalls).toBe(0);
    expect(observed.admitted).toBe(false);
    expect(observed.dispatched).toBe(false);
    expect(observed.terminal).toBe('cancelled');

    const disposed = await value.broker.dispose();
    emit('cancel-during-resolution-dispose', {
      pending: disposed.pending,
      releaseCalls: value.backend.releaseCalls,
    });
    await value.output.close();
  });

  it('a deadline that elapses during resolution stops before the claim', async () => {
    const value = await harness();
    const requestId = `r1.${Date.now()}.${'a'.repeat(32)}`;
    const gate = deferred();
    control.gate = gate.promise;
    const run = await value.broker.run({
      session: sessionHandle,
      requestId,
      spec: { kind: 'cmd-file', path: 'tool.cmd', deadlineMs: 5_000 } as never,
      waitMs: 5,
    });
    if (!run.ok) throw run.error;
    const operationId = run.value.operation.operationId;
    // Hold the real resolver, then advance only the injected native clock past
    // the originally sampled anchor. The performance-clock planner budget
    // stays live because the hold is short.
    await waitUntil(() => control.entered > 0);
    const entryBefore = entryView(value.broker, operationId);
    value.backend.nativeNow = value.anchor + 10_000;
    gate.open();
    await waitUntil(
      () => entryView(value.broker, operationId)?.['finalized'] === true,
      6_000,
    );
    const entry = entryView(value.broker, operationId);
    const lease = value.registry.leases[0];
    const observed = {
      anchor: value.anchor,
      nativeDeadlineMs: entryBefore?.['nativeDeadlineMs'] ?? null,
      nativeNowAtRelease: value.backend.nativeNow,
      claimCalls: value.backend.claimCalls,
      allocateCalls: value.backend.allocateCalls,
      prepareCalls: value.prepareCalls(),
      admitted: lease?.admitted ?? null,
      dispatched: lease?.dispatched ?? null,
      spawnCalls: value.backend.spawnCalls,
      nowAtSpawn: value.backend.spawnNow,
      terminal: terminal(value.broker, operationId),
      prepError: entry?.['prepError'] ?? null,
      finalized: entry?.['finalized'] ?? null,
    };
    emit('deadline-during-resolution', observed);

    expect(observed.claimCalls).toBe(0);
    expect(observed.allocateCalls).toBe(0);
    expect(observed.prepareCalls).toBe(0);
    expect(observed.admitted).toBe(false);
    expect(observed.dispatched).toBe(false);
    expect(observed.spawnCalls).toBe(0);
    expect(observed.terminal).toBe('timed_out');
    expect(observed.prepError).toMatchObject({ code: 'DEADLINE_EXPIRED' });

    const disposed = await value.broker.dispose();
    emit('deadline-during-resolution-dispose', {
      pending: disposed.pending,
      releaseCalls: value.backend.releaseCalls,
    });
    await value.output.close();
  });

  it('control: without the continuation guard the same hold spawns past the deadline', async () => {
    const value = await harness();
    const requestId = `r1.${Date.now()}.${'c'.repeat(32)}`;
    const prototype = ManagedOperationBroker.prototype as unknown as {
      checkLaunchContinuation: () => boolean;
    };
    expect(typeof prototype.checkLaunchContinuation).toBe('function');
    vi.spyOn(prototype, 'checkLaunchContinuation').mockReturnValue(true);
    const gate = deferred();
    control.gate = gate.promise;
    const run = await value.broker.run({
      session: sessionHandle,
      requestId,
      spec: { kind: 'cmd-file', path: 'tool.cmd', deadlineMs: 5_000 } as never,
      waitMs: 5,
    });
    if (!run.ok) throw run.error;
    const operationId = run.value.operation.operationId;
    await waitUntil(() => control.entered > 0);
    const entryBefore = entryView(value.broker, operationId);
    value.backend.nativeNow = value.anchor + 10_000;
    gate.open();
    await waitUntil(() => value.backend.spawnCalls > 0, 6_000);
    const nativeDeadlineMs = entryBefore?.['nativeDeadlineMs'];
    const observed = {
      anchor: value.anchor,
      nativeDeadlineMs,
      admitted: value.registry.leases[0]?.admitted ?? null,
      dispatched: value.registry.leases[0]?.dispatched ?? null,
      spawnCalls: value.backend.spawnCalls,
      nowAtSpawn: value.backend.spawnNow,
      expiredAtSpawn:
        typeof nativeDeadlineMs === 'number' &&
        value.backend.spawnNow !== null &&
        value.backend.spawnNow >= nativeDeadlineMs,
    };
    emit('deadline-without-guard', observed);
    expect(observed.admitted).toBe(true);
    expect(observed.dispatched).toBe(true);
    expect(observed.spawnCalls).toBe(1);
    expect(observed.expiredAtSpawn).toBe(true);

    const input = value.backend.spawnInput;
    if (input !== null) {
      input.onProducerEnd('stdout', { kind: 'eof', finalOffset: 0 });
      input.onProducerEnd('stderr', { kind: 'eof', finalOffset: 0 });
      input.onExit({
        exitCode: 0,
        signal: null,
        atNativeMs: value.backend.nativeNow,
        certainty: 'proved',
      });
      input.onCleanup(provedFacts);
    }
    const disposed = await value.broker.dispose();
    emit('deadline-without-guard-dispose', {
      pending: disposed.pending,
      releaseCalls: value.backend.releaseCalls,
    });
    await value.output.close();
  });
});
