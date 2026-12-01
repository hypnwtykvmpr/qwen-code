/**
 * F1 verification probes (round 3): real durable admission + real managed
 * lease. Scratch file under git-ignored tests/io. It replaces the fake-CAS
 * fixture from round 2 for the F1 window and names the refused predicate.
 */
import { randomBytes } from 'node:crypto';

import { withSessionHandle } from '../../src/sessions/handles.js';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';

import { afterEach, beforeEach, describe, it, expect } from 'vitest';

import { DurableAdmissionService } from '../../src/io/admission.js';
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
import { createDefaultLimits } from '../../src/io/limits.js';
import type {
  IoSpec,
  OperationStatus,
  Owner,
  SessionDescriptor,
  StreamRef,
} from '../../src/io/types.js';
import type {
  CleanupFacts,
  LaunchClaim,
  ProcessBackend,
  ProcessStreamAllocation,
  SpawnInput,
  StdinFenceOutcome,
  WriteOutcome,
} from '../../src/io/process-contract.js';
import { openOutputStore } from '../../src/io/output/store.js';
import type {
  OutputReservation,
  OutputStore,
} from '../../src/io/output-contract.js';
import { ArtifactQuota } from '../../src/io/artifacts/quota.js';
import { DurableShellStore } from '../../src/io/shell-store.js';
import { ManagedOperationBroker } from '../../src/io/operations.js';
import type {
  OperationLease,
  OperationRegistry,
} from '../../src/io/operations.js';
import {
  ManagedOperationSet,
  type ManagedCapture,
} from '../../src/sessions/managed-operations.js';

const owner: Owner = {
  hostId: 'host',
  brokerInstance: 'broker',
  sessionId: 's-00000000-0000-0000-0000-000000000000',
  generation: 1,
};
const requestIdFor = () =>
  `r1.${Date.now()}.${randomBytes(16).toString('hex')}`;
let requestId = requestIdFor();
beforeEach(() => {
  requestId = requestIdFor();
});
const limits = createDefaultLimits();
const directories: string[] = [];

afterEach(async () => {
  for (const directory of directories.splice(0)) {
    await rm(directory, { recursive: true, force: true }).catch(
      () => undefined,
    );
  }
});

function emit(probe: string, facts: Record<string, unknown>): void {
  process.stdout.write(JSON.stringify({ probe, ...facts }) + '\n');
}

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
  kind: 'in' | 'out',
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
      kind === 'in'
        ? 'process-stdin'
        : streamNumber === 1
          ? 'process-stdout'
          : 'process-stderr',
    direction: kind,
    media: 'bytes',
    halfClose: 'supported',
    finalOffset: null,
  };
}

/**
 * Gated view over the real service. It delays one selected transition and then
 * delegates unchanged, so every CAS, version and token check stays the real
 * one. It never rewrites a decision or a record.
 */
class GatedAdmission implements AdmissionService {
  readonly installationId: string;
  dispatchGate: Promise<void> | null = null;
  dispatchDecisions: string[] = [];
  dispatchStarted = 0;

  constructor(private readonly real: DurableAdmissionService) {
    this.installationId = real.installationId;
  }

  retryTimestamp(): number {
    return this.real.retryTimestamp();
  }

  admitOrResolve(candidate: AdmissionCandidate): Promise<AdmissionDecision> {
    return this.real.admitOrResolve(candidate);
  }

  lookup(id: string): Promise<AdmissionRecord | null> {
    return this.real.lookup(id);
  }

  async transition(
    expected: RecordExpectation,
    event: AdmissionEvent,
  ): Promise<TransitionDecision> {
    if (event.kind === 'dispatch') {
      this.dispatchStarted += 1;
      if (this.dispatchGate !== null) {
        const gate = this.dispatchGate;
        this.dispatchGate = null;
        await gate;
      }
      const decision = await this.real.transition(expected, event);
      this.dispatchDecisions.push(decision.kind);
      return decision;
    }
    return this.real.transition(expected, event);
  }

  recover(): Promise<AdmissionSnapshot> {
    return this.real.recover();
  }

  expire(): Promise<number> {
    return this.real.expire();
  }

  close(): Promise<void> {
    return this.real.close();
  }
}

class RealLeaseRegistry implements OperationRegistry {
  readonly managed: ManagedOperationSet;
  readonly capture: ManagedCapture;

  constructor(admission: AdmissionService) {
    this.managed = new ManagedOperationSet(admission);
    this.capture = {
      owner,
      configVersion: 1,
      cwd: process.cwd(),
      env: { PATH: dirname(process.execPath) },
      limits,
    };
  }

  captureManagedConfiguration() {
    return { ok: true as const, result: this.capture };
  }

  describe(): SessionDescriptor | null {
    return descriptor();
  }

  async acquireManagedOperation(
    _handle: string,
    operationId: string,
    requestIdValue: string,
    resources: { processes: number; streams: number; ptys: number },
  ): Promise<{ ok: true; result: OperationLease }> {
    const lease = this.managed.reserve(
      operationId,
      requestIdValue,
      this.capture,
      resources,
      () => undefined,
    );
    return { ok: true, result: lease };
  }
}

const provedFacts: CleanupFacts = {
  scope: 'job',
  complete: true,
  certainty: 'proved',
  pending: [],
};

class FakeBackend implements ProcessBackend {
  spawnInput: SpawnInput | null = null;
  spawnCalls = 0;
  releaseCalls = 0;
  cleanupCalls = 0;
  cancelCalls = 0;
  lastClaim: LaunchClaim | null = null;
  private nativeNow = 1_000;

  capabilities() {
    return {
      byteSpawn: true,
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
    const controller = new AbortController();
    const claim: LaunchClaim = {
      operationId,
      requestId: requestIdValue,
      signal: controller.signal,
      get revoked() {
        return controller.signal.aborted;
      },
      revoke: () => controller.abort(),
    };
    this.lastClaim = claim;
    return claim;
  }

  async allocateStreams(claim: LaunchClaim): Promise<ProcessStreamAllocation> {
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
    this.lastClaim?.revoke({
      code: 'OPERATION_TERMINAL',
      phase: 'running',
      message: 'the operation was cancelled',
      retryable: false,
    });
  }

  async extendDeadline(_claim: LaunchClaim, nativeDeadlineMs: number) {
    return { accepted: true, nativeDeadlineMs };
  }

  async cleanup(): Promise<CleanupFacts> {
    this.cleanupCalls += 1;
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

function deferred(): { promise: Promise<void>; open: () => void } {
  let open: () => void = () => undefined;
  const promise = new Promise<void>((resolve) => {
    open = resolve;
  });
  return { promise, open };
}

async function waitUntil(
  predicate: () => boolean,
  timeoutMs = 6_000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error('condition was not met in time');
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

/** Mirrors the clause list in src/io/output/store.ts releaseAfterResolution. */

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
    'submitted',
    'recordVersion',
    'nativeDispatched',
    'terminal',
    'terminalCommitted',
    'finalized',
    'cleanup',
    'prepError',
    'sinksClosed',
    'resolveStarted',
    'resolvedRecord',
    'failures',
  ];
  return Object.fromEntries(keys.map((key) => [key, entry[key]]));
}

function status(
  broker: ManagedOperationBroker,
  operationId: string,
): OperationStatus | null {
  const result = broker.status({
    session: sessionHandle,
    operation: operationId,
  });
  return result.ok ? result.value : null;
}

interface Harness {
  broker: ManagedOperationBroker;
  registry: RealLeaseRegistry;
  gated: GatedAdmission;
  admission: DurableAdmissionService;
  backend: FakeBackend;
  output: OutputStore;
  boundRecords: AdmissionRecord[];
  openSinksGate: { promise: Promise<void>; open: () => void } | null;
  directory: string;
}

async function harness(
  options: { gateOpenSinks?: boolean } = {},
): Promise<Harness> {
  const directory = await mkdtemp(join(tmpdir(), 'node-repl-f1-cas-'));
  directories.push(directory);
  const admission = await DurableAdmissionService.open({
    directory: join(directory, 'admission'),
    capacity: {
      'operations.activeGlobal': 8,
      'processes.global': 8,
      'streams.global': 16,
      'processes.ptyGlobal': 4,
    },
  });
  const quota = new ArtifactQuota({
    installationBytes: limits.artifacts.perInstallationBytes,
    operationBytes: limits.artifacts.perOperationBytes,
  });
  await DurableShellStore.open({
    directory: join(directory, 'shell'),
    quota,
    maxRecords: limits.records.maxRecords,
  });
  const store = await openOutputStore({
    artifactQuota: quota,
    directory: join(directory, 'output'),
    installationId: admission.installationId,
    hostId: owner.hostId,
    brokerInstance: owner.brokerInstance,
    limits,
    retryTimestamp: () => admission.retryTimestamp(),
    backend: 'node-reference',
    version: 'test',
  });
  const boundRecords: AdmissionRecord[] = [];
  const openSinksGate = options.gateOpenSinks === true ? deferred() : null;
  const wrap = (reservation: OutputReservation): OutputReservation => ({
    captures: reservation.captures,
    settleAdmission: (decision) => {
      if (decision.kind === 'committed' || decision.kind === 'retained') {
        boundRecords.push(decision.record);
      }
      return reservation.settleAdmission(decision);
    },
    rollbackUnsubmitted: () => reservation.rollbackUnsubmitted(),
    openSinks: async (dispatch, signal) => {
      if (openSinksGate !== null) await openSinksGate.promise;
      return reservation.openSinks(dispatch, signal);
    },
    releaseAfterResolution: (record) =>
      reservation.releaseAfterResolution(record),
    closeSinks: () => reservation.closeSinks(),
  });
  const output: OutputStore = {
    prepare: (captures) => {
      const prepared = store.prepare(captures);
      return prepared.ok ? { ok: true, value: wrap(prepared.value) } : prepared;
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
  };
  const gated = new GatedAdmission(admission);
  const registry = new RealLeaseRegistry(gated);
  const backend = new FakeBackend();
  const broker = new ManagedOperationBroker({
    registry,
    admission,
    output,
    backend,
  });
  return {
    broker,
    registry,
    gated,
    admission,
    backend,
    output,
    boundRecords,
    openSinksGate,
    directory,
  };
}

async function finish(value: Harness, probe: string): Promise<void> {
  const disposed = await value.broker.dispose();
  emit(probe + '-dispose', {
    pending: disposed.pending,
    releaseCalls: value.backend.releaseCalls,
    managedClaims: value.registry.managed.pending(),
  });
  await value.admission.close();
  await value.output.close();
}

import type {
  PipelineLaunchConfig,
  PipelineStreamAllocation,
  PipelineSpawnInput,
} from '../../src/io/pipeline-contract.js';

function graphSpec(args = ['original']): Extract<IoSpec, { kind: 'pipeline' }> {
  return {
    kind: 'pipeline',
    stages: [
      { program: process.execPath, args },
      { program: process.execPath },
    ],
    stdin: 'closed',
    completion: 'strict',
  };
}
function enableGraph(
  backend: FakeBackend,
  launch?: (input: PipelineSpawnInput) => Promise<void>,
) {
  let input: PipelineSpawnInput | null = null;
  let starts = 0;
  const originalCaps = backend.capabilities.bind(backend);
  Object.assign(backend, {
    capabilities: () => ({ ...originalCaps(), pipeline: true }),
    allocatePipelineStreams: async (
      claim: LaunchClaim,
      config: PipelineLaunchConfig,
    ): Promise<PipelineStreamAllocation> => {
      let n = 1;
      const stages = config.stages.map((stage) => ({
        index: stage.index,
        stdin: stage.index === 0 && config.stdin !== 'pipe' ? null : n++,
        stdout: n++,
        stderr: n++,
      }));
      const first = stages[0]!;
      const last = stages.at(-1)!;
      return {
        workerIncarnation: 'w1',
        reservationId: 1,
        stages,
        exposed: {
          stdin:
            first.stdin === null
              ? null
              : stream('in', first.stdin, claim.operationId),
          stdout: {
            ...stream('out', last.stdout, claim.operationId),
            kind: 'process-stdout',
          },
          stderr: stages.map((stage) => ({
            stageIndex: stage.index,
            stream: {
              ...stream('out', stage.stderr, claim.operationId),
              kind: 'process-stderr',
            },
          })),
        },
        outputCredit: {
          stdout: { producerBufferedBytes: 8192, maxBatchBytes: 65536 },
          stderr: stages.map((stage) => ({
            stageIndex: stage.index,
            producerBufferedBytes: 8192,
            maxBatchBytes: 65536,
          })),
        },
      };
    },
    spawnPipeline: async (value: PipelineSpawnInput) => {
      input = value;
      starts++;
      if (launch) await launch(value);
      else
        for (const stage of value.config.stages)
          value.onStageLaunch?.({
            stageIndex: stage.index,
            state: 'launched',
            error: null,
          });
    },
  });
  return { input: () => input, starts: () => starts };
}

describe('I41 held preparation ownership', () => {
  it('does not finalize while lease acquisition remains pending', async () => {
    const h = await harness();
    const g = enableGraph(h.backend);
    const caps = h.backend.capabilities.bind(h.backend);
    Object.assign(h.backend, {
      capabilities: () => ({ ...caps(), pipelineStageDeadlines: 1 }),
    });
    const gate = deferred();
    let entered = false;
    const acquire = h.registry.acquireManagedOperation.bind(h.registry);
    h.registry.acquireManagedOperation = async (...args) => {
      entered = true;
      await gate.promise;
      return acquire(...args);
    };
    try {
      const spec = {
        ...graphSpec(),
        deadlineMs: 5000,
        stages: [
          { program: process.execPath, deadlineMs: 40 },
          { program: process.execPath },
        ],
      };
      const run = await h.broker.run({
        session: sessionHandle,
        requestId,
        spec,
        waitMs: 1,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => entered);
      (h.backend as unknown as { nativeNow: number }).nativeNow = 1100;
      await waitUntil(
        () =>
          status(h.broker, run.value.operation.operationId)?.terminal ===
          'timed_out',
      );
      await new Promise((r) => setTimeout(r, 100));
      const entry = entryView(h.broker, run.value.operation.operationId);
      const live = status(h.broker, run.value.operation.operationId)!;
      const internal = (
        h.broker as unknown as { entries: Map<string, { prepDone: boolean }> }
      ).entries.get(run.value.operation.operationId)!;
      emit('I41-held-lease-before-return', {
        prepDone: internal.prepDone,
        finalized: entry?.['finalized'],
        cleanupComplete: live.cleanupComplete,
        terminal: live.terminal,
        managedPending: h.registry.managed.pending().length,
        starts: g.starts(),
      });
      expect(internal.prepDone).toBe(false);
      expect(entry?.['finalized']).toBe(false);
      expect(live.cleanupComplete).toBe(false);
      gate.open();
      await new Promise((r) => setTimeout(r, 250));
      const settled = entryView(h.broker, run.value.operation.operationId);
      emit('I41-held-lease-after-return', {
        finalized: settled?.['finalized'],
        failures: settled?.['failures'],
        managedPending: h.registry.managed.pending().length,
      });
      expect(settled?.['finalized']).toBe(true);
      expect(h.registry.managed.pending()).toEqual([]);
    } finally {
      gate.open();
      await new Promise((r) => setTimeout(r, 30));
      await finish(h, 'I41-held-lease');
    }
  });
});

describe('I41 real CAS deadline interleavings', () => {
  it.each(['admission', 'dispatch'] as const)(
    'retains exact ownership while %s is pending',
    async (phase) => {
      const h = await harness();
      const g = enableGraph(h.backend);
      const caps = h.backend.capabilities.bind(h.backend);
      Object.assign(h.backend, {
        capabilities: () => ({ ...caps(), pipelineStageDeadlines: 1 }),
      });
      const gate = deferred();
      let entered = false;
      if (phase === 'admission') {
        const admit = h.gated.admitOrResolve.bind(h.gated);
        h.gated.admitOrResolve = async (candidate) => {
          entered = true;
          await gate.promise;
          return admit(candidate);
        };
      } else {
        h.gated.dispatchGate = gate.promise;
      }
      try {
        const spec = {
          ...graphSpec(),
          deadlineMs: 5000,
          stages: [
            { program: process.execPath, deadlineMs: 80 },
            { program: process.execPath },
          ],
        };
        const run = await h.broker.run({
          session: sessionHandle,
          requestId,
          spec,
          waitMs: 1,
        });
        if (!run.ok) throw run.error;
        await waitUntil(() =>
          phase === 'admission' ? entered : h.gated.dispatchStarted === 1,
        );
        (h.backend as unknown as { nativeNow: number }).nativeNow = 1200;
        await waitUntil(
          () =>
            status(h.broker, run.value.operation.operationId)?.terminal ===
            'timed_out',
        );
        await new Promise((r) => setTimeout(r, 100));
        const before = entryView(h.broker, run.value.operation.operationId);
        emit('I41-held-' + phase, {
          recordVersion: before?.['recordVersion'],
          finalized: before?.['finalized'],
          terminalCommitted: before?.['terminalCommitted'],
          managedPending: h.registry.managed.pending().length,
          starts: g.starts(),
        });
        gate.open();
        await waitUntil(() => h.broker.diagnostics().finalized === 1);
        const retained = await h.admission.lookup(requestId);
        const live = status(h.broker, run.value.operation.operationId)!;
        emit('I41-settled-' + phase, {
          terminal: live.terminal,
          terminalCause: live.terminalCause,
          recordVersion: retained?.version,
          phase: retained?.phase,
          resolved: retained?.reservationsReleased,
          managedPending: h.registry.managed.pending().length,
          starts: g.starts(),
          dispatchDecisions: h.gated.dispatchDecisions,
        });
        expect(live.terminalCause).toEqual({
          kind: 'deadline',
          source: 'stage',
          stageIndices: [0],
        });
        expect(retained?.reservationsReleased).toBe(true);
        expect(h.registry.managed.pending()).toEqual([]);
        expect(g.starts()).toBe(0);
      } finally {
        gate.open();
        await finish(h, 'I41-' + phase);
      }
    },
  );
});

describe('I41 late allocation with real managed lease', () => {
  it('settles a late allocation after the deadline without double rollback', async () => {
    const h = await harness();
    const g = enableGraph(h.backend);
    const caps = h.backend.capabilities.bind(h.backend);
    Object.assign(h.backend, {
      capabilities: () => ({ ...caps(), pipelineStageDeadlines: 1 }),
    });
    const gate = deferred();
    let entered = false;
    const backend = h.backend as FakeBackend & {
      allocatePipelineStreams: (
        claim: LaunchClaim,
        config: PipelineLaunchConfig,
      ) => Promise<PipelineStreamAllocation>;
    };
    const allocate = backend.allocatePipelineStreams.bind(backend);
    backend.allocatePipelineStreams = async (...args) => {
      entered = true;
      await gate.promise;
      return allocate(...args);
    };
    try {
      const spec = {
        ...graphSpec(),
        deadlineMs: 5000,
        stages: [
          { program: process.execPath, deadlineMs: 60 },
          { program: process.execPath },
        ],
      };
      const run = await h.broker.run({
        session: sessionHandle,
        requestId,
        spec,
        waitMs: 1,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => entered);
      (h.backend as unknown as { nativeNow: number }).nativeNow = 1200;
      await waitUntil(
        () =>
          status(h.broker, run.value.operation.operationId)?.terminal ===
          'timed_out',
      );
      await new Promise((r) => setTimeout(r, 100));
      emit('I41-held-allocation', {
        finalized: entryView(h.broker, run.value.operation.operationId)?.[
          'finalized'
        ],
        cleanupComplete: status(h.broker, run.value.operation.operationId)
          ?.cleanupComplete,
        releaseCalls: h.backend.releaseCalls,
        managedPending: h.registry.managed.pending().length,
      });
      gate.open();
      await new Promise((r) => setTimeout(r, 250));
      const entry = entryView(h.broker, run.value.operation.operationId);
      emit('I41-late-allocation', {
        finalized: entry?.['finalized'],
        failures: entry?.['failures'],
        releaseCalls: h.backend.releaseCalls,
        managedPending: h.registry.managed.pending().length,
        pendingBootstrap: h.broker.diagnostics().pendingBootstrap,
        starts: g.starts(),
      });
      expect(entry?.['finalized']).toBe(true);
      expect(h.registry.managed.pending()).toEqual([]);
      expect(h.broker.diagnostics().pendingBootstrap).toBe(0);
      expect(g.starts()).toBe(0);
    } finally {
      gate.open();
      await finish(h, 'I41-allocation');
    }
  });
});
