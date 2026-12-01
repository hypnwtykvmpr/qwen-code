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

import { afterEach, beforeEach, describe, it } from 'vitest';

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
  ): Promise<{ ok: true; result: OperationLease }> {
    const lease = this.managed.reserve(
      operationId,
      requestIdValue,
      this.capture,
      { processes: 1, streams: 2, ptys: 0 },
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

function spawnSpec(): IoSpec {
  return {
    kind: 'spawn',
    program: process.execPath,
    mode: 'bytes',
  };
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
function refusedClauses(
  record: AdmissionRecord,
  context: {
    requestId: string;
    owner: Owner;
    workerIncarnation: string | null;
    bound: AdmissionRecord | null;
    pendingOperations: number;
    ownsOpenHandles: boolean;
  },
): string[] {
  const refused: string[] = [];
  if (record.requestId !== context.requestId) refused.push('requestId');
  if (
    record.owner === null ||
    record.owner.hostId !== context.owner.hostId ||
    record.owner.brokerInstance !== context.owner.brokerInstance ||
    record.owner.sessionId !== context.owner.sessionId ||
    record.owner.generation !== context.owner.generation
  )
    refused.push('owner');
  if (record.lifecycleResolvedAt === null) refused.push('lifecycleResolvedAt');
  if (!record.reservationsReleased) refused.push('reservationsReleased');
  if (record.phase !== 'terminal' && record.phase !== 'lost')
    refused.push('phase');
  if (record.workerIncarnation !== context.workerIncarnation)
    refused.push('workerIncarnation');
  if (context.bound !== null) {
    if (record.kind !== context.bound.kind) refused.push('bound.kind');
    if (record.configVersion !== context.bound.configVersion)
      refused.push('bound.configVersion');
    if (record.canonicalHash !== context.bound.canonicalHash)
      refused.push('bound.canonicalHash');
    if (record.version <= context.bound.version) refused.push('bound.version');
  }
  if (context.pendingOperations > 0 || context.ownsOpenHandles)
    refused.push('pendingIo');
  return refused;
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

describe('F1 verification with real durable admission', () => {
  it('V1: cancel while the dispatch transition is held is refused by CAS, then resolves', async () => {
    const value = await harness();
    const gate = deferred();
    value.gated.dispatchGate = gate.promise;
    const pending = value.broker.run({
      session: sessionHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 5,
    });
    await waitUntil(() => value.gated.dispatchStarted > 0);
    const run = await pending;
    if (!run.ok) throw run.error;
    const operationId = run.value.operation.operationId;
    await value.broker.cancel({
      session: sessionHandle,
      operation: operationId,
    });
    gate.open();
    await waitUntil(
      () => entryView(value.broker, operationId)?.['finalized'] === true,
    );
    const entry = entryView(value.broker, operationId);
    const record = await value.admission.lookup(requestId);
    const resolved = entry?.['resolvedRecord'] as AdmissionRecord | null;
    const bound = value.boundRecords[0] ?? null;
    emit('V1', {
      resolvedRecord: resolved,
      terminal: status(value.broker, operationId)?.terminal ?? null,
      dispatchDecisions: value.gated.dispatchDecisions,
      spawnCalls: value.backend.spawnCalls,
      releaseCalls: value.backend.releaseCalls,
      entry: {
        state: entry?.['state'] ?? null,
        finalized: entry?.['finalized'] ?? null,
        nativeDispatched: entry?.['nativeDispatched'] ?? null,
        sinksClosed: entry?.['sinksClosed'] ?? null,
        failures: entry?.['failures'] ?? null,
      },
      bound:
        bound === null ? null : { version: bound.version, phase: bound.phase },
      durablePhase: record?.phase ?? null,
      durableVersion: record?.version ?? null,
      refusedClauses:
        record === null
          ? ['no durable record']
          : refusedClauses(record, {
              requestId,
              owner,
              workerIncarnation: 'w1',
              bound,
              pendingOperations: 0,
              ownsOpenHandles: false,
            }),
      managedClaims: value.registry.managed.pending(),
    });
    await finish(value, 'V1');
  });

  it('V2: cancel while openSinks is held fails sink opening, then resolves', async () => {
    const value = await harness({ gateOpenSinks: true });
    const pending = value.broker.run({
      session: sessionHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 5,
    });
    await waitUntil(() => value.gated.dispatchDecisions.length > 0, 6_000);
    const run = await pending;
    if (!run.ok) throw run.error;
    const operationId = run.value.operation.operationId;
    await value.broker.cancel({
      session: sessionHandle,
      operation: operationId,
    });
    await waitUntil(() => value.backend.cancelCalls > 0);
    value.openSinksGate?.open();
    await waitUntil(
      () => entryView(value.broker, operationId)?.['finalized'] === true,
    );
    const entry = entryView(value.broker, operationId);
    const record = await value.admission.lookup(requestId);
    const bound = value.boundRecords[0] ?? null;
    emit('V2', {
      terminal: status(value.broker, operationId)?.terminal ?? null,
      dispatchDecisions: value.gated.dispatchDecisions,
      spawnCalls: value.backend.spawnCalls,
      releaseCalls: value.backend.releaseCalls,
      entry: {
        state: entry?.['state'] ?? null,
        finalized: entry?.['finalized'] ?? null,
        nativeDispatched: entry?.['nativeDispatched'] ?? null,
        sinksClosed: entry?.['sinksClosed'] ?? null,
        failures: entry?.['failures'] ?? null,
      },
      bound:
        bound === null ? null : { version: bound.version, phase: bound.phase },
      durablePhase: record?.phase ?? null,
      durableVersion: record?.version ?? null,
      refusedClauses:
        record === null
          ? ['no durable record']
          : refusedClauses(record, {
              requestId,
              owner,
              workerIncarnation: 'w1',
              bound,
              pendingOperations: 0,
              ownsOpenHandles: false,
            }),
      managedClaims: value.registry.managed.pending(),
    });
    await finish(value, 'V2');
  });

  it('V3: the clause evaluator names phase for a stale dispatch record', () => {
    const base = {
      requestId,
      kind: 'operation' as const,
      canonicalHash: 'hash',
      owner,
      workerIncarnation: 'w1',
      configVersion: 1,
      lookup: {
        lookupKind: 'operation' as const,
        // Only the identifier matters to this probe; the durable lookup
        // carries a whole status the fixture never reads.
        operation: { operationId: 'op.probe' } as unknown as OperationStatus,
      },
      reservations: {},
      requestIdTimestamp: 1_000,
      admittedAt: 1_000,
      lifecycleResolvedAt: null,
      reservationsReleased: false,
      version: 1,
      phase: 'admitted' as const,
    } satisfies AdmissionRecord;
    const bound = base;
    const resolved = {
      ...base,
      version: 3,
      phase: 'terminal' as const,
      lifecycleResolvedAt: 1_000,
      reservationsReleased: true,
    } satisfies AdmissionRecord;
    const stale = { ...resolved, phase: 'started' as const, version: 4 };
    const context = {
      requestId,
      owner,
      workerIncarnation: 'w1',
      bound,
      pendingOperations: 0,
      ownsOpenHandles: false,
    };
    emit('V3', {
      refusedForResolved: refusedClauses(resolved, context),
      refusedForStale: refusedClauses(stale, context),
      refusedForOnlyPhaseChanged: refusedClauses(
        { ...resolved, phase: 'started' },
        context,
      ),
    });
  });
});
