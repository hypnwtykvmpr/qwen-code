/**
 * READ-ONLY review probes for I32 shell integration (round 2).
 * Scratch file under git-ignored tests/io; drives the real broker through the
 * same fake seams as the broker suite and records only observable facts.
 */
import { withSessionHandle } from '../../src/sessions/handles.js';
import { mkdtemp, rm, stat } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';

import { afterEach, describe, expect, it } from 'vitest';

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
import type { OutputStore } from '../../src/io/output-contract.js';
import { ArtifactQuota } from '../../src/io/artifacts/quota.js';
import { DurableShellStore } from '../../src/io/shell-store.js';
import { ManagedShellRuntime } from '../../src/io/shell-runtime.js';
import { ManagedOperationBroker } from '../../src/io/operations.js';
import type {
  OperationLease,
  OperationRegistry,
} from '../../src/io/operations.js';

const owner: Owner = {
  hostId: 'host',
  brokerInstance: 'broker',
  sessionId: 's-00000000-0000-0000-0000-000000000000',
  generation: 1,
};
const requestId = `r1.1700000000000.${'a'.repeat(32)}`;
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
  now = 1_000;
  readonly records = new Map<string, AdmissionRecord>();
  readonly transitions: string[] = [];

  retryTimestamp(): number {
    return this.now;
  }

  async admitOrResolve(): Promise<AdmissionDecision> {
    throw new Error('not used');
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
        event.kind === 'terminal'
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
    return { retryTimestamp: this.now, records: [], reservations: {} };
  }

  async expire(): Promise<number> {
    return 0;
  }

  async close(): Promise<void> {
    return undefined;
  }
}

type AdmitMode = 'committed' | 'retained' | 'uncertain' | 'rejected';

class FakeLease implements OperationLease {
  readonly operationId: string;
  readonly requestId: string;
  readonly capture: OperationLease['capture'];
  readonly signal: AbortSignal;
  dispatched = false;
  admitMode: AdmitMode = 'committed';
  admitGate: Promise<void> | null = null;
  dispatchGate: Promise<void> | null = null;
  private controller = new AbortController();

  constructor(
    private readonly admission: FakeAdmission,
    operationId: string,
    requestIdValue: string,
    capture: OperationLease['capture'],
  ) {
    this.operationId = operationId;
    this.requestId = requestIdValue;
    this.capture = capture;
    this.signal = this.controller.signal;
  }

  async admit(candidate: {
    canonicalHash: string;
    workerIncarnation: string | null;
    lookup: AdmissionCandidate['lookup'];
  }): Promise<AdmissionDecision> {
    if (this.admitGate !== null) {
      const gate = this.admitGate;
      this.admitGate = null;
      await gate;
    }
    if (this.admitMode === 'rejected') {
      return {
        kind: 'rejected',
        error: {
          code: 'CAPACITY_EXCEEDED',
          phase: 'admission',
          message: 'the durable admission refused this record',
          retryable: true,
        },
      };
    }
    const admitted = record({
      requestId: this.requestId,
      version: 1,
      phase: 'admitted',
      lookup: candidate.lookup,
    });
    const stored = { ...admitted, canonicalHash: candidate.canonicalHash };
    this.admission.records.set(this.requestId, stored);
    return {
      kind: 'committed',
      record: stored,
      startToken: `token-${this.operationId}`,
    };
  }

  async dispatch(
    lookup: AdmissionCandidate['lookup'],
  ): Promise<TransitionDecision> {
    if (this.dispatchGate !== null) {
      const gate = this.dispatchGate;
      this.dispatchGate = null;
      await gate;
    }
    this.dispatched = true;
    const current = this.admission.records.get(
      this.requestId,
    ) as AdmissionRecord;
    const next = {
      ...current,
      version: current.version + 1,
      phase: 'started' as const,
      lookup,
    };
    this.admission.records.set(this.requestId, next);
    return { kind: 'committed', record: next };
  }

  assertLaunchable(): void {
    return undefined;
  }

  releaseAdmission(): void {
    return undefined;
  }

  rollbackUnsubmitted(): void {
    return undefined;
  }

  releaseAfterResolution(): void {
    return undefined;
  }

  revoke(): void {
    this.controller.abort();
  }
}

class FakeRegistry implements OperationRegistry {
  admitMode: AdmitMode = 'committed';
  admitGate: Promise<void> | null = null;
  dispatchGate: Promise<void> | null = null;
  captureEnv: Record<string, string> = { PATH: dirname(process.execPath) };
  readonly leases: FakeLease[] = [];

  constructor(private readonly admission: FakeAdmission) {}

  captureManagedConfiguration() {
    return {
      ok: true as const,
      result: {
        owner,
        configVersion: 1,
        cwd: process.cwd(),
        env: this.captureEnv,
        limits,
      },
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
      cwd: process.cwd(),
      env: this.captureEnv,
      limits,
    });
    lease.admitMode = this.admitMode;
    lease.admitGate = this.admitGate;
    lease.dispatchGate = this.dispatchGate;
    this.leases.push(lease);
    return { ok: true, result: lease };
  }

  last(): FakeLease | undefined {
    return this.leases[this.leases.length - 1];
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
  releaseSequence: CleanupFacts[] = [];
  releaseFacts: CleanupFacts = provedFacts;
  allocationGate: Promise<void> | null = null;
  spawnGate: Promise<void> | null = null;
  revokeOnCancel = true;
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
    if (this.allocationGate !== null) {
      const gate = this.allocationGate;
      this.allocationGate = null;
      await gate;
    }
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
    if (this.spawnGate !== null) {
      const gate = this.spawnGate;
      this.spawnGate = null;
      await gate;
    }
    if (input.claim.revoked) {
      throw {
        code: 'OPERATION_TERMINAL',
        phase: 'launch',
        message: 'the launch claim was revoked before dispatch',
        retryable: false,
      };
    }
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
    if (this.revokeOnCancel) {
      this.lastClaim?.revoke({
        code: 'OPERATION_TERMINAL',
        phase: 'running',
        message: 'the operation was cancelled',
        retryable: false,
      });
    }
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
    return this.releaseSequence.shift() ?? this.releaseFacts;
  }

  clock() {
    return {
      capability: { kind: 'monotonic' as const, suspendAware: true },
      nowMs: () => this.nativeNow,
    };
  }
}

function spawnSpec(): IoSpec {
  return { kind: 'spawn', program: process.execPath, mode: 'bytes' };
}

function shellSpec(): IoSpec {
  return {
    kind: 'shell',
    engine: 'pwsh',
    mode: 'script',
    script: 'Write-Output "probe"',
  };
}

interface Harness {
  broker: ManagedOperationBroker;
  registry: FakeRegistry;
  admission: FakeAdmission;
  backend: FakeBackend;
  output: OutputStore;
  directory: string;
}

async function harness(options: { shell?: boolean } = {}): Promise<Harness> {
  const directory = await mkdtemp(join(tmpdir(), 'node-repl-i32-probe-'));
  directories.push(directory);
  const quota = new ArtifactQuota({
    installationBytes: limits.artifacts.perInstallationBytes,
    operationBytes: limits.artifacts.perOperationBytes,
  });
  const scripts = await DurableShellStore.open({
    directory,
    quota,
    maxRecords: limits.records.maxRecords,
  });
  const output = await openOutputStore({
    artifactQuota: quota,
    directory,
    installationId: 'installation',
    hostId: owner.hostId,
    brokerInstance: owner.brokerInstance,
    limits,
    retryTimestamp: () => 1_000,
    backend: 'node-reference',
    version: 'test',
  });
  const admission = new FakeAdmission();
  const registry = new FakeRegistry(admission);
  const backend = new FakeBackend();
  const shell = options.shell
    ? new ManagedShellRuntime({
        store: scripts,
        engines: {
          resolve: async ({ engine }) => ({
            ok: true as const,
            value: {
              engine,
              path: process.execPath,
              version: 'fixture-1',
              platform: process.platform,
            },
          }),
        },
      })
    : undefined;
  const broker = new ManagedOperationBroker({
    ...(shell === undefined ? {} : { shell }),
    registry,
    admission,
    output,
    backend,
  });
  return { broker, registry, admission, backend, output, directory };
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
    'prepDone',
    'nativeDispatched',
    'terminal',
    'terminalCommitted',
    'finalized',
    'pinnedUnresolvable',
    'cleanup',
    'prepError',
    'shellClean',
    'shellPreparing',
    'sinksClosed',
    'resolveStarted',
    'failures',
    'finalizeAttempted',
    'sinksFinalized',
    'resolvedRecord',
    'retireAt',
  ];
  const view = Object.fromEntries(keys.map((key) => [key, entry[key]]));
  const shell = entry['shell'] as
    | { plan: { script: { path: string } } }
    | null
    | undefined;
  return { ...view, scriptPath: shell?.plan.script.path ?? null };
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
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

describe('I32 integration review probes', () => {
  it('A: cancel during a held allocation settles locally without a durable record', async () => {
    const { broker, admission, backend, output } = await harness();
    backend.revokeOnCancel = false;
    const gate = deferred();
    backend.allocationGate = gate.promise;
    const pending = broker.run({
      session: sessionHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 5,
    });
    await waitUntil(() => backend.lastClaim !== null);
    const run = await pending;
    if (!run.ok) throw run.error;
    const operationId = run.value.operation.operationId;
    await broker.cancel({ session: sessionHandle, operation: operationId });
    gate.open();
    await waitUntil(
      () => entryView(broker, operationId)?.['finalized'] === true,
    );
    await new Promise((resolve) => setTimeout(resolve, 40));
    const observed = status(broker, operationId);
    emit('A', {
      terminal: observed?.terminal ?? null,
      terminalCause: observed?.terminalCause ?? null,
      cleanupComplete: observed?.cleanupComplete ?? null,
      entry: entryView(broker, operationId),
      durableRecords: admission.records.size,
      durableTransitions: admission.transitions,
      spawnCalls: backend.spawnCalls,
      releaseCalls: backend.releaseCalls,
      pendingBootstrap: broker.diagnostics().pendingBootstrap,
    });
    const disposed = await broker.dispose();
    emit('A-dispose', {
      pending: disposed.pending,
      releaseCalls: backend.releaseCalls,
      pendingBootstrap: broker.diagnostics().pendingBootstrap,
    });
    await output.close();
  });

  it('B: the non-CAS fixture cannot resolve (artifact control for F1)', async () => {
    const { broker, registry, admission, backend, output } = await harness();
    const gate = deferred();
    registry.dispatchGate = gate.promise;
    const pending = broker.run({
      session: sessionHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 5,
    });
    await waitUntil(
      () => backend.lastClaim !== null && registry.last() !== undefined,
    );
    await waitUntil(() => admission.records.size > 0);
    const run = await pending;
    if (!run.ok) throw run.error;
    const operationId = run.value.operation.operationId;
    await broker.cancel({ session: sessionHandle, operation: operationId });
    gate.open();
    await waitUntil(
      () => status(broker, operationId)?.cleanupComplete === true,
      6_000,
    );
    const samples: Array<Record<string, unknown>> = [];
    for (const at of [100, 400, 1_000, 2_000]) {
      await new Promise((resolve) => setTimeout(resolve, at));
      const view = entryView(broker, operationId);
      samples.push({
        waitMs: at,
        releaseCalls: backend.releaseCalls,
        cleanupCalls: backend.cleanupCalls,
        finalized: view?.['finalized'] ?? null,
        sinksClosed: view?.['sinksClosed'] ?? null,
        resolveStarted: view?.['resolveStarted'] ?? null,
        pendingBootstrap: broker.diagnostics().pendingBootstrap,
      });
    }
    emit('B', {
      terminal: status(broker, operationId)?.terminal ?? null,
      samples,
      entry: entryView(broker, operationId),
      durablePhase: admission.records.get(requestId)?.phase ?? null,
      durableTransitions: admission.transitions,
      spawnCalls: backend.spawnCalls,
    });
    const disposed = await broker.dispose();
    emit('B-dispose', {
      pending: disposed.pending,
      releaseCalls: backend.releaseCalls,
      pendingBootstrap: broker.diagnostics().pendingBootstrap,
    });
    await output.close();
  });

  it('C: a rejected admission fails terminally without wedging the request id', async () => {
    const { broker, registry, backend, output } = await harness();
    registry.admitMode = 'rejected';
    const run = await broker.run({
      session: sessionHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 5,
    });
    const operationId = run.ok ? run.value.operation.operationId : null;
    await new Promise((resolve) => setTimeout(resolve, 120));
    const observed = operationId === null ? null : status(broker, operationId);
    const retry = await broker.run({
      session: sessionHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 5,
    });
    emit('C', {
      runOk: run.ok,
      runError: run.ok ? null : run.error.code,
      state: observed?.state ?? null,
      terminal: observed?.terminal ?? null,
      nativeError: observed?.nativeError?.code ?? null,
      cleanupComplete: observed?.cleanupComplete ?? null,
      retryOk: retry.ok,
      retryError: retry.ok ? null : retry.error.code,
      retrySameOperation:
        retry.ok && operationId !== null
          ? retry.value.operation.operationId === operationId
          : null,
      leases: registry.leases.length,
      spawnCalls: backend.spawnCalls,
    });
    expect(backend.spawnCalls).toBe(0);
    const disposed = await broker.dispose();
    emit('C-dispose', {
      pending: disposed.pending,
      releaseCalls: backend.releaseCalls,
    });
    expect(disposed.pending).toEqual([]);
    await output.close();
  });

  it('D: a resolved operation is not released again by dispose', async () => {
    const { broker, backend, output } = await harness();
    const run = await broker.run({
      session: sessionHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 200,
    });
    if (!run.ok) throw run.error;
    const operationId = run.value.operation.operationId;
    await waitUntil(() => backend.spawnInput !== null);
    const input = backend.spawnInput as SpawnInput;
    await input.onOutput('stdout', {
      offset: 0,
      bytes: new Uint8Array(Buffer.from('ok', 'utf8')),
      observation: null,
    });
    input.onProducerEnd('stdout', { kind: 'eof', finalOffset: 2 });
    input.onProducerEnd('stderr', { kind: 'eof', finalOffset: 0 });
    input.onExit({
      exitCode: 0,
      signal: null,
      atNativeMs: 2_000,
      certainty: 'proved',
    });
    input.onCleanup(provedFacts);
    await waitUntil(
      () => entryView(broker, operationId)?.['finalized'] === true,
    );
    const resolvedReleases = backend.releaseCalls;
    const observed = status(broker, operationId);
    const disposed = await broker.dispose();
    emit('D', {
      terminal: observed?.terminal ?? null,
      cleanupComplete: observed?.cleanupComplete ?? null,
      resolvedReleases,
      finalReleaseCalls: backend.releaseCalls,
      disposePending: disposed.pending,
    });
    expect(resolvedReleases).toBe(1);
    expect(backend.releaseCalls).toBe(resolvedReleases);
    await output.close();
  });

  it('E: a shell cancelled before dispatch retires its script and claim', async () => {
    const { broker, backend, output } = await harness({ shell: true });
    const gate = deferred();
    backend.spawnGate = gate.promise;
    const run = await broker.run({
      session: sessionHandle,
      requestId,
      spec: shellSpec(),
      waitMs: 5,
    });
    if (!run.ok) throw run.error;
    const operationId = run.value.operation.operationId;
    await waitUntil(() => backend.spawnCalls === 1);
    const prepared = entryView(broker, operationId);
    const scriptPath = prepared?.['scriptPath'] as string | null | undefined;
    const exists = async (): Promise<boolean | null> =>
      scriptPath === null || scriptPath === undefined
        ? null
        : await stat(scriptPath).then(
            () => true,
            () => false,
          );
    const scriptExistsBefore = await exists();
    await broker.cancel({ session: sessionHandle, operation: operationId });
    gate.open();
    await waitUntil(
      () => entryView(broker, operationId)?.['finalized'] === true,
      6_000,
    ).catch(() => undefined);
    await new Promise((resolve) => setTimeout(resolve, 200));
    const observed = status(broker, operationId);
    emit('E', {
      terminal: observed?.terminal ?? null,
      terminalCause: observed?.terminalCause ?? null,
      cleanupComplete: observed?.cleanupComplete ?? null,
      entry: entryView(broker, operationId),
      scriptExistsBefore,
      scriptExistsAfter: await exists(),
      releaseCalls: backend.releaseCalls,
      pendingBootstrap: broker.diagnostics().pendingBootstrap,
    });
    const disposed = await broker.dispose();
    emit('E-dispose', {
      pending: disposed.pending,
      releaseCalls: backend.releaseCalls,
      pendingBootstrap: broker.diagnostics().pendingBootstrap,
    });
    await output.close();
  });
});
