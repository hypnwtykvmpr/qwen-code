import { parseSessionHandle, withSessionHandle } from '../sessions/handles.js';
import type { SessionResult } from '../sessions/registry.js';

import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';

import { afterEach, expect } from 'vitest';

import type {
  AdmissionCandidate,
  AdmissionDecision,
  AdmissionEvent,
  AdmissionRecord,
  AdmissionService,
  AdmissionSnapshot,
  RecordExpectation,
  TransitionDecision,
} from './admission-types.js';
import { createDefaultLimits } from './limits.js';

import type {
  IoSpec,
  LimitSet,
  OperationStatus,
  Owner,
  SessionDescriptor,
  SpawnSpec,
  StreamRef,
} from './types.js';
import type {
  CapturedProcessConfig,
  CleanupFacts,
  LaunchClaim,
  ProcessBackend,
  ProcessStreamAllocation,
  SpawnInput,
  StdinFenceOutcome,
  WriteOutcome,
} from './process-contract.js';
import type {
  PipelineLaunchConfig,
  PipelineStreamAllocation,
  PipelineSpawnInput,
} from './pipeline-contract.js';

import type {
  CapturedTerminalConfig,
  TerminalStreamAllocation,
  TerminalSpawnInput,
} from './terminal-contract.js';

import { openOutputStore } from './output/store.js';
import type { OutputReservation, OutputStore } from './output-contract.js';
import { ArtifactQuota } from './artifacts/quota.js';
import { DurableShellStore } from './shell-store.js';
import { ManagedShellRuntime } from './shell-runtime.js';
import { ManagedOperationBroker } from './operations.js';
import type {
  OperationLease,
  OperationRegistry,
  OperationBrokerServices,
} from './operations.js';

import type { CopyOperationBroker } from './copy.js';

export const owner: Owner = {
  hostId: 'host',
  brokerInstance: 'broker',
  sessionId: 's-00000000-0000-0000-0000-000000000000',
  generation: 1,
};
export const requestId = `r1.1700000000000.${'a'.repeat(32)}`;
export const limits = createDefaultLimits();
export const directories: string[] = [];

afterEach(async () => {
  for (const directory of directories.splice(0)) {
    await rm(directory, { recursive: true, force: true }).catch(
      () => undefined,
    );
  }
});

export function descriptor(): SessionDescriptor {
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

export const managedHandle = descriptor().handle;

export function stream(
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

export function record(input: {
  requestId: string;
  version: number;
  phase: AdmissionRecord['phase'];
  lookup: AdmissionCandidate['lookup'];
  workerIncarnation?: string | null;
  resolvedAt?: number | null;
  reservationsReleased?: boolean;
}): AdmissionRecord {
  return {
    requestId: input.requestId,
    kind: 'operation',
    canonicalHash: 'hash',
    owner,
    workerIncarnation:
      input.workerIncarnation === undefined ? 'w1' : input.workerIncarnation,
    configVersion: 1,
    lookup: input.lookup,
    reservations: {},
    version: input.version,
    phase: input.phase,
    requestIdTimestamp: 1_000,
    admittedAt: 1_000,
    lifecycleResolvedAt: input.resolvedAt ?? null,
    reservationsReleased: input.reservationsReleased ?? false,
  };
}

export class FakeAdmission implements AdmissionService {
  readonly installationId = 'installation';
  now = 1_000;
  transitionCalls = 0;
  transitionKinds: string[] = [];
  hideLookupOnce = false;
  lookupGate: Promise<void> | null = null;
  readonly records = new Map<string, AdmissionRecord>();

  retryTimestamp(): number {
    return this.now;
  }

  async admitOrResolve(): Promise<AdmissionDecision> {
    throw new Error('not used');
  }

  async lookup(id: string): Promise<AdmissionRecord | null> {
    if (this.lookupGate !== null) {
      const gate = this.lookupGate;
      this.lookupGate = null;
      await gate;
    }
    if (this.hideLookupOnce) {
      this.hideLookupOnce = false;
      return null;
    }
    return this.records.get(id) ?? null;
  }

  async transition(
    expected: RecordExpectation,
    event: AdmissionEvent,
  ): Promise<TransitionDecision> {
    this.transitionCalls += 1;
    this.transitionKinds.push(event.kind);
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

export class FakeLease implements OperationLease {
  readonly operationId: string;
  readonly requestId: string;
  readonly capture: OperationLease['capture'];
  readonly signal: AbortSignal;
  rolledBack = false;
  released = false;
  resolvedReleases = 0;
  dispatched = false;
  admitMode: 'committed' | 'retained' | 'uncertain' | 'rejected' = 'committed';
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
      this.released = true;
      return {
        kind: 'rejected',
        error: {
          code: 'CAPACITY_EXCEEDED',
          phase: 'admission',
          message: 'fixture rejection',
          retryable: true,
          certainty: 'proved',
        },
      };
    }
    if (this.admitMode === 'retained') {
      const existing = this.admission.records.get(this.requestId);
      if (existing !== undefined) {
        return { kind: 'retained', record: existing };
      }
    }
    if (this.admitMode === 'uncertain') {
      return {
        kind: 'uncertain',
        record: null,
        error: {
          code: 'INTERNAL',
          phase: 'admission',
          message: 'the admission outcome is uncertain',
          retryable: false,
          certainty: 'uncertain',
        },
      };
    }
    const admitted = record({
      requestId: this.requestId,
      version: 1,
      phase: 'admitted',
      lookup: candidate.lookup,
      workerIncarnation: candidate.workerIncarnation,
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
    this.rolledBack = true;
  }

  releaseAfterResolution(): void {
    this.released = true;
    this.resolvedReleases += 1;
  }

  revoke(): void {
    this.controller.abort();
  }
}

export class FakeRegistry implements OperationRegistry {
  lastResources: { processes: number; streams: number; ptys: number } | null =
    null;
  captures = 0;
  retired = false;
  admitMode: 'committed' | 'retained' | 'uncertain' | 'rejected' = 'committed';
  captureEnv: Record<string, string> = { PATH: dirname(process.execPath) };
  captureCwd = process.cwd();
  brokerLimits: LimitSet = limits;
  generation = owner.generation;
  state: SessionDescriptor['state'] = 'open';
  /** Owning-session expiry surfaced by describeOwner; tests move it. */
  ownerExpiry: string | null = null;
  describeOwnerCalls = 0;
  acquireGate: Promise<void> | null = null;
  /** Copied into each new lease so a test can hold the admission itself. */
  admitGate: Promise<void> | null = null;
  /** Copied into each new lease so a test can hold the dispatch transition. */
  dispatchGate: Promise<void> | null = null;
  private readonly leases: FakeLease[] = [];

  constructor(private readonly admission: FakeAdmission) {}

  validateManagedHandle(handle: string): SessionResult<SessionDescriptor> {
    const fail = (
      code:
        | 'ARGUMENT_INVALID'
        | 'SESSION_WRONG_BROKER'
        | 'SESSION_UNKNOWN'
        | 'SESSION_GENERATION_STALE',
      message: string,
    ): SessionResult<SessionDescriptor> => ({
      ok: false,
      error: {
        code,
        phase: 'admission',
        message,
        retryable: false,
        certainty: 'proved',
      },
    });
    const parsed = parseSessionHandle(handle);
    if (parsed === null)
      return fail(
        'ARGUMENT_INVALID',
        'The session handle is not a bounded structural handle.',
      );
    if (
      parsed.hostId !== owner.hostId ||
      parsed.brokerInstance !== owner.brokerInstance
    )
      return fail(
        'SESSION_WRONG_BROKER',
        'The handle belongs to another host or broker instance.',
      );
    if (this.retired || parsed.sessionId !== owner.sessionId)
      return fail('SESSION_UNKNOWN', 'Unknown session handle.');
    if (parsed.generation !== this.generation)
      return fail(
        'SESSION_GENERATION_STALE',
        `The handle names generation ${parsed.generation}; the session is at ${this.generation}.`,
      );
    return {
      ok: true,
      result: {
        ...descriptor(),
        cwd: this.captureCwd,
        limits: this.brokerLimits,
        generation: this.generation,
        state: this.state,
      },
    };
  }

  captureManagedConfiguration(): {
    ok: true;
    result: OperationLease['capture'];
  } {
    return {
      ok: true,
      result: {
        owner,
        configVersion: 1,
        cwd: this.captureCwd,
        env: this.captureEnv,
        limits: this.brokerLimits,
      },
    };
  }

  describe(): SessionDescriptor | null {
    if (this.retired) {
      return null;
    }
    const base = descriptor();
    return { ...base, cwd: this.captureCwd, limits: this.brokerLimits };
  }

  describeOwner(candidate: Owner): SessionDescriptor | null {
    this.describeOwnerCalls += 1;
    if (
      this.retired ||
      this.state === 'closed' ||
      candidate.hostId !== owner.hostId ||
      candidate.brokerInstance !== owner.brokerInstance ||
      candidate.sessionId !== owner.sessionId ||
      candidate.generation !== this.generation
    )
      return null;
    return {
      ...descriptor(),
      cwd: this.captureCwd,
      limits: this.brokerLimits,
      generation: this.generation,
      state: this.state,
      expiresAt: this.ownerExpiry,
    };
  }

  async acquireManagedOperation(
    _handle: string,
    operationId: string,
    requestIdValue: string,
    _resources: { processes: number; streams: number; ptys: number },
  ): Promise<
    | { ok: true; result: OperationLease }
    | { ok: false; error: import('./types.js').OperationError }
  > {
    this.captures += 1;
    this.lastResources = _resources;
    if (this.acquireGate !== null) {
      const gate = this.acquireGate;
      this.acquireGate = null;
      await gate;
    }
    const lease = new FakeLease(this.admission, operationId, requestIdValue, {
      owner,
      configVersion: 1,
      cwd: this.captureCwd,
      env: this.captureEnv,
      limits: this.brokerLimits,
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

export class FakeBackend implements ProcessBackend {
  terminalInput: TerminalSpawnInput | null = null;
  spawnInput: SpawnInput | null = null;
  pipelineInput: PipelineSpawnInput | null = null;
  cleanupFacts: CleanupFacts = {
    scope: 'job',
    complete: true,
    certainty: 'proved',
    pending: [],
  };
  releaseFacts: CleanupFacts = {
    scope: 'job',
    complete: true,
    certainty: 'proved',
    pending: [],
  };
  cancelRequested = false;
  lastClaim: LaunchClaim | null = null;
  releaseCalls = 0;
  releaseSequence: CleanupFacts[] = [];
  writeOutcomes: WriteOutcome[] = [];
  writes: Array<{ offset: number; length: number }> = [];
  allocations = 0;
  interruptRequests = 0;
  launchFails = false;
  caps: import('./process-contract.js').BackendCapabilities = {
    byteSpawn: true,
    ownership: 'job' as const,
    clock: { kind: 'monotonic' as const, suspendAware: true },
    deadlineEnforcedNatively: true,
    detail: null,
  };
  private nativeNow = 1_000;

  capabilities(): typeof this.caps {
    return this.caps;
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
      revoke: () => {
        controller.abort();
      },
    };
    this.lastClaim = claim;
    return claim;
  }

  async allocateStreams(
    claim: LaunchClaim,
    _config: CapturedProcessConfig,
  ): Promise<ProcessStreamAllocation> {
    this.allocations += 1;
    return {
      workerIncarnation: 'w1',
      stdin: stream('in', 3, claim.operationId),
      stdout: stream('out', 1, claim.operationId),
      stderr: stream('out', 2, claim.operationId),
      outputCredit: {
        stdout: { producerBufferedBytes: 8_192, maxBatchBytes: 65_536 },
        stderr: { producerBufferedBytes: 8_192, maxBatchBytes: 65_536 },
      },
    };
  }

  async spawn(input: SpawnInput): Promise<void> {
    if (this.launchFails) {
      throw new Error('native launch failed');
    }
    this.spawnInput = input;
  }

  async allocateTerminalStreams(
    claim: LaunchClaim,
    config: CapturedTerminalConfig,
  ): Promise<TerminalStreamAllocation> {
    this.allocations += 1;
    const terminalStream = (
      direction: 'in' | 'out',
      number: number,
    ): StreamRef => ({
      ...stream(direction, number, claim.operationId),
      kind: direction === 'in' ? 'terminal-input' : 'terminal-output',
      media: 'terminal',
      halfClose: 'unsupported',
    });
    return {
      workerIncarnation: 'w1',
      reservationId: 1,
      terminalProtocol: 1,
      input: terminalStream('in', 1),
      output: terminalStream('out', 2),
      geometry: { ...config.terminal },
      outputCredit: { producerBufferedBytes: 73728, maxBatchBytes: 65536 },
    };
  }

  async spawnTerminal(input: TerminalSpawnInput): Promise<void> {
    this.terminalInput = input;
  }
  async resizeTerminal(input: { geometry: { cols: number; rows: number } }) {
    return { ...input.geometry, applied: true };
  }
  async closeTerminal(
    _input: import('./terminal-contract.js').TerminalCloseInput,
  ): Promise<import('./types.js').PipeConnectionCloseResult> {
    return {
      closed: false,
      closedDirections: [],
      disposition: 'drained',
      discarded: [],
      pendingCleanup: ['console'],
    };
  }

  async interruptTerminal(_input: {
    claim: LaunchClaim;
    stream: StreamRef;
  }): Promise<import('./terminal-contract.js').TerminalInterruptOutcome> {
    this.interruptRequests += 1;
    return { requested: true, interrupt: 'pending' };
  }
  async allocatePipelineStreams(
    claim: LaunchClaim,
    config: PipelineLaunchConfig,
  ): Promise<PipelineStreamAllocation> {
    this.allocations += 1;
    let number = 1;
    const stages = config.stages.map((stage) => ({
      index: stage.index,
      stdin: stage.index === 0 && config.stdin !== 'pipe' ? null : number++,
      stdout: number++,
      stderr: number++,
    }));
    const first = stages[0]!;
    const last = stages[stages.length - 1]!;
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
  }

  async spawnPipeline(input: PipelineSpawnInput): Promise<void> {
    this.pipelineInput = input;
    for (const stage of input.config.stages)
      input.onStageLaunch?.({
        stageIndex: stage.index,
        state: 'launched',
        error: null,
      });
  }

  async write(input: {
    offset: number;
    bytes: Uint8Array;
  }): Promise<WriteOutcome> {
    this.writes.push({ offset: input.offset, length: input.bytes.byteLength });
    const scripted = this.writeOutcomes.shift();
    if (scripted !== undefined) {
      return scripted;
    }
    return {
      kind: 'accepted',
      acceptedBytes: input.bytes.byteLength,
      writtenBytes: input.offset + input.bytes.byteLength,
      nextOffset: input.offset + input.bytes.byteLength,
      continued: false,
    };
  }

  async closeStdin(input: { finalOffset: number }): Promise<StdinFenceOutcome> {
    return {
      kind: 'accepted',
      fence: 'queued',
      finalOffset: input.finalOffset,
    };
  }

  async cancel(): Promise<void> {
    this.cancelRequested = true;
    this.lastClaim?.revoke({
      code: 'OPERATION_TERMINAL',
      phase: 'running',
      message: 'the operation was cancelled',
      retryable: false,
    });
  }

  async extendDeadline(
    _claim: LaunchClaim,
    nativeDeadlineMs: number,
  ): Promise<{ accepted: boolean; nativeDeadlineMs: number }> {
    return { accepted: true, nativeDeadlineMs };
  }

  async cleanup(): Promise<CleanupFacts> {
    return this.cleanupFacts;
  }

  async release(): Promise<CleanupFacts> {
    this.releaseCalls += 1;
    return this.releaseSequence.shift() ?? this.releaseFacts;
  }

  clock(): {
    capability: { kind: 'monotonic'; suspendAware: boolean };
    nowMs(): number;
  } {
    return {
      capability: { kind: 'monotonic', suspendAware: true },
      nowMs: () => this.nativeNow,
    };
  }

  advance(milliseconds: number): void {
    this.nativeNow += milliseconds;
  }
}

export function spawnSpec(overrides: Partial<SpawnSpec> = {}): IoSpec {
  return {
    kind: 'spawn',
    program: process.execPath,
    mode: 'bytes',
    ...overrides,
  };
}

export async function harness(
  options: {
    shell?: boolean;
    byteSpawn?: boolean;
    stdin?: 'closed' | 'pipe';
    admitMode?: 'committed' | 'retained' | 'uncertain' | 'rejected';
    copy?: CopyOperationBroker;
    diagnostics?: OperationBrokerServices['diagnostics'];
    diagnosticNowMs?: () => number;
    wrapStore?: (store: OutputStore) => OutputStore;
    limitOverrides?: {
      bytes?: Partial<LimitSet['bytes']>;
      cancellation?: Partial<LimitSet['cancellation']>;
      records?: Partial<LimitSet['records']>;
    };
  } = {},
) {
  const effectiveLimits =
    options.limitOverrides === undefined
      ? limits
      : {
          ...limits,
          bytes: { ...limits.bytes, ...options.limitOverrides.bytes },
          cancellation: {
            ...limits.cancellation,
            ...options.limitOverrides.cancellation,
          },
          records: { ...limits.records, ...options.limitOverrides.records },
        };
  const directory = await mkdtemp(join(tmpdir(), 'node-repl-broker-'));
  directories.push(directory);
  const quota = new ArtifactQuota({
    installationBytes: effectiveLimits.artifacts.perInstallationBytes,
    operationBytes: effectiveLimits.artifacts.perOperationBytes,
  });
  const scripts = await DurableShellStore.open({
    directory,
    quota,
    maxRecords: effectiveLimits.records.maxRecords,
  });
  const output = await openOutputStore({
    artifactQuota: quota,
    directory,
    installationId: 'installation',
    hostId: owner.hostId,
    brokerInstance: owner.brokerInstance,
    limits: effectiveLimits,
    retryTimestamp: () => 1_000,
    backend: 'node-reference',
    version: 'test',
  });
  const admission = new FakeAdmission();
  const registry = new FakeRegistry(admission);
  registry.brokerLimits = effectiveLimits;
  registry.admitMode = options.admitMode ?? 'committed';
  const backend = new FakeBackend();
  if (options.byteSpawn === false) {
    backend.caps = { ...backend.caps, byteSpawn: false, ownership: null };
  }
  const effectiveStore =
    options.wrapStore === undefined ? output : options.wrapStore(output);
  const shell = options.shell
    ? new ManagedShellRuntime({
        store: scripts,
        engines: {
          resolve: async ({ engine }) => ({
            ok: true,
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
    ...(options.diagnosticNowMs === undefined
      ? {}
      : { diagnosticNowMs: options.diagnosticNowMs }),
    ...(options.diagnostics === undefined
      ? {}
      : { diagnostics: options.diagnostics }),
    ...(shell === undefined ? {} : { shell }),
    ...(options.copy === undefined ? {} : { copy: options.copy }),
    registry,
    admission,
    output: effectiveStore,
    backend,
  });
  return {
    broker,
    registry,
    admission,
    backend,
    output,
    store: effectiveStore,
    scripts,
    quota,
  };
}

export async function waitUntil(
  predicate: () => boolean,
  timeoutMs = 2_000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) {
      throw new Error('condition was not met in time');
    }
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

export async function completeSuccess(
  backend: FakeBackend,
  text: string,
): Promise<void> {
  await waitUntil(() => backend.spawnInput !== null);
  const input = backend.spawnInput as SpawnInput;
  const outcome = await input.onOutput('stdout', {
    offset: 0,
    bytes: new Uint8Array(Buffer.from(text, 'utf8')),
    observation: null,
  });
  expect(outcome.error).toBeNull();
  input.onProducerEnd('stdout', { kind: 'eof', finalOffset: text.length });
  input.onProducerEnd('stderr', { kind: 'eof', finalOffset: 0 });
  input.onExit({
    exitCode: 0,
    signal: null,
    atNativeMs: 2_000,
    certainty: 'proved',
  });
}

export function statusOf(
  broker: ManagedOperationBroker,
  operationId: string,
): OperationStatus {
  const result = broker.status({
    session: managedHandle,
    operation: operationId,
  });
  if (!result.ok) {
    throw result.error;
  }
  return result.value;
}

export function scriptedCloseStore(
  real: OutputStore,
  script: Array<{ complete: boolean; pending: StreamRef[] }>,
): { store: OutputStore; closeCalls: () => number } {
  let calls = 0;
  const wrapReservation = (
    reservation: OutputReservation,
  ): OutputReservation => ({
    captures: reservation.captures,
    settleAdmission: (decision) => reservation.settleAdmission(decision),
    rollbackUnsubmitted: () => reservation.rollbackUnsubmitted(),
    openSinks: (dispatch, signal) => reservation.openSinks(dispatch, signal),
    releaseAfterResolution: (record) =>
      reservation.releaseAfterResolution(record),
    closeSinks: async () => {
      calls += 1;
      const next = script.shift() ?? { complete: true, pending: [] };
      return { ok: true as const, value: next };
    },
  });
  const store: OutputStore = {
    prepare: (captures) => {
      const prepared = real.prepare(captures);
      return prepared.ok
        ? { ok: true, value: wrapReservation(prepared.value) }
        : prepared;
    },
    read: (request) => real.read(request),
    preview: (request) => real.preview(request),
    artifact: (receipt) => real.artifact(receipt),
    readArtifact: (request) => real.readArtifact(request),
    listArtifacts: (request) => real.listArtifacts(request),
    exportArtifact: (request) => real.exportArtifact(request),
    releaseArtifact: (receipt) => real.releaseArtifact(receipt),
    expireArtifacts: () => real.expireArtifacts(),
    expireCaptures: () => real.expireCaptures(),
    close: () => real.close(),
  };
  return { store, closeCalls: () => calls };
}
