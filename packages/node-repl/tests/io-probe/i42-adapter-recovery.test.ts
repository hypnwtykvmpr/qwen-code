import { expect, it } from 'vitest';
import path from 'node:path';

import { NativeProcessBackend } from '../../src/io/native-process-backend.js';
import type {
  OwnershipBootstrap,
  OwnershipSnapshot,
} from '../../src/io/native-ownership.js';
import type { LaunchClaim } from '../../src/io/process-contract.js';
import type {
  PipelineDeadlineFact,
  PipelineLaunchConfig,
  PipelineStageExitFact,
} from '../../src/io/pipeline-contract.js';
import type { PipelineConsumerFact } from '../../src/io/pipeline-consumer-contract.js';
import { createDefaultLimits } from '../../src/io/limits.js';
import type { Owner } from '../../src/io/types.js';
import { FRAME_TYPE, type Frame } from '../../src/io/frame-codec.js';

const owner: Owner = {
  hostId: 'host',
  brokerInstance: 'broker',
  sessionId: 's-11111111-1111-1111-1111-111111111111',
  generation: 3,
};

const fakeBootstrap = (
  kind: string,
  overrides: Partial<OwnershipBootstrap> = {},
): OwnershipBootstrap =>
  ({
    kind: 'native-win32',
    build: {
      version: '0.26.0',
      target: 'win32',
      arch: 'x64',
      targetTriple: 'x86_64-pc-windows-msvc',
      nodeApiFloor: 8,
    },
    manifest: {
      target: 'win32',
      arch: 'x64',
      nodeApiFloor: 8,
      buildVersion: '0.26.0',
      protocolVersion: '1.0',
      addon: { file: 'ownership.node', sha256: 'a'.repeat(64) },
      worker: { file: 'node-repl-io-worker.exe', sha256: 'b'.repeat(64), kind },
      runtime: { msvc: 'dynamic' },
    },
    workerPath: path.resolve('missing-worker.exe'),
    claim: () => ({ ok: false, code: 'NATIVE_ERROR', message: 'unused' }),
    start: () => ({ ok: false, code: 'NATIVE_ERROR', message: 'unused' }),
    revoke: () => null,
    snapshot: () => null,
    close: () => null,
    subscribe: () => () => undefined,
    stats: () => ({
      activeEntries: 0,
      pendingLaunches: 0,
      nativeUsers: 0,
      intake: true,
    }),
    monotonicMillis: () => 1,
    ...overrides,
  }) as unknown as OwnershipBootstrap;

const ownershipSnapshot = (
  cleanup: OwnershipSnapshot['cleanup'],
): OwnershipSnapshot => ({
  token: 'token',
  version: 1,
  state: 'closed',
  revoked: false,
  closing: false,
  transition: 'closed',
  owner: {
    hostId: 'host',
    brokerInstance: 'broker',
    sessionId: 'session',
    generation: 3,
  },
  workerIncarnation: 'inc',
  incarnationEpoch: 1,
  workerPid: 10,
  outerJobActiveProcesses: 0,
  operationChildPid: null,
  contained: true,
  handshake: null,
  error: null,
  cleanup,
});

const PROVED_CLEANUP = {
  termination: 'observed' as const,
  jobEmptiness: 'empty' as const,
  pendingIo: 'none' as const,
  finalization: 'complete' as const,
  certainty: 'proved' as const,
};

async function waitUntil(
  predicate: () => boolean,
  timeoutMs = 1_000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) {
      throw new Error('condition was not met in time');
    }
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

const pipelineConfig = (
  overrides: Partial<PipelineLaunchConfig> = {},
): PipelineLaunchConfig => ({
  owner,
  configVersion: 1,
  stages: [
    {
      index: 0,
      program: 'stage-a.exe',
      argv: ['--one'],
      cwd: path.resolve('fixture'),
      env: { A: '1' },
      stderr: {},
      deadlineNativeMs: null,
    },
    {
      index: 1,
      program: 'stage-b.exe',
      argv: [],
      cwd: path.resolve('fixture'),
      env: { B: '2' },
      stderr: {},
      deadlineNativeMs: null,
    },
  ],
  stdin: 'pipe',
  output: {},
  limits: createDefaultLimits(),
  ...overrides,
});

const pipelineReserveAck = (
  stageDeadlines = false,
  consumer = false,
  stageCount = 2,
) => {
  const stages = Array.from({ length: stageCount }, (_unused, index) => ({
    index,
    stdin: 10 + 3 * index,
    stdout: 11 + 3 * index,
    stderr: 12 + 3 * index,
  }));
  const first = stages[0]!;
  const last = stages[stageCount - 1]!;
  return {
    accepted: true,
    operationId: 'op',
    reservationId: 7,
    workerIncarnation: 'inc',
    ...(stageDeadlines ? { pipelineStageDeadlines: 1 } : {}),
    ...(consumer ? { pipelineConsumerRelay: 1 } : {}),
    graph: { kind: 'pipeline', stages },
    streams: { stdin: first.stdin, stdout: last.stdout, stderr: first.stderr },
    outputCredit: {
      stdout: { producerBufferedBytes: 65_536, maxBatchBytes: 65_536 },
      stderr: stages.map((stage) => ({
        stageIndex: stage.index,
        producerBufferedBytes: 65_536,
        maxBatchBytes: 65_536,
      })),
    },
  };
};

const cleanupMessage = (requestId: string) => ({
  v: 1,
  epoch: 1,
  kind: 'cleanup',
  requestId,
  operationId: 'op',
  cleanup: {
    termination: 'observed',
    jobEmptiness: 'empty',
    pendingIo: 'none',
    finalization: 'complete',
    certainty: 'proved',
  },
});

function pipelineHarness(
  clock: () => number = () => 1,
  stageDeadlines = false,
  consumer = false,
  stageCount = 2,
) {
  const bootstrap = fakeBootstrap('native-worker', { monotonicMillis: clock });
  bootstrap.manifest.worker.pipeline = true;
  if (stageDeadlines) bootstrap.manifest.worker.pipelineStageDeadlines = 1;
  if (consumer) bootstrap.manifest.worker.pipelineConsumerRelay = 1;
  const backend = new NativeProcessBackend({ owner, bootstrap });
  const sent: Array<{ kind: string; payload: Record<string, unknown> }> = [];
  const internals = backend as unknown as {
    startPromise: Promise<void> | null;
    workerIncarnation: string | null;
    epoch: number;
    control: unknown;
    data: unknown;
    onStatus(payload: Buffer): void;
    onControlFrame(frame: Frame): void;
    onDataFrame(frame: Frame): void;
    operations: Map<string, unknown>;
    reservations: Map<string, unknown>;
    settle(id: string, message: Record<string, unknown>): void;
    failAll(reason: Record<string, unknown>, role?: 'control' | 'data'): void;
    reservationOwnsNumber(number: number): boolean;
  };
  internals.startPromise = Promise.resolve();
  internals.workerIncarnation = 'inc';
  internals.epoch = 1;
  internals.data = { readableHighWaterMark: 16_384 };
  let syncReplies = false;
  let failSpawnWrites = false;
  const replies = new Map<string, Record<string, unknown>>([
    ['reserve', pipelineReserveAck(stageDeadlines, consumer, stageCount)],
    [
      'spawn-pipeline',
      {
        accepted: true,
        stages: Array.from({ length: stageCount }, (_unused, index) => ({
          index,
          state: 'launched',
          error: null,
        })),
      },
    ],
  ]);
  internals.control = {
    readableHighWaterMark: 16_384,
    writableLength: 0,
    write: (
      _type: number,
      _direction: string,
      _stream: number,
      _offset: number,
      payload: Buffer,
    ) => {
      const message = JSON.parse(payload.toString('utf8')) as Record<
        string,
        unknown
      > & {
        kind?: string;
        requestId?: string;
      };
      sent.push({ kind: String(message.kind), payload: message });
      if (message.kind === 'spawn-pipeline' && failSpawnWrites) {
        throw new Error('control transport lost');
      }
      if (message.kind === 'release' && typeof message.requestId === 'string') {
        const requestId = message.requestId;
        queueMicrotask(() =>
          internals.onStatus(
            Buffer.from(JSON.stringify(cleanupMessage(requestId))),
          ),
        );
        return;
      }
      if (message.kind === 'cleanup-query') {
        queueMicrotask(() =>
          internals.onStatus(
            Buffer.from(
              JSON.stringify({
                ...cleanupMessage('query'),
                requestId: undefined,
              }),
            ),
          ),
        );
        return;
      }
      const reply = replies.get(String(message.kind));
      if (reply !== undefined && typeof message.requestId === 'string') {
        const requestId = message.requestId;
        const send = () =>
          internals.settle(requestId, {
            ...reply,
            operationId: 'op',
            requestId,
          });
        if (syncReplies) send();
        else queueMicrotask(send);
      }
    },
  };
  return {
    backend,
    sent,
    replies,
    internals,
    setSyncReplies(value: boolean) {
      syncReplies = value;
    },
    setFailSpawnWrites(value: boolean) {
      failSpawnWrites = value;
    },
  };
}

async function allocatePipeline(
  harness: ReturnType<typeof pipelineHarness>,
  config: PipelineLaunchConfig = pipelineConfig(),
): Promise<{
  claim: LaunchClaim;
  allocation: Awaited<
    ReturnType<NativeProcessBackend['allocatePipelineStreams']>
  >;
}> {
  const claim = harness.backend.claim(
    owner,
    'op',
    'request',
    new AbortController().signal,
  );
  const allocation = await harness.backend.allocatePipelineStreams!(
    claim,
    config,
  );
  return { claim, allocation };
}

async function spawned(
  harness: ReturnType<typeof pipelineHarness>,
  onOutput: (
    stream: number,
    batch: { bytes: Uint8Array },
  ) => Promise<{ acceptedBytes: number; error: null }>,
  config: PipelineLaunchConfig = pipelineConfig(),
) {
  const { claim, allocation } = await allocatePipeline(harness, config);
  const ends: Array<{ stream: number; offset: number; kind: string }> = [];
  const failures: string[] = [];
  const deadlines: PipelineDeadlineFact[] = [];
  const exits: PipelineStageExitFact[] = [];
  const cleanups: unknown[] = [];
  const consumer: PipelineConsumerFact[] = [];
  const finalExits: Array<{ exitCode: number | null; atNativeMs: number }> = [];
  await harness.backend.spawnPipeline!({
    claim,
    config,
    streams: allocation,
    input: { maxWriteBytes: 65_536, highWaterMark: 65_536, overshoot: 0 },
    deadlineNativeMs: 10_000,
    onOutput,
    onProducerEnd: (streamNumber, end) =>
      ends.push({
        stream: streamNumber,
        kind: end.kind,
        offset: end.kind === 'eof' ? end.finalOffset : end.observedOffset,
      }),
    onStageExit: (fact) => exits.push(fact),
    onExit: (fact) =>
      finalExits.push({ exitCode: fact.exitCode, atNativeMs: fact.atNativeMs }),
    onDeadline: (fact) => deadlines.push(fact),
    onCleanup: (facts) => cleanups.push(facts),
    onFailure: (reason) => failures.push(reason.code),
    onConsumerFact: (fact) => consumer.push(fact),
  });
  return {
    claim,
    allocation,
    ends,
    failures,
    deadlines,
    exits,
    cleanups,
    consumer,
    finalExits,
  };
}

const consumerPipelineConfig = (
  stageCount = 3,
  overrides: Partial<PipelineLaunchConfig> = {},
): PipelineLaunchConfig =>
  pipelineConfig({
    stages: Array.from({ length: stageCount }, (_unused, index) => ({
      index,
      program: `stage-${index}.exe`,
      argv: [],
      cwd: path.resolve('fixture'),
      env: {},
      stderr: {},
      deadlineNativeMs: null,
    })),
    completion: 'consumer',
    ...overrides,
  });

const consumerEof = (edgeIndex: number) => ({
  kind: 'producer-eof',
  operationId: 'op',
  atNativeMs: 10,
  edgeIndex,
  readPrefix: 5,
  retainedBytes: 0,
});

const consumerSettlement = (edgeIndex: number) => ({
  kind: 'relay-settlement',
  operationId: 'op',
  atNativeMs: 12,
  edgeIndex,
  state: 'settled',
  readPrefix: 5,
  writtenPrefix: 5,
  retainedBytes: 0,
  discarded: [],
  error: null,
});

const consumerDecision = (sequence: number, cut: number) => ({
  kind: 'retirement',
  operationId: 'op',
  atNativeMs: 20 + sequence,
  sequence,
  cutConsumerStageIndex: cut,
  edgeIndex: cut - 1,
  reason: 'consumer-success',
  affectedPrefix: Array.from({ length: cut }, (_unused, index) => index),
  targets: [
    {
      stageIndex: sequence - 1,
      root: sequence === 1 ? ('live' as const) : ('exited' as const),
    },
  ],
  consumerExit: { exitCode: 0, atNativeMs: 9 - sequence, certainty: 'proved' },
});

const consumerStop = (
  decisionSequence: number,
  stageIndex: number,
  revision: number,
  overrides: Record<string, unknown> = {},
) => ({
  kind: 'retirement-stop',
  operationId: 'op',
  atNativeMs: 25 + revision,
  decisionSequence,
  stageIndex,
  scope: 'stage-job',
  method: 'terminate-job',
  revision,
  status: 'completed',
  error: null,
  ...overrides,
});

const terminalRow = (
  index: number,
  atNativeMs: number,
  overrides: Record<string, unknown> = {},
) => ({
  index,
  launched: true,
  exitCode: 0,
  signal: null,
  atNativeMs,
  certainty: 'proved',
  terminated: false,
  timedOut: false,
  counters: { stdin: null, stdout: null, stderr: null },
  ...overrides,
});

const sendConsumer = (
  harness: ReturnType<typeof pipelineHarness>,
  fact: Record<string, unknown>,
) => harness.internals.onStatus(Buffer.from(JSON.stringify(fact)));

const sendTerminal = (
  harness: ReturnType<typeof pipelineHarness>,
  record: Record<string, unknown>,
) => {
  const payload = Buffer.from(
    JSON.stringify({
      v: 1,
      epoch: 1,
      kind: 'terminal-record',
      operationId: 'op',
      ...record,
    }),
  );
  harness.internals.onControlFrame({
    header: {
      frameType: FRAME_TYPE.TERMINAL_RECORD,
      direction: 'out',
      streamNumber: 0,
      byteOffset: 0,
      payloadLength: payload.length,
      incarnationEpoch: 1,
    },
    payload,
  } as never);
};

const acceptOutput = async () => ({ acceptedBytes: 0, error: null });

const auditEmpty = () => ({
  producerEofs: [],
  closures: [],
  settlements: [],
  retirements: [],
  stops: [],
});
const auditRecord = () => ({
  stagesComplete: true,
  exitCode: 0,
  stages: [terminalRow(0, 30), terminalRow(1, 8)],
  cleanup: {
    jobEmptiness: 'empty',
    pendingIo: 'none',
    finalization: 'complete',
    certainty: 'proved',
  },
  consumer: {
    ...auditEmpty(),
    producerEofs: [consumerEof(0)],
    settlements: [consumerSettlement(0)],
  },
});
const auditEmit = (probe: string, facts: object) =>
  process.stdout.write(JSON.stringify({ probe, ...facts }) + '\n');
const auditChannel = (h: ReturnType<typeof pipelineHarness>) =>
  h.internals.operations.get('op') as {
    terminal: boolean;
    cleanup: unknown;
    pipeline: {
      consumerLedger: { snapshot(): { settlements: unknown[] } };
      launchComplete: boolean;
      launched: Set<number>;
      stageExits: Map<number, unknown>;
      launchFacts: unknown[];
      pendingEvents: unknown[];
    };
  };

async function auditStart(h: ReturnType<typeof pipelineHarness>) {
  const config = consumerPipelineConfig(2);
  const { claim, allocation } = await allocatePipeline(h, config);
  const events: string[] = [];
  const failures: string[] = [];
  const cleanups: unknown[] = [];
  const launches: unknown[] = [];
  const pending = h.backend.spawnPipeline!({
    claim,
    config,
    streams: allocation,
    input: { maxWriteBytes: 65_536, highWaterMark: 65_536, overshoot: 0 },
    deadlineNativeMs: 10_000,
    onOutput: acceptOutput,
    onProducerEnd: () => undefined,
    onStageExit: (fact) => events.push(`exit:${fact.stageIndex}`),
    onStageLaunch: (fact) => {
      launches.push(fact);
      events.push(`launch:${fact.stageIndex}:${fact.state}`);
    },
    onConsumerFact: (fact) => events.push(fact.kind),
    onExit: () => events.push('final'),
    onDeadline: () => events.push('deadline'),
    onCleanup: (facts) => cleanups.push(facts),
    onFailure: (reason) => failures.push(reason.code),
  });
  return { claim, pending, events, failures, cleanups, launches };
}

it('recovery audit maps the same native error on terminal replay as live STATUS', async () => {
  const h = pipelineHarness(() => 1, false, true);
  const produced = await spawned(h, acceptOutput, consumerPipelineConfig(2));
  const failed = {
    ...consumerSettlement(0),
    state: 'failed',
    writtenPrefix: 4,
    discarded: [{ from: 4, to: 5 }],
    error: {
      code: 'NATIVE_BROKEN',
      phase: 'read',
      message: 'relay broke',
      retryable: false,
    },
  };
  const record = auditRecord();
  sendTerminal(h, {
    ...record,
    consumer: {
      ...auditEmpty(),
      producerEofs: [consumerEof(0)],
      settlements: [failed],
    },
  });
  auditEmit('terminal-native-error', {
    failures: produced.failures,
    delivered: produced.consumer,
    cleanup: produced.cleanups,
  });
  expect(produced.failures).toEqual([]);
  expect(produced.consumer).toContainEqual(
    expect.objectContaining({
      kind: 'relay-settlement',
      error: expect.objectContaining({
        code: 'NATIVE_ERROR',
        nativeCode: 'NATIVE_BROKEN',
      }),
    }),
  );
});

it.each(['certainty', 'pendingIo'])(
  'recovery audit rejects malformed cleanup %s before commit',
  async (field) => {
    const h = pipelineHarness(() => 1, false, true);
    const produced = await spawned(h, acceptOutput, consumerPipelineConfig(2));
    const record = auditRecord();
    sendTerminal(h, {
      ...record,
      cleanup: { ...record.cleanup, [field]: 'invalid-value' },
    });
    auditEmit(`cleanup-${field}`, {
      failures: produced.failures,
      consumerCount: produced.consumer.length,
      exits: produced.exits.length,
      cleanup: produced.cleanups,
      retainedSettlements:
        auditChannel(h).pipeline.consumerLedger.snapshot().settlements.length,
    });
    expect(produced.failures).toContain('PROTOCOL_VIOLATION');
    expect(produced.consumer).toEqual([]);
    expect(produced.exits).toEqual([]);
    expect(produced.cleanups).toEqual([]);
    expect(
      auditChannel(h).pipeline.consumerLedger.snapshot().settlements,
    ).toEqual([]);
  },
);

it('recovery audit rejects raw launch rows contradicting a prior failed stage', async () => {
  const h = pipelineHarness(() => 1, false, true);
  const launchError = {
    code: 'NATIVE_ERROR',
    phase: 'launch',
    message: 'stage launch failed',
    retryable: false,
  };
  h.replies.set('spawn-pipeline', {
    accepted: false,
    error: launchError,
    stages: [
      { index: 0, state: 'launched', error: null },
      { index: 1, state: 'failed', error: launchError },
    ],
  });
  const observed = await auditStart(h);
  await expect(observed.pending).rejects.toMatchObject({
    code: 'NATIVE_ERROR',
  });
  observed.events.length = 0;
  sendTerminal(h, auditRecord());
  auditEmit('partial-launch-contradiction', {
    failures: observed.failures,
    events: observed.events,
    launchComplete: auditChannel(h).pipeline.launchComplete,
    launchFacts: auditChannel(h).pipeline.launchFacts,
  });
  expect(observed.failures).toContain('PROTOCOL_VIOLATION');
  expect(observed.events).toEqual([]);
  expect(auditChannel(h).pipeline.launchComplete).toBe(false);
});

it('recovery audit orders retained undelivered target exits after recovered decisions', async () => {
  const h = pipelineHarness(() => 1, false, true);
  h.replies.delete('spawn-pipeline');
  const observed = await auditStart(h);
  await waitUntil(() => h.sent.some((item) => item.kind === 'spawn-pipeline'));
  sendConsumer(h, {
    kind: 'stage-exit',
    operationId: 'op',
    stageIndex: 0,
    exitCode: 7,
    signal: null,
    atNativeMs: 30,
    certainty: 'proved',
    terminated: true,
    timedOut: false,
  });
  const record = auditRecord();
  sendTerminal(h, {
    ...record,
    stages: [
      terminalRow(0, 30, { exitCode: 7, terminated: true }),
      terminalRow(1, 8),
    ],
    consumer: {
      ...record.consumer,
      retirements: [consumerDecision(1, 1)],
      stops: [consumerStop(1, 0, 6)],
    },
  });
  const request = h.sent.find((item) => item.kind === 'spawn-pipeline')!;
  h.internals.settle(String(request.payload['requestId']), {
    accepted: true,
    operationId: 'op',
    requestId: request.payload['requestId'],
    stages: [
      { index: 0, state: 'launched', error: null },
      { index: 1, state: 'launched', error: null },
    ],
  });
  await observed.pending;
  auditEmit('retained-undelivered-exit-order', {
    events: observed.events,
    failures: observed.failures,
  });
  expect(observed.failures).toEqual([]);
  expect(observed.events.indexOf('retirement')).toBeLessThan(
    observed.events.indexOf('exit:0'),
  );
});

it('recovery audit keeps generic cleanup pending when a target has no stop fact', async () => {
  const h = pipelineHarness(() => 1, false, true);
  const produced = await spawned(h, acceptOutput, consumerPipelineConfig(2));
  const record = auditRecord();
  sendTerminal(h, {
    ...record,
    consumer: { ...record.consumer, retirements: [consumerDecision(1, 1)] },
  });
  auditEmit('missing-target-stop', {
    failures: produced.failures,
    cleanup: produced.cleanups,
    sentRelease: h.sent.filter((item) => item.kind === 'release').length,
  });
  expect(produced.failures).toEqual([]);
  expect(produced.cleanups).toEqual([
    expect.objectContaining({ complete: false, certainty: 'uncertain' }),
  ]);
});

it('recovery audit permits teardown after exact worker retirement without fabricating consumer facts', async () => {
  const h = pipelineHarness(() => 1, false, true);
  const produced = await spawned(h, acceptOutput, consumerPipelineConfig(2));
  const internal = h.backend as unknown as {
    bootstrap: OwnershipBootstrap;
    workerToken: string | null;
    ownerProof: OwnershipSnapshot | null;
    control: unknown;
    data: unknown;
    watchOwner(token: string): void;
  };
  let listener:
    | ((token: string, snapshot: OwnershipSnapshot) => void)
    | undefined;
  internal.bootstrap.subscribe = (callback) => {
    listener = callback;
    return () => undefined;
  };
  internal.workerToken = 'token';
  internal.watchOwner('token');
  listener!('token', ownershipSnapshot(PROVED_CLEANUP));
  expect(internal.ownerProof).not.toBeNull();
  internal.control = null;
  internal.data = null;
  const result = await h.backend.release(produced.claim);
  auditEmit('exact-worker-retirement', {
    release: result,
    ownerProved: internal.ownerProof !== null,
    operationRetained: h.internals.operations.has('op'),
    reservationRetained: h.internals.reservations.has('op'),
    consumer: produced.consumer,
  });
  expect(result).toMatchObject({ complete: true, certainty: 'proved' });
  expect(h.internals.operations.has('op')).toBe(false);
  expect(h.internals.reservations.has('op')).toBe(false);
  expect(produced.consumer).toEqual([]);
});
