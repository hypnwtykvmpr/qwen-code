import { readFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';
import {
  NativeProcessBackend,
  mapCleanupFacts,
  normalizeTerminalExchange,
  parseEscalation,
} from './native-process-backend.js';
import {
  parsePipelineSpawnReply,
  parsePipelineStageExit,
  validatePipelineReserveAck,
} from './native-pipeline-protocol.js';
import {
  parseTerminalSnapshot,
  validateTerminalEndFrame,
  validateTerminalResizeAck,
  validateTerminalReserveAck,
  validateTerminalSpawnAck,
  validateTerminalCloseAck,
  validateTerminalStdinCloseAck,
} from './native-terminal-protocol.js';
import {
  NativeEndpointBindings,
  type EndpointControl,
} from './native-endpoint-bindings.js';

const here = path.dirname(fileURLToPath(import.meta.url));
const frames = JSON.parse(
  readFileSync(
    path.resolve(here, '../../tests/io/fixtures/unix-worker-frames.json'),
    'utf8',
  ),
) as Record<string, Record<string, unknown>>;

const owner = {
  hostId: 'h',
  brokerInstance: 'b',
  sessionId: 's',
  generation: 4,
};

interface PrivateValidators {
  validateHello(this: unknown, hello: Record<string, unknown>): void;
  validateOpen(
    this: unknown,
    open: Record<string, unknown>,
    channel: unknown,
  ): { code: string } | null;
  onStatus(this: unknown, payload: Buffer): void;
}

const proto = NativeProcessBackend.prototype as unknown as PrivateValidators;

function pipelineChannel() {
  return {
    operationId: 'op',
    owner,
    terminalMode: null,
    pipeline: {
      streams: { exposed: { stdin: { streamNumber: 3 } } },
      readers: new Map([
        [7, { direction: 'stdout' }],
        [8, { direction: 'stderr' }],
      ]),
    },
  };
}

function openError(open: Record<string, unknown>): { code: string } | null {
  return proto.validateOpen.call(
    { workerIncarnation: 'inc' },
    open,
    pipelineChannel(),
  );
}

function clone(value: Record<string, unknown>): Record<string, unknown> {
  return JSON.parse(JSON.stringify(value)) as Record<string, unknown>;
}

// A byte operation has no pipeline and no terminal; the status handler reaches
// its exit branch and calls exactly the two channel callbacks below.
function byteExitFrame(frame: Record<string, unknown>) {
  const exits: Array<Record<string, unknown>> = [];
  const failures: Array<{ code: string }> = [];
  const backend = Object.assign(
    Object.create(NativeProcessBackend.prototype) as object,
    {
      options: {},
      // The exit branch records a natural exit before it calls the channel;
      // this prototype-only harness owns that set, exactly as the constructor
      // would.
      naturalExits: new Set<string>(),
      operations: new Map([
        [
          'op',
          {
            operationId: 'op',
            terminalMode: null,
            exitMerged: false,
            pipeline: null,
            onExit: (fact: Record<string, unknown>) => exits.push(fact),
            onFailure: (failure: { code: string }) => failures.push(failure),
          },
        ],
      ]),
    },
  );
  proto.onStatus.call(backend, Buffer.from(JSON.stringify(frame)));
  return { exits, failures };
}

const terminalExpectation = {
  epoch: 9,
  requestId: 'rt',
  operationId: 'opt',
  workerIncarnation: 'inc',
  geometry: { cols: 100, rows: 30 },
  dataFrameMax: 262_144,
  socketHighWaterMark: 16_384,
};

function terminalReserve(frame: Record<string, unknown>) {
  return validateTerminalReserveAck(frame, terminalExpectation);
}

const spawnExpectation = {
  epoch: 9,
  requestId: 'st',
  operationId: 'opt',
  reservationId: 1,
  streams: { input: 3, output: 4 },
  inputSource: 'pipe' as const,
  geometry: { cols: 100, rows: 30 },
  deadlineNativeMs: 60_000,
};

// The broker normalizes every terminal-bearing reply before any pure parser
// sees it; run the frames through that exact normalizer, with the scope a Unix
// worker declares, instead of a copied projection.
function projectedTerminal(frame: Record<string, unknown>) {
  const normalized = normalizeTerminalExchange(clone(frame), 'process-group');
  if (normalized === null)
    throw new Error('frame is not an exact terminal exchange');
  return normalized.value;
}

function terminalChannel() {
  return {
    operationId: 'opt',
    owner,
    pipeline: null,
    terminalMode: {
      allocation: {
        input: { streamNumber: 3 },
        output: { streamNumber: 4 },
      },
    },
  };
}

const terminalSnapshotContext = {
  streams: { input: 3, output: 4 },
  inputSource: 'pipe' as const,
  deadlineNativeMs: 60_000,
};

const stdinCloseExpectation = {
  epoch: 9,
  operationId: 'opt',
  reservationId: 1,
  streams: { input: 3, output: 4 },
  inputSource: 'pipe' as const,
  deadlineNativeMs: 60_000,
  streamNumber: 3,
  direction: 'in' as const,
  drainDeadlineNativeMs: 5_000,
};

function terminalEnd(frame: Record<string, unknown>) {
  return validateTerminalEndFrame(frame, {
    epoch: 9,
    operationId: 'opt',
    streamNumber: 4,
    header: {
      direction: 'out',
      streamNumber: 4,
      byteOffset: 12,
      incarnationEpoch: 9,
    },
  });
}

function terminalSnapshotOf(frame: Record<string, unknown>) {
  const projected = projectedTerminal(frame);
  const parsed = parseTerminalSnapshot(
    projected['terminal'],
    terminalSnapshotContext,
  );
  return parsed;
}

function terminalClose(
  frame: Record<string, unknown>,
  requestId: string,
  streamNumber: number,
  direction: 'in' | 'out' | null,
  finalOffset: number | null,
) {
  return validateTerminalCloseAck(projectedTerminal(frame), {
    ...stdinCloseExpectation,
    requestId,
    streamNumber,
    direction,
    finalOffset,
  });
}

function terminalResize(
  frame: Record<string, unknown>,
  requestId: string,
  geometry: { cols: number; rows: number },
) {
  return validateTerminalResizeAck(projectedTerminal(frame), {
    ...stdinCloseExpectation,
    requestId,
    geometry,
  });
}

function stdinClose(
  frame: Record<string, unknown>,
  requestId: string,
  finalOffset: number,
) {
  return validateTerminalStdinCloseAck(projectedTerminal(frame), {
    ...stdinCloseExpectation,
    requestId,
    finalOffset,
  });
}

function terminalOpenError(open: Record<string, unknown>) {
  return proto.validateOpen.call(
    { workerIncarnation: 'inc' },
    open,
    terminalChannel(),
  );
}

const CLEANUP_LEAVES = {
  termination: ['not-requested', 'requested', 'observed'],
  jobEmptiness: ['unknown', 'active', 'empty'],
  pendingIo: ['none', 'pending'],
  finalization: ['pending', 'complete'],
  certainty: ['pending', 'uncertain', 'proved'],
} as const;

// The five raw cleanup leaves plus the declared scope, read straight off a frame
// so a test can assert the wire bytes themselves; agreement between outer and
// snapshot leaves is judged by the real normalizeTerminalExchange below.
function cleanupView(value: unknown): Record<string, unknown> | null {
  if (typeof value !== 'object' || value === null || Array.isArray(value))
    return null;
  const source = value as Record<string, unknown>;
  const view: Record<string, unknown> = { scope: source['scope'] ?? null };
  for (const key of Object.keys(CLEANUP_LEAVES) as Array<
    keyof typeof CLEANUP_LEAVES
  >) {
    const leaf = source[key];
    if (
      typeof leaf !== 'string' ||
      !(CLEANUP_LEAVES[key] as readonly string[]).includes(leaf)
    )
      return null;
    view[key] = leaf;
  }
  return view;
}

function sameLeaves(
  left: Record<string, unknown>,
  right: Record<string, unknown>,
): boolean {
  return Object.keys(left).every(
    (key) => JSON.stringify(left[key]) === JSON.stringify(right[key]),
  );
}

/** One terminal cleanup answer: a cleanup frame whose outer leaves are its own. */
function terminalAnswerIsSound(
  frame: Record<string, unknown>,
  requestId: string | null,
): boolean {
  if (frame['kind'] !== 'cleanup' || frame['found'] !== true) return false;
  const declared = frame['requestId'];
  if (requestId === null ? declared !== undefined : declared !== requestId)
    return false;
  const outer = cleanupView(frame['cleanup']);
  const snapshot = frame['terminal'] as Record<string, unknown> | undefined;
  if (outer === null || snapshot === undefined) return false;
  if (cleanupView(snapshot['cleanup']) === null) return false;
  // The broker rejects an exchange whose outer leaves disagree with the
  // snapshot's own; use that exact rule.
  if (normalizeTerminalExchange(clone(frame), 'process-group') === null)
    return false;
  return terminalSnapshotOf(frame).ok;
}

/** One terminal record: cause and error are its own decision's. */
function terminalRecordIsSound(frame: Record<string, unknown>): boolean {
  if (frame['kind'] !== 'terminal-record') return false;
  const snapshot = frame['terminal'] as Record<string, unknown> | undefined;
  if (snapshot === undefined) return false;
  if (
    cleanupView(frame['cleanup']) === null ||
    cleanupView(snapshot['cleanup']) === null ||
    normalizeTerminalExchange(clone(frame), 'process-group') === null
  )
    return false;
  const decision = snapshot['decision'];
  if (typeof decision !== 'object' || decision === null) return false;
  const cause = frame['cause'];
  if (cause !== (decision as Record<string, unknown>)['cause']) return false;
  if (
    cause === 'failed' &&
    !sameLeaves(
      { error: frame['error'] },
      { error: (decision as Record<string, unknown>)['error'] },
    )
  )
    return false;
  return terminalSnapshotOf(frame).ok;
}

describe('unix worker frames against the real TS validators', () => {
  it('accepts the hello through validateHello', () => {
    // The hello path writes the facts it reads, so it needs a real prototype
    // behind the fake rather than a bare options bag.
    const helloHost = Object.assign(
      Object.create(NativeProcessBackend.prototype) as object,
      { options: { owner }, bootstrap: null, workerLimits: null },
    );
    expect(() =>
      proto.validateHello.call(helloHost, frames['hello']!),
    ).not.toThrow();
    const capabilities = frames['hello']!['capabilities'] as Record<
      string,
      unknown
    >;
    // Only the Linux artifact serves terminal v1, so this frame declares it and
    // explains no omission.
    expect(capabilities['terminal']).toBe(true);
    // The one-way adapter is declared by the worker that serves it, never
    // inferred from a manifest or from the shipped artifact.
    expect(capabilities['oneWayPipes']).toBe(true);
    expect(capabilities['detail']).not.toContain('not served');
  });

  it('accepts every pipeline OPEN with its exact kind and direction', () => {
    expect(openError(frames['pipelineOpenStdout']!)).toBeNull();
    expect(openError(frames['pipelineOpenStderr']!)).toBeNull();
    expect(openError(frames['pipelineOpenStdin']!)).toBeNull();
  });

  it('accepts the reserve acknowledgement through validatePipelineReserveAck', () => {
    const parsed = validatePipelineReserveAck(frames['pipelineReserveAck']!, {
      operationId: 'op',
      workerIncarnation: 'inc',
      stageCount: 2,
      stdinMode: 'pipe',
      dataFrameMax: 262_144,
      socketHighWaterMark: 16_384,
      stageDeadlines: false,
    });
    expect(parsed.ok).toBe(true);
    if (parsed.ok) expect(parsed.value.stages).toHaveLength(2);
  });

  it('accepts the spawn acknowledgement and stage exit through their parsers', () => {
    expect(parsePipelineSpawnReply(frames['pipelineSpawnAck']!, 2).ok).toBe(
      true,
    );
    expect(parsePipelineStageExit(frames['stageExit']!, 2, false).ok).toBe(
      true,
    );
  });

  it('keeps the close acknowledgement fields the backend consumes', () => {
    const close = frames['closeAck']!;
    expect(close['kind']).toBe('close-ack');
    expect(close['finalOffset']).toBe(0);
    expect(close['acceptedBytes']).toBe(0);
    expect(close['writtenBytes']).toBe(0);
  });

  it('keeps the cleanup and release frames well formed', () => {
    expect(frames['cleanup']!['kind']).toBe('cleanup');
    // A release answer is a cleanup frame: the broker resolves its release
    // waiter nowhere else (native-process-backend.ts onStatus cleanup branch).
    expect(frames['releaseAnswer']!['kind']).toBe('cleanup');
    expect(typeof frames['releaseAnswer']!['requestId']).toBe('string');
    expect(frames['releaseAnswer']!['found']).toBe(true);
    // The broker's own mapping consumes the release answer's cleanup facts.
    expect(
      mapCleanupFacts(
        frames['releaseAnswer']!['cleanup'],
        'op',
        'process-group',
      ),
    ).toEqual({
      scope: 'process-group',
      complete: false,
      certainty: 'uncertain',
      pending: ['op'],
      // The answer carries all four predicate leaves, so their breakdown is
      // exposed; an uncertain certainty still keeps completion unproved.
      predicates: {
        termination: 'not-requested',
        ownedScope: 'unknown',
        pendingIo: 'none',
        finalization: 'pending',
      },
    });
    expect(frames['pipeListenAck']!['kind']).toBe('pipe-listen-ack');
    // A FIFO listen answers with its single direction and the listener
    // identity the request named, so the listener check holds unchanged.
    const fifo = frames['pipeFifoListenAck']!;
    expect(fifo['kind']).toBe('pipe-listen-ack');
    expect(fifo['listenerId']).toBe('lf');
    expect(fifo['direction']).toBe('read');
    expect(fifo['resolved']).toEqual({
      kind: 'fifo',
      path: '/run/user/1000/nr-f.fifo',
      direction: 'read',
    });
    expect(frames['pipeOpen']!['kindName']).toBe('endpoint-source');
  });

  it('binds the endpoint OPEN through the broker endpoint validator', async () => {
    const golden = frames['pipeOpen']!;
    expect(golden['owner']).toEqual(owner);
    expect(golden['workerIncarnation']).toBe('inc');
    expect(golden['operationId']).toBeNull();
    const state: { bindings: NativeEndpointBindings | null } = {
      bindings: null,
    };
    const control: EndpointControl = {
      owner,
      now: () => 10,
      start: async () => undefined,
      incarnation: () => 'inc',
      request: async (payload) => {
        const error = state.bindings!.onOpen(clone(golden));
        if (error !== null) throw error;
        return {
          ...payload,
          accepted: true,
          streams: { out: golden['streamNumber'] },
        };
      },
      numberInUse: () => false,
    };
    state.bindings = new NativeEndpointBindings(control);
    const input = {
      owner,
      requestId: 'r',
      endpointId: golden['endpointId'] as string,
      directions: ['out' as const],
      signal: new AbortController().signal,
      deadlineNativeMs: 100,
    };
    await expect(state.bindings.open(input)).resolves.toEqual({
      streamNumber: 3,
      workerIncarnation: 'inc',
    });

    // Without either field the same OPEN is refused.
    for (const field of ['owner', 'workerIncarnation']) {
      const stripped = clone(golden);
      delete stripped[field];
      const refusing = new NativeEndpointBindings({
        ...control,
        request: async (payload) => {
          const error = refusing.onOpen(stripped);
          if (error !== null) throw error;
          return { ...payload, accepted: true, streams: { out: 3 } };
        },
      });
      await expect(
        refusing.open({ ...input, requestId: `r-${field}` }),
      ).rejects.toMatchObject({ code: 'PROTOCOL_VIOLATION' });
    }
  });

  it('rejects mutated frames the validators must refuse', () => {
    const wrongOwner = clone(frames['pipelineOpenStdout']!);
    (wrongOwner['owner'] as Record<string, unknown>)['hostId'] = 'other';
    expect(openError(wrongOwner)?.code).toBe('PROTOCOL_VIOLATION');

    const formerKind = clone(frames['pipelineOpenStdout']!);
    formerKind['kindName'] = 'pipeline-stdout';
    expect(openError(formerKind)?.code).toBe('PROTOCOL_VIOLATION');

    const wrongDirection = clone(frames['pipelineOpenStdout']!);
    wrongDirection['direction'] = 'in';
    expect(openError(wrongDirection)?.code).toBe('PROTOCOL_VIOLATION');

    const missingIncarnation = clone(frames['pipelineOpenStdout']!);
    delete missingIncarnation['workerIncarnation'];
    expect(openError(missingIncarnation)?.code).toBe('PROTOCOL_VIOLATION');

    const duplicate = clone(frames['pipelineReserveAck']!);
    const graph = duplicate['graph'] as {
      stages: Array<Record<string, unknown>>;
    };
    graph.stages[1]!['stdin'] = 4;
    expect(
      validatePipelineReserveAck(duplicate, {
        operationId: 'op',
        workerIncarnation: 'inc',
        stageCount: 2,
        stdinMode: 'pipe',
        dataFrameMax: 262_144,
        socketHighWaterMark: 16_384,
        stageDeadlines: false,
      }).ok,
    ).toBe(false);

    const badCertainty = clone(frames['stageExit']!);
    badCertainty['certainty'] = 'maybe';
    expect(parsePipelineStageExit(badCertainty, 2, false).ok).toBe(false);
  });

  it('accepts the terminal reserve acknowledgement through validateTerminalReserveAck', () => {
    const parsed = terminalReserve(frames['terminalReserveAck']!);
    expect(parsed.ok).toBe(true);
    if (!parsed.ok) return;
    expect(parsed.value.reservationId).toBe(1);
    expect(parsed.value.streams).toEqual({ input: 3, output: 4 });
    expect(parsed.value.geometry).toEqual({ cols: 100, rows: 30 });
    expect(parsed.value.outputCredit.maxBatchBytes).toBe(65_536);
    expect(parsed.value.outputCredit.producerBufferedBytes).toBe(
      65_536 + 16_384 + 65_536,
    );
  });

  it('accepts the terminal reserve refusal as one normalized admission error', () => {
    const parsed = validateTerminalReserveAck(
      frames['terminalReserveRefusal']!,
      {
        ...terminalExpectation,
        requestId: 'rt2',
        operationId: 'opt2',
      },
    );
    expect(parsed.ok).toBe(false);
    if (parsed.ok) return;
    expect(parsed.error.code).toBe('ARGUMENT_INVALID');
    expect(parsed.error.phase).toBe('admission');
    expect(parsed.error.retryable).toBe(false);
    expect(parsed.error.message).toBe(
      'terminal geometry must be two positive integers at most 1000',
    );
  });

  it('rejects terminal reserve payloads the validator must refuse', () => {
    const wrongGeometry = clone(frames['terminalReserveAck']!);
    (wrongGeometry['terminal'] as Record<string, unknown>)['rows'] = 31;
    const geometryResult = terminalReserve(wrongGeometry);
    expect(geometryResult.ok).toBe(false);
    if (!geometryResult.ok)
      expect(geometryResult.error.code).toBe('PROTOCOL_VIOLATION');

    const sharedStream = clone(frames['terminalReserveAck']!);
    const streams = (sharedStream['terminal'] as Record<string, unknown>)[
      'streams'
    ] as Record<string, unknown>;
    streams['output'] = 3;
    expect(terminalReserve(sharedStream).ok).toBe(false);

    const topLevelStreams = clone(frames['terminalReserveAck']!);
    topLevelStreams['streams'] = { stdin: 3, stdout: 4 };
    expect(terminalReserve(topLevelStreams).ok).toBe(false);

    const graphMode = clone(frames['terminalReserveAck']!);
    graphMode['graph'] = { kind: 'pipeline', stages: [] };
    expect(terminalReserve(graphMode).ok).toBe(false);

    const oversizedBatch = clone(frames['terminalReserveAck']!);
    (oversizedBatch['outputCredit'] as Record<string, unknown>)[
      'maxBatchBytes'
    ] = 262_145;
    expect(terminalReserve(oversizedBatch).ok).toBe(false);

    const zeroReservation = clone(frames['terminalReserveAck']!);
    zeroReservation['reservationId'] = 0;
    expect(terminalReserve(zeroReservation).ok).toBe(false);

    const foreignWorker = clone(frames['terminalReserveAck']!);
    foreignWorker['workerIncarnation'] = 'other';
    expect(terminalReserve(foreignWorker).ok).toBe(false);

    const errorOnSuccess = clone(frames['terminalReserveAck']!);
    errorOnSuccess['error'] = {
      code: 'NATIVE_ERROR',
      phase: 'admission',
      message: 'unexpected',
      retryable: false,
    };
    expect(terminalReserve(errorOnSuccess).ok).toBe(false);

    const missingError = clone(frames['terminalReserveRefusal']!);
    delete missingError['error'];
    expect(terminalReserve(missingError).ok).toBe(false);

    const unknownCode = clone(frames['terminalReserveRefusal']!);
    (unknownCode['error'] as Record<string, unknown>)['code'] = 'NOT_A_CODE';
    expect(terminalReserve(unknownCode).ok).toBe(false);

    const notARefusal = clone(frames['terminalReserveRefusal']!);
    notARefusal['accepted'] = true;
    expect(terminalReserve(notARefusal).ok).toBe(false);
  });

  it('accepts the terminal spawn ack through validateTerminalSpawnAck', () => {
    const parsed = validateTerminalSpawnAck(
      projectedTerminal(frames['terminalSpawnAck']!),
      spawnExpectation,
    );
    expect(parsed.ok).toBe(true);
    if (!parsed.ok) return;
    expect(parsed.value.accepted).toBe(true);
    expect(parsed.value.error).toBeNull();
    expect(parsed.value.terminal.launch.state).toBe('launched');
    expect(parsed.value.terminal.launch.pid).toBe(4242);
    expect(parsed.value.terminal.geometry).toEqual({
      cols: 100,
      rows: 30,
      requestId: 'st',
    });
    expect(parsed.value.terminal.console).toEqual({
      kind: 'unix-pty',
      creation: 'created',
      closeRequested: false,
      closeReturned: false,
    });
  });

  it('accepts the launch-failure ack and keeps its launch error', () => {
    const parsed = validateTerminalSpawnAck(
      projectedTerminal(frames['terminalSpawnFailure']!),
      spawnExpectation,
    );
    expect(parsed.ok).toBe(true);
    if (!parsed.ok) return;
    expect(parsed.value.accepted).toBe(false);
    expect(parsed.value.error?.code).toBe('NATIVE_ERROR');
    expect(parsed.value.terminal.launch.state).toBe('failed');
    expect(parsed.value.terminal.launch.pid).toBeNull();
    expect(parsed.value.terminal.launch.error?.code).toBe('NATIVE_ERROR');
  });

  it('keeps every raw terminal cleanup leaf the host projection consumes', () => {
    const terminal = frames['terminalSpawnAck']!['terminal'] as Record<
      string,
      unknown
    >;
    expect(terminal['cleanup']).toEqual({
      scope: 'process-group',
      termination: 'not-requested',
      jobEmptiness: 'unknown',
      pendingIo: 'none',
      finalization: 'pending',
      certainty: 'uncertain',
    });
    // The wire form is not the parsed form; normalization is mandatory first.
    expect(
      validateTerminalSpawnAck(frames['terminalSpawnAck']!, spawnExpectation)
        .ok,
    ).toBe(false);
  });

  it('accepts both terminal OPENs with the terminal media and kind', () => {
    expect(terminalOpenError(frames['terminalOpenInput']!)).toBeNull();
    expect(terminalOpenError(frames['terminalOpenOutput']!)).toBeNull();
  });

  it('rejects terminal spawn and OPEN payloads the validators must refuse', () => {
    const pidless = projectedTerminal(frames['terminalSpawnAck']!);
    (pidless['terminal'] as Record<string, unknown>)['launch'] = {
      state: 'launched',
      pid: null,
      error: null,
    };
    expect(validateTerminalSpawnAck(pidless, spawnExpectation).ok).toBe(false);

    const launchedWithError = projectedTerminal(frames['terminalSpawnAck']!);
    (launchedWithError['terminal'] as Record<string, unknown>)['launch'] = {
      state: 'launched',
      pid: 4242,
      error: {
        code: 'NATIVE_ERROR',
        phase: 'launch',
        message: 'x',
        retryable: false,
      },
    };
    expect(
      validateTerminalSpawnAck(launchedWithError, spawnExpectation).ok,
    ).toBe(false);

    const wrongRequest = projectedTerminal(frames['terminalSpawnAck']!);
    (
      (wrongRequest['terminal'] as Record<string, unknown>)[
        'geometry'
      ] as Record<string, unknown>
    )['requestId'] = 'other';
    expect(validateTerminalSpawnAck(wrongRequest, spawnExpectation).ok).toBe(
      false,
    );

    const wrongGeometry = projectedTerminal(frames['terminalSpawnAck']!);
    (
      (wrongGeometry['terminal'] as Record<string, unknown>)[
        'geometry'
      ] as Record<string, unknown>
    )['rows'] = 31;
    expect(validateTerminalSpawnAck(wrongGeometry, spawnExpectation).ok).toBe(
      false,
    );

    const closedSource = projectedTerminal(frames['terminalSpawnAck']!);
    (
      (closedSource['terminal'] as Record<string, unknown>)['input'] as Record<
        string,
        unknown
      >
    )['source'] = 'closed';
    expect(validateTerminalSpawnAck(closedSource, spawnExpectation).ok).toBe(
      false,
    );

    const returnedConsole = projectedTerminal(frames['terminalSpawnAck']!);
    (
      (returnedConsole['terminal'] as Record<string, unknown>)[
        'console'
      ] as Record<string, unknown>
    )['closeReturned'] = true;
    expect(validateTerminalSpawnAck(returnedConsole, spawnExpectation).ok).toBe(
      false,
    );

    const wrongReservation = projectedTerminal(frames['terminalSpawnAck']!);
    wrongReservation['reservationId'] = 2;
    expect(
      validateTerminalSpawnAck(wrongReservation, spawnExpectation).ok,
    ).toBe(false);

    const missingSnapshot = projectedTerminal(frames['terminalSpawnAck']!);
    delete missingSnapshot['terminal'];
    expect(validateTerminalSpawnAck(missingSnapshot, spawnExpectation).ok).toBe(
      false,
    );

    const bytesMedia = clone(frames['terminalOpenInput']!);
    bytesMedia['media'] = 'bytes';
    expect(terminalOpenError(bytesMedia)?.code).toBe('PROTOCOL_VIOLATION');

    const swappedKind = clone(frames['terminalOpenOutput']!);
    swappedKind['kindName'] = 'terminal-input';
    expect(terminalOpenError(swappedKind)?.code).toBe('PROTOCOL_VIOLATION');

    const wrongEndpoint = clone(frames['terminalOpenInput']!);
    wrongEndpoint['endpointId'] = 'e';
    expect(terminalOpenError(wrongEndpoint)?.code).toBe('PROTOCOL_VIOLATION');
  });

  it('accepts the terminal end frame through validateTerminalEndFrame', () => {
    const parsed = terminalEnd(frames['terminalEndFrame']!);
    expect(parsed.ok).toBe(true);
    if (!parsed.ok) return;
    expect(parsed.value).toEqual({ kind: 'eof', finalOffset: 12 });
  });

  it('accepts the post-exit terminal state through parseTerminalSnapshot', () => {
    const published = frames['terminalStateAfterExit']!;
    expect(published['kind']).toBe('terminal-state');
    expect(published['operationId']).toBe('opt');
    expect(published['reservationId']).toBe(1);
    const parsed = terminalSnapshotOf(published);
    expect(parsed.ok).toBe(true);
    if (!parsed.ok) return;
    expect(parsed.value.revision).toBe(2);
    expect(parsed.value.output).toEqual({
      readOffset: 12,
      acknowledgedOffset: 12,
      end: { kind: 'eof', finalOffset: 12 },
      closed: true,
      discarded: null,
    });
    expect(parsed.value.exit).toEqual({
      exitCode: 0,
      signal: null,
      coreDump: false,
      atNativeMs: 1200,
      certainty: 'proved',
    });
    expect(parsed.value.decision).toEqual({
      cause: 'exited',
      atNativeMs: 1210,
      error: null,
    });
  });

  it('rejects end frames and finished states the validators must refuse', () => {
    const wrongOffset = clone(frames['terminalEndFrame']!);
    wrongOffset['fact'] = {
      kind: 'eof',
      finalOffset: 11,
      atNativeMs: 1200,
    };
    expect(terminalEnd(wrongOffset).ok).toBe(false);

    const wrongDirection = clone(frames['terminalEndFrame']!);
    wrongDirection['direction'] = 'in';
    expect(terminalEnd(wrongDirection).ok).toBe(false);

    const wrongStream = clone(frames['terminalEndFrame']!);
    wrongStream['streamNumber'] = 3;
    expect(terminalEnd(wrongStream).ok).toBe(false);

    const missingFact = clone(frames['terminalEndFrame']!);
    delete missingFact['fact'];
    expect(terminalEnd(missingFact).ok).toBe(false);

    const endOffsetsDiffer = clone(frames['terminalStateAfterExit']!);
    (
      (endOffsetsDiffer['terminal'] as Record<string, unknown>)[
        'output'
      ] as Record<string, unknown>
    )['readOffset'] = 11;
    expect(terminalSnapshotOf(endOffsetsDiffer).ok).toBe(false);

    const zeroRevision = clone(frames['terminalStateAfterExit']!);
    (zeroRevision['terminal'] as Record<string, unknown>)['revision'] = 0;
    expect(terminalSnapshotOf(zeroRevision).ok).toBe(false);

    const decisionWithoutExit = clone(frames['terminalStateAfterExit']!);
    delete (decisionWithoutExit['terminal'] as Record<string, unknown>)['exit'];
    expect(terminalSnapshotOf(decisionWithoutExit).ok).toBe(false);

    const earlyDecision = clone(frames['terminalStateAfterExit']!);
    (
      (earlyDecision['terminal'] as Record<string, unknown>)[
        'decision'
      ] as Record<string, unknown>
    )['atNativeMs'] = 1199;
    expect(terminalSnapshotOf(earlyDecision).ok).toBe(false);

    const failedWithoutError = clone(frames['terminalStateAfterExit']!);
    (
      (failedWithoutError['terminal'] as Record<string, unknown>)[
        'decision'
      ] as Record<string, unknown>
    )['cause'] = 'failed';
    expect(terminalSnapshotOf(failedWithoutError).ok).toBe(false);

    const orphanDeadline = clone(frames['terminalStateAfterExit']!);
    (orphanDeadline['terminal'] as Record<string, unknown>)['deadline'] = {
      deadlineNativeMs: 60_000,
      atNativeMs: 5_000,
    };
    expect(terminalSnapshotOf(orphanDeadline).ok).toBe(false);
  });

  it('accepts the applied stdin close acknowledgement through its validator', () => {
    const parsed = stdinClose(frames['terminalStdinCloseAck']!, 'rc', 8);
    expect(parsed.ok).toBe(true);
    if (!parsed.ok) return;
    expect(parsed.value.accepted).toBe(true);
    expect(parsed.value.fence).toBe('applied');
    expect(parsed.value.finalOffset).toBe(8);
    expect(parsed.value.acceptedBytes).toBe(8);
    expect(parsed.value.writtenBytes).toBe(8);
    expect(parsed.value.discardedBytes).toBe(0);
    expect(parsed.value.terminal.input.fence).toEqual({
      finalOffset: 8,
      fence: 'applied',
    });
    expect(parsed.value.terminal.input.closed).toBe(true);
  });

  it('accepts a queued stdin fence without claiming it applied', () => {
    const parsed = stdinClose(frames['terminalStdinCloseQueued']!, 'rc2', 8);
    expect(parsed.ok).toBe(true);
    if (!parsed.ok) return;
    expect(parsed.value.fence).toBe('queued');
    expect(parsed.value.acceptedBytes).toBe(4);
    expect(parsed.value.terminal.input.fence).toEqual({
      finalOffset: 8,
      fence: 'queued',
    });
    expect(parsed.value.terminal.input.closed).toBe(false);
  });

  it('accepts a stdin close refusal with its exact error and no fence', () => {
    const parsed = stdinClose(frames['terminalStdinCloseRefusal']!, 'rc3', 4);
    expect(parsed.ok).toBe(true);
    if (!parsed.ok) return;
    const refused = parsed.value;
    if (refused.accepted) throw new Error('expected a refusal');
    expect(refused.fence).toBeNull();
    expect(refused.error.code).toBe('STREAM_CLOSED');
    expect(refused.error.phase).toBe('close');
  });

  it('rejects stdin close answers the validator must refuse', () => {
    const apply = (frame: Record<string, unknown>, requestId: string) =>
      stdinClose(frame, requestId, requestId === 'rc3' ? 4 : 8);

    const counterDrift = clone(frames['terminalStdinCloseAck']!);
    counterDrift['acceptedBytes'] = 7;
    expect(apply(counterDrift, 'rc').ok).toBe(false);

    const fenceDrift = clone(frames['terminalStdinCloseAck']!);
    fenceDrift['fence'] = 'queued';
    expect(apply(fenceDrift, 'rc').ok).toBe(false);

    const wrongFence = clone(frames['terminalStdinCloseAck']!);
    wrongFence['finalOffset'] = 7;
    expect(apply(wrongFence, 'rc').ok).toBe(false);

    const acceptedWithError = clone(frames['terminalStdinCloseAck']!);
    acceptedWithError['error'] = {
      code: 'STREAM_CLOSED',
      phase: 'close',
      message: 'x',
      retryable: false,
    };
    expect(apply(acceptedWithError, 'rc').ok).toBe(false);

    const refusalWithFence = clone(frames['terminalStdinCloseRefusal']!);
    refusalWithFence['fence'] = 'queued';
    expect(apply(refusalWithFence, 'rc3').ok).toBe(false);

    const wrongPhase = clone(frames['terminalStdinCloseRefusal']!);
    (wrongPhase['error'] as Record<string, unknown>)['phase'] = 'launch';
    expect(apply(wrongPhase, 'rc3').ok).toBe(false);

    const wrongStream = clone(frames['terminalStdinCloseAck']!);
    wrongStream['streamNumber'] = 4;
    expect(apply(wrongStream, 'rc').ok).toBe(false);

    const wrongDirection = clone(frames['terminalStdinCloseAck']!);
    wrongDirection['direction'] = 'out';
    expect(apply(wrongDirection, 'rc').ok).toBe(false);

    const appliedUnsettled = clone(frames['terminalStdinCloseAck']!);
    (
      (
        (appliedUnsettled['terminal'] as Record<string, unknown>)[
          'input'
        ] as Record<string, unknown>
      )['fence'] as Record<string, unknown>
    )['finalOffset'] = 7;
    expect(apply(appliedUnsettled, 'rc').ok).toBe(false);
  });

  it('accepts the discarded-input terminal state through parseTerminalSnapshot', () => {
    const parsed = terminalSnapshotOf(frames['terminalInputDiscarded']!);
    expect(parsed.ok).toBe(true);
    if (!parsed.ok) return;
    expect(parsed.value.input.counters).toEqual({
      accepted: 8,
      written: 5,
      discarded: 3,
      peerRead: null,
      retained: 0,
    });
    expect(parsed.value.input.discarded).toEqual({
      streamNumber: 3,
      direction: 'in',
      ranges: [
        {
          streamNumber: 3,
          direction: 'in',
          start: 5,
          end: 8,
          cause: 'cancel-discard',
        },
      ],
      nextCursor: null,
      truncated: false,
      retainedRanges: 1,
    });
    expect(parsed.value.input.closed).toBe(true);
  });

  it('rejects input states whose discard page disagrees with its counters', () => {
    const shortSuffix = clone(frames['terminalInputDiscarded']!);
    const input = (shortSuffix['terminal'] as Record<string, unknown>)[
      'input'
    ] as Record<string, unknown>;
    (
      input['discarded'] as { ranges: Array<Record<string, unknown>> }
    ).ranges[0]!['end'] = 7;
    expect(terminalSnapshotOf(shortSuffix).ok).toBe(false);

    const oversizedCounter = clone(frames['terminalInputDiscarded']!);
    (
      (
        (oversizedCounter['terminal'] as Record<string, unknown>)[
          'input'
        ] as Record<string, unknown>
      )['counters'] as Record<string, unknown>
    )['discarded'] = 4;
    expect(terminalSnapshotOf(oversizedCounter).ok).toBe(false);
  });

  it('keeps the input credit grant in the shape the broker consumes', () => {
    expect(frames['terminalInputCredit']).toEqual({
      v: 1,
      epoch: 9,
      kind: 'credit',
      streamNumber: 3,
      direction: 'in',
      bytes: 65_536,
    });
  });
  it('accepts the input-direction close ack with its retained fact', () => {
    const parsed = terminalClose(
      frames['terminalCloseInAck']!,
      'rc',
      3,
      'in',
      8,
    );
    expect(parsed.ok).toBe(true);
    if (!parsed.ok) return;
    expect(parsed.value.accepted).toBe(true);
    expect(parsed.value.error).toBeNull();
    expect(parsed.value.terminal.closes[0]).toEqual({
      requestId: 'rc',
      direction: 'in',
      requestedFinalOffset: 8,
      finalOffset: 8,
      drainDeadlineNativeMs: 5_000,
      closedDirections: ['in'],
      error: null,
    });
    expect(parsed.value.terminal.input.closed).toBe(true);
    expect(parsed.value.terminal.console.closeRequested).toBe(false);
  });

  it('accepts the output-direction close ack with its forced end', () => {
    const parsed = terminalClose(
      frames['terminalCloseOutAck']!,
      'rc2',
      4,
      'out',
      null,
    );
    expect(parsed.ok).toBe(true);
    if (!parsed.ok) return;
    expect(parsed.value.terminal.output.end).toEqual({
      kind: 'forced-close',
      observedOffset: 12,
      cause: 'cancel-discard',
    });
    expect(parsed.value.terminal.output.closed).toBe(true);
    expect(parsed.value.terminal.output.discarded).toEqual({
      streamNumber: 4,
      direction: 'out',
      ranges: [
        {
          streamNumber: 4,
          direction: 'out',
          start: 6,
          end: 12,
          cause: 'cancel-discard',
        },
      ],
      nextCursor: null,
      truncated: false,
      retainedRanges: 1,
    });
    expect(parsed.value.terminal.closes).toHaveLength(2);
  });

  it('accepts the whole close ack with its console leaves and three facts', () => {
    const parsed = terminalClose(
      frames['terminalCloseWholeAck']!,
      'rc3',
      3,
      null,
      8,
    );
    expect(parsed.ok).toBe(true);
    if (!parsed.ok) return;
    expect(parsed.value.terminal.console).toEqual({
      kind: 'unix-pty',
      creation: 'created',
      closeRequested: true,
      closeReturned: true,
    });
    expect(
      parsed.value.terminal.closes.map((entry) => entry.direction),
    ).toEqual(['in', 'out', null]);
    expect(parsed.value.terminal.closes[2]!.closedDirections).toEqual([
      'in',
      'out',
    ]);
  });

  it('answers a replayed close with the same retained fact', () => {
    const first = terminalClose(
      frames['terminalCloseWholeAck']!,
      'rc3',
      3,
      null,
      8,
    );
    const replay = terminalClose(
      frames['terminalCloseWholeAck']!,
      'rc3',
      3,
      null,
      8,
    );
    expect(first.ok).toBe(true);
    expect(replay.ok).toBe(true);
    if (!first.ok || !replay.ok) return;
    expect(replay.value.terminal.closes).toEqual(first.value.terminal.closes);
  });

  it('rejects close acks the validator must refuse', () => {
    const renamed = clone(frames['terminalCloseInAck']!);
    (
      renamed['terminal'] as { closes: Array<Record<string, unknown>> }
    ).closes[0]!['requestId'] = 'other';
    expect(terminalClose(renamed, 'rc', 3, 'in', 8).ok).toBe(false);

    const fenceDrift = clone(frames['terminalCloseInAck']!);
    (
      fenceDrift['terminal'] as { closes: Array<Record<string, unknown>> }
    ).closes[0]!['requestedFinalOffset'] = 7;
    expect(terminalClose(fenceDrift, 'rc', 3, 'in', 8).ok).toBe(false);

    const deadlineDrift = clone(frames['terminalCloseInAck']!);
    (
      deadlineDrift['terminal'] as { closes: Array<Record<string, unknown>> }
    ).closes[0]!['drainDeadlineNativeMs'] = 4_000;
    expect(terminalClose(deadlineDrift, 'rc', 3, 'in', 8).ok).toBe(false);

    const outWithFence = clone(frames['terminalCloseOutAck']!);
    (
      outWithFence['terminal'] as { closes: Array<Record<string, unknown>> }
    ).closes[1]!['finalOffset'] = 6;
    expect(terminalClose(outWithFence, 'rc2', 4, 'out', null).ok).toBe(false);

    const wholeWithoutConsole = clone(frames['terminalCloseWholeAck']!);
    (
      (wholeWithoutConsole['terminal'] as Record<string, unknown>)[
        'console'
      ] as Record<string, unknown>
    )['closeRequested'] = false;
    expect(terminalClose(wholeWithoutConsole, 'rc3', 3, null, 8).ok).toBe(
      false,
    );

    const unclosedDirection = clone(frames['terminalCloseOutAck']!);
    (
      (unclosedDirection['terminal'] as Record<string, unknown>)[
        'output'
      ] as Record<string, unknown>
    )['closed'] = false;
    expect(terminalClose(unclosedDirection, 'rc2', 4, 'out', null).ok).toBe(
      false,
    );

    const duplicateDirection = clone(frames['terminalCloseWholeAck']!);
    (
      duplicateDirection['terminal'] as {
        closes: Array<Record<string, unknown>>;
      }
    ).closes[2]!['direction'] = 'in';
    expect(terminalClose(duplicateDirection, 'rc3', 3, null, 8).ok).toBe(false);

    const forcedEndDrift = clone(frames['terminalCloseOutAck']!);
    (
      (
        (forcedEndDrift['terminal'] as Record<string, unknown>)[
          'output'
        ] as Record<string, unknown>
      )['end'] as Record<string, unknown>
    )['observedOffset'] = 11;
    expect(terminalClose(forcedEndDrift, 'rc2', 4, 'out', null).ok).toBe(false);

    const discardNotSuffix = clone(frames['terminalCloseOutAck']!);
    (
      (
        (discardNotSuffix['terminal'] as Record<string, unknown>)[
          'output'
        ] as Record<string, unknown>
      )['discarded'] as {
        ranges: Array<Record<string, unknown>>;
      }
    ).ranges[0]!['end'] = 11;
    expect(terminalClose(discardNotSuffix, 'rc2', 4, 'out', null).ok).toBe(
      false,
    );

    const refusalWithoutError = clone(frames['terminalCloseInAck']!);
    refusalWithoutError['accepted'] = false;
    expect(terminalClose(refusalWithoutError, 'rc', 3, 'in', 8).ok).toBe(false);
  });
  it('accepts the resize acknowledgement with its read-back geometry', () => {
    const parsed = terminalResize(frames['terminalResizeAck']!, 'rz', {
      cols: 120,
      rows: 40,
    });
    expect(parsed.ok).toBe(true);
    if (!parsed.ok) return;
    expect(parsed.value.accepted).toBe(true);
    expect(parsed.value.applied).toBe(true);
    expect(parsed.value.cols).toBe(120);
    expect(parsed.value.rows).toBe(40);
    expect(parsed.value.terminal.geometry).toEqual({
      cols: 120,
      rows: 40,
      requestId: 'rz',
    });
    expect(parsed.value.terminal.launch.state).toBe('launched');
    expect(parsed.value.terminal.control).toEqual({ active: null, queued: [] });
  });

  it('accepts a resize refusal that keeps the last applied geometry', () => {
    const parsed = terminalResize(frames['terminalResizeRefusal']!, 'rz2', {
      cols: 120,
      rows: 40,
    });
    expect(parsed.ok).toBe(true);
    if (!parsed.ok) return;
    expect(parsed.value.accepted).toBe(false);
    expect(parsed.value.applied).toBe(false);
    expect(parsed.value.error?.code).toBe('STREAM_CLOSED');
    expect(parsed.value.error?.phase).toBe('running');
    expect([parsed.value.cols, parsed.value.rows]).toEqual([100, 30]);
    expect(parsed.value.terminal.geometry?.requestId).toBe('st');
  });

  it('publishes the interrupt state the line discipline received', () => {
    const parsed = terminalSnapshotOf(frames['terminalInterruptWritten']!);
    expect(parsed.ok).toBe(true);
    if (!parsed.ok) return;
    expect(parsed.value.interrupt).toBe('written');
  });

  it('rejects resize answers and interrupt states the validators must refuse', () => {
    const refusedButApplied = clone(frames['terminalResizeRefusal']!);
    refusedButApplied['applied'] = true;
    expect(
      terminalResize(refusedButApplied, 'rz2', { cols: 120, rows: 40 }).ok,
    ).toBe(false);

    const appliedOther = clone(frames['terminalResizeAck']!);
    appliedOther['rows'] = 41;
    expect(terminalResize(appliedOther, 'rz', { cols: 120, rows: 40 }).ok).toBe(
      false,
    );

    const pendingOther = clone(frames['terminalResizeAck']!);
    pendingOther['applied'] = false;
    (
      (pendingOther['terminal'] as Record<string, unknown>)[
        'geometry'
      ] as Record<string, unknown>
    )['cols'] = 100;
    expect(terminalResize(pendingOther, 'rz', { cols: 120, rows: 40 }).ok).toBe(
      false,
    );

    const zeroGeometry = clone(frames['terminalResizeAck']!);
    zeroGeometry['cols'] = 0;
    expect(terminalResize(zeroGeometry, 'rz', { cols: 120, rows: 40 }).ok).toBe(
      false,
    );

    const missingApplied = clone(frames['terminalResizeAck']!);
    delete missingApplied['applied'];
    expect(
      terminalResize(missingApplied, 'rz', { cols: 120, rows: 40 }).ok,
    ).toBe(false);

    const notLaunched = clone(frames['terminalResizeAck']!);
    (
      (notLaunched['terminal'] as Record<string, unknown>)['launch'] as Record<
        string,
        unknown
      >
    )['state'] = 'failed';
    expect(terminalResize(notLaunched, 'rz', { cols: 120, rows: 40 }).ok).toBe(
      false,
    );

    const sentInterrupt = clone(frames['terminalInterruptWritten']!);
    (sentInterrupt['terminal'] as Record<string, unknown>)['interrupt'] =
      'sent';
    expect(terminalSnapshotOf(sentInterrupt).ok).toBe(false);
  });
  it('accepts a signalled stage exit with its POSIX name and core-dump bit', () => {
    const row = frames['stageExitSignaled']!;
    expect(row['signal']).toBe('SIGKILL');
    expect(row['coreDump']).toBe(true);
    const parsed = parsePipelineStageExit(row, 2, false);
    expect(parsed.ok).toBe(true);
    if (!parsed.ok) return;
    expect(parsed.value.signal).toBe('SIGKILL');
    expect(parsed.value.coreDump).toBe(true);
    // The combined token this worker used to emit is refused outright.
    expect(
      parsePipelineStageExit({ ...row, signal: 'signal:9+core' }, 2, false).ok,
    ).toBe(false);
    expect(
      parsePipelineStageExit({ ...row, coreDump: null }, 2, false).ok,
    ).toBe(false);
  });

  it('reports the byte exit in the Windows top-level shape', () => {
    const clean = frames['byteExit']!;
    expect(clean).toEqual({
      v: 1,
      kind: 'exit',
      operationId: 'op',
      exitCode: 0,
      signal: null,
      coreDump: false,
      atNativeMs: 1200,
    });
    expect(byteExitFrame(clean)).toEqual({
      exits: [
        {
          exitCode: 0,
          signal: null,
          coreDump: false,
          atNativeMs: 1200,
          certainty: 'proved',
        },
      ],
      failures: [],
    });

    const signalled = frames['byteExitSignaled']!;
    expect(signalled).toEqual({
      v: 1,
      kind: 'exit',
      operationId: 'op',
      exitCode: null,
      signal: 'SIGKILL',
      coreDump: true,
      atNativeMs: 1200,
    });
    expect(byteExitFrame(signalled)).toEqual({
      exits: [
        {
          exitCode: null,
          signal: 'SIGKILL',
          coreDump: true,
          atNativeMs: 1200,
          certainty: 'proved',
        },
      ],
      failures: [],
    });
  });

  it('refuses the pre-migration byte exit shapes', () => {
    for (const legacy of [
      { v: 1, kind: 'exit', operationId: 'op', exited: { code: 0 } },
      {
        v: 1,
        kind: 'exit',
        operationId: 'op',
        signaled: { signal: 'SIGKILL', coreDumped: true },
      },
      {
        v: 1,
        kind: 'exit',
        operationId: 'op',
        exitCode: null,
        signal: 'signal:9+core',
        coreDump: true,
      },
      {
        v: 1,
        kind: 'exit',
        operationId: 'op',
        exitCode: null,
        signal: 'SIGKILL',
      },
      { v: 1, kind: 'exit', operationId: 'op', exitCode: 1.5 },
    ]) {
      const refused = byteExitFrame(legacy);
      expect(refused.exits).toEqual([]);
      expect(refused.failures).toHaveLength(1);
      expect(refused.failures[0]?.code).toBe('PROTOCOL_VIOLATION');
    }

    // A Windows frame carries no signal and no core bit; the fact keeps that
    // absence instead of inventing either key.
    const windows = byteExitFrame({
      v: 1,
      kind: 'exit',
      operationId: 'op',
      exitCode: 0,
      terminated: false,
      atNativeMs: 1200,
    });
    expect(windows.failures).toEqual([]);
    expect(windows.exits).toHaveLength(1);
    expect(windows.exits[0]).toEqual({
      exitCode: 0,
      signal: null,
      atNativeMs: 1200,
      certainty: 'proved',
    });
    expect('coreDump' in windows.exits[0]!).toBe(false);
  });

  it('accepts the deadline decision with its matching deadline fact', () => {
    const parsed = terminalSnapshotOf(frames['terminalDeadlineDecision']!);
    expect(parsed.ok).toBe(true);
    if (!parsed.ok) return;
    expect(parsed.value.deadline).toEqual({
      deadlineNativeMs: 60_000,
      atNativeMs: 60_005,
    });
    expect(parsed.value.decision).toEqual({
      cause: 'deadline',
      atNativeMs: 60_005,
      error: null,
    });
    expect(parsed.value.exit).toBeNull();
  });

  it('accepts the cancelled decision without inventing an exit', () => {
    const frame = frames['terminalCancelledDecision']!;
    const parsed = terminalSnapshotOf(frame);
    expect(parseEscalation(frame['escalation'])).toMatchObject({
      gracefulAction: 'interrupt',
      requestedAtNativeMs: 1_000,
      forcedAtNativeMs: 0,
      forcedScope: null,
    });
    expect(parsed.ok).toBe(true);
    if (!parsed.ok) return;
    expect(parsed.value.decision).toEqual({
      cause: 'cancelled',
      atNativeMs: 1_000,
      error: null,
    });
    expect(parsed.value.deadline).toBeNull();
    expect(parsed.value.exit).toBeNull();
    expect(parsed.value.interrupt).toBe('not-requested');
  });

  it('rejects deadline and cancellation states the validators must refuse', () => {
    const deadlineWithoutDecision = clone(frames['terminalDeadlineDecision']!);
    (deadlineWithoutDecision['terminal'] as Record<string, unknown>)[
      'decision'
    ] = { cause: 'cancelled', atNativeMs: 60_005, error: null };
    expect(terminalSnapshotOf(deadlineWithoutDecision).ok).toBe(false);

    const deadlineBeforeItsTime = clone(frames['terminalDeadlineDecision']!);
    (
      (deadlineBeforeItsTime['terminal'] as Record<string, unknown>)[
        'deadline'
      ] as Record<string, unknown>
    )['atNativeMs'] = 59_999;
    expect(terminalSnapshotOf(deadlineBeforeItsTime).ok).toBe(false);

    const foreignDeadline = clone(frames['terminalDeadlineDecision']!);
    (
      (foreignDeadline['terminal'] as Record<string, unknown>)[
        'deadline'
      ] as Record<string, unknown>
    )['deadlineNativeMs'] = 90_000;
    expect(terminalSnapshotOf(foreignDeadline).ok).toBe(false);

    const deadlineDecisionWithoutFact = clone(
      frames['terminalDeadlineDecision']!,
    );
    (deadlineDecisionWithoutFact['terminal'] as Record<string, unknown>)[
      'deadline'
    ] = null;
    expect(terminalSnapshotOf(deadlineDecisionWithoutFact).ok).toBe(false);

    const cancelBeforeDeadline = clone(frames['terminalCancelledDecision']!);
    (
      (cancelBeforeDeadline['terminal'] as Record<string, unknown>)[
        'decision'
      ] as Record<string, unknown>
    )['cause'] = 'deadline';
    expect(terminalSnapshotOf(cancelBeforeDeadline).ok).toBe(false);

    const cancelledWithError = clone(frames['terminalCancelledDecision']!);
    (
      (cancelledWithError['terminal'] as Record<string, unknown>)[
        'decision'
      ] as Record<string, unknown>
    )['error'] = {
      code: 'NATIVE_ERROR',
      phase: 'running',
      message: 'x',
      retryable: false,
    };
    expect(terminalSnapshotOf(cancelledWithError).ok).toBe(false);
  });

  it('accepts the terminal cleanup answer whose outer leaves are its own', () => {
    const frame = frames['terminalCleanupAnswer']!;
    expect(terminalAnswerIsSound(frame, null)).toBe(true);
    const snapshot = frame['terminal'] as Record<string, unknown>;
    expect(snapshot['cleanup']).toEqual({
      scope: 'process-group',
      termination: 'requested',
      jobEmptiness: 'unknown',
      pendingIo: 'pending',
      finalization: 'pending',
      certainty: 'uncertain',
    });
    expect(cleanupView(frame['cleanup'])).toEqual(
      cleanupView(snapshot['cleanup']),
    );
  });

  it('accepts the terminal release answer as the same frame with a request id', () => {
    const query = frames['terminalCleanupAnswer']!;
    const release = frames['terminalReleaseAnswer']!;
    expect(terminalAnswerIsSound(release, 'rl')).toBe(true);
    const withoutRequest = clone(release);
    delete withoutRequest['requestId'];
    expect(
      JSON.stringify(
        Object.keys(withoutRequest)
          .sort()
          .map((key) => [key, withoutRequest[key]]),
      ),
    ).toBe(
      JSON.stringify(
        Object.keys(query)
          .sort()
          .map((key) => [key, query[key]]),
      ),
    );
    // A release answer carries its request id or the waiter never resolves.
    expect(terminalAnswerIsSound(withoutRequest, 'rl')).toBe(false);
  });

  it('accepts the finished terminal record with its matching decision', () => {
    const frame = frames['terminalFinishedRecord']!;
    expect(terminalRecordIsSound(frame)).toBe(true);
    const snapshot = terminalSnapshotOf(frame);
    expect(snapshot.ok).toBe(true);
    if (!snapshot.ok) return;
    expect(snapshot.value.decision).toEqual({
      cause: 'exited',
      atNativeMs: 1210,
      error: null,
    });
    expect(frame['cause']).toBe('exited');
    expect(frame['error']).toBeNull();
    expect(frame['reservationId']).toBe(1);
  });

  it('rejects cleanup, release and record answers the contract must refuse', () => {
    const foreignLeaf = clone(frames['terminalCleanupAnswer']!);
    (foreignLeaf['cleanup'] as Record<string, unknown>)['termination'] =
      'not-requested';
    expect(terminalAnswerIsSound(foreignLeaf, null)).toBe(false);

    const badCertainty = clone(frames['terminalCleanupAnswer']!);
    (badCertainty['cleanup'] as Record<string, unknown>)['certainty'] = 'maybe';
    expect(terminalAnswerIsSound(badCertainty, null)).toBe(false);

    const driftingSnapshot = clone(frames['terminalReleaseAnswer']!);
    (
      (driftingSnapshot['terminal'] as Record<string, unknown>)[
        'cleanup'
      ] as Record<string, unknown>
    )['finalization'] = 'complete';
    expect(terminalAnswerIsSound(driftingSnapshot, 'rl')).toBe(false);

    const foreignCause = clone(frames['terminalFinishedRecord']!);
    foreignCause['cause'] = 'cancelled';
    expect(terminalRecordIsSound(foreignCause)).toBe(false);

    const headerlessRecord = clone(frames['terminalFinishedRecord']!);
    (headerlessRecord['terminal'] as Record<string, unknown>)['decision'] =
      null;
    expect(terminalRecordIsSound(headerlessRecord)).toBe(false);

    const driftingCleanup = clone(frames['terminalFinishedRecord']!);
    (driftingCleanup['cleanup'] as Record<string, unknown>)['certainty'] =
      'proved';
    expect(terminalRecordIsSound(driftingCleanup)).toBe(false);

    const failedMismatch = clone(frames['terminalFinishedRecord']!);
    const failedSnapshot = failedMismatch['terminal'] as Record<
      string,
      unknown
    >;
    failedSnapshot['decision'] = {
      cause: 'failed',
      atNativeMs: 1210,
      error: {
        code: 'NATIVE_ERROR',
        phase: 'running',
        message: 'the child was lost',
        retryable: false,
      },
    };
    failedMismatch['cause'] = 'failed';
    failedMismatch['error'] = {
      code: 'NATIVE_ERROR',
      phase: 'running',
      message: 'another failure',
      retryable: false,
    };
    expect(terminalRecordIsSound(failedMismatch)).toBe(false);
  });
});
