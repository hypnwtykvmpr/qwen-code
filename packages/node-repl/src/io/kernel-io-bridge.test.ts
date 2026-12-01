/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

import { describe, expect, it, vi } from 'vitest';

import type { AdmissionService } from './admission-types.js';
import { createManagedIoContext } from './kernel-io-bridge.js';
import { createDefaultLimits } from './limits.js';
import type {
  ManagedOperationBroker,
  OperationRegistry,
  RunRequest,
} from './operations.js';

const limits = createDefaultLimits();

function harness() {
  const requests: RunRequest[] = [];
  const broker = {
    run: async (request: RunRequest) => {
      requests.push(request);
      return {
        ok: false as const,
        error: {
          code: 'CAPABILITY_UNAVAILABLE' as const,
          phase: 'launch' as const,
          message: 'no backend in this test',
          retryable: false,
        },
      };
    },
  } as unknown as ManagedOperationBroker;
  const registry = { describe: () => null } as unknown as OperationRegistry;
  const admission = {
    retryTimestamp: () => 1,
    lookup: async () => null,
  } as unknown as AdmissionService;
  return { requests, broker, registry, admission };
}

describe('managed I/O cell binding', () => {
  it('translates cmdFile to the structured kind while preserving arguments and host lifetime', async () => {
    const { requests, broker, registry, admission } = harness();
    const completion = new AbortController();
    const context = createManagedIoContext(
      { registry, broker, admission, limits },
      {
        session: 'handle',
        isActive: () => true,
        completion: completion.signal,
        onOperation: () => undefined,
      },
    );
    await context.dispatch(
      'cmdFile',
      {
        kind: 'cmd-file',
        requestId: 'r1.1.' + 'a'.repeat(32),
        path: 'npm.cmd',
        args: ['', 'a&b'],
        lifetime: 'cell',
      },
      new AbortController().signal,
    );
    expect(requests).toHaveLength(1);
    expect(requests[0].spec).toEqual({
      kind: 'cmd-file',
      path: 'npm.cmd',
      args: ['', 'a&b'],
      lifetime: 'cell',
    });
    expect(requests[0].origin?.completion).toBe(completion.signal);
    await context.dispatch(
      'cmdFile',
      { kind: 'shell', requestId: 'r1.2.' + 'a'.repeat(32) },
      new AbortController().signal,
    );
    expect(requests).toHaveLength(1);
  });
  it('binds a spawn to the host completion signal, not the per-call signal', async () => {
    const { requests, broker, registry, admission } = harness();
    const completion = new AbortController();
    const call = new AbortController();
    const context = createManagedIoContext(
      { registry, broker, admission, limits },
      {
        session: 'handle',
        isActive: () => true,
        completion: completion.signal,
        onOperation: () => undefined,
      },
    );
    await context.dispatch(
      'spawn',
      {
        kind: 'spawn',
        requestId: 'r1.1700000000000.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
      },
      call.signal,
    );
    expect(requests).toHaveLength(1);
    expect(requests[0]?.origin?.completion).toBe(completion.signal);
    expect(requests[0]?.origin?.completion).not.toBe(call.signal);
    call.abort();
    expect(completion.signal.aborted).toBe(false);
  });

  it('refuses dispatch on a closed per-call signal without touching the broker', async () => {
    const { requests, broker, registry, admission } = harness();
    const completion = new AbortController();
    const call = new AbortController();
    call.abort();
    const context = createManagedIoContext(
      { registry, broker, admission, limits },
      {
        session: 'handle',
        isActive: () => true,
        completion: completion.signal,
        onOperation: () => undefined,
      },
    );
    const result = await context.dispatch(
      'spawn',
      {
        kind: 'spawn',
        requestId: 'r1.1700000000000.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
      },
      call.signal,
    );
    expect(result).toMatchObject({
      ok: false,
      error: { code: 'SESSION_RESET' },
    });
    expect(requests).toHaveLength(0);
  });
});

function streamRef(
  kind: string,
  direction: 'in' | 'out',
  streamNumber: number,
) {
  return {
    owner: { hostId: 'h', brokerInstance: 'b', sessionId: 's', generation: 1 },
    workerIncarnation: 'w1',
    operationId: 'op-1',
    endpointId: null,
    streamNumber,
    kind,
    direction,
    media: 'bytes',
    halfClose: 'supported',
    finalOffset: null,
  };
}

function streamStatus(
  kind: string,
  direction: 'in' | 'out',
  streamNumber: number,
  stageIndex?: number,
) {
  return {
    ...(stageIndex === undefined ? {} : { stageIndex }),
    stream: streamRef(kind, direction, streamNumber),
    counters: {
      accepted: 0,
      written: 0,
      peerRead: null,
      retained: 0,
      discarded: 0,
    },
    oldestReplayableOffset: null,
    finalOffset: null,
    outputComplete: false,
    disposition: 'partial',
    gaps: null,
    lineTiming: null,
    artifact: null,
  };
}

function stageStatus(index: number) {
  return {
    index,
    state: 'running',
    terminal: null,
    exitCode: null,
    signal: null,
    counters: { stdin: null, stdout: null, stderr: 0 },
    gaps: null,
    stderrArtifact: null,
    cleanup: { scope: 'job', complete: false, certainty: 'uncertain' },
  };
}

function pipelineStatus() {
  return {
    version: 1,
    owner: { hostId: 'h', brokerInstance: 'b', sessionId: 's', generation: 1 },
    workerIncarnation: 'w1',
    operationId: 'op-1',
    requestId: 'r1.1700000000000.' + 'a'.repeat(32),
    lifetime: 'session',
    state: 'running',
    terminal: null,
    terminalCause: null,
    secondaryErrors: [],
    cleanupComplete: false,
    cleanupScope: 'job',
    cleanupCertainty: 'uncertain',
    outputComplete: false,
    cleanupPredicates: null,
    milestones: {
      processExitAt: null,
      treeExitAt: null,
      outputEofAt: { stdout: null, stderr: null },
    },
    streams: [
      // Deliberately out of stage order, plus one stderr without a stage id.
      streamStatus('process-stderr', 'out', 15, 1),
      streamStatus('process-stdin', 'in', 10),
      streamStatus('process-stderr', 'out', 12, 0),
      streamStatus('process-stderr', 'out', 99),
      streamStatus('process-stdout', 'out', 14, 1),
    ],
    stages: [stageStatus(0), stageStatus(1)],
    startedAt: null,
    deadlineAt: '2026-01-01T00:00:01.000Z',
    expiresAt: null,
    heartbeatAt: '2026-01-01T00:00:00.000Z',
    resolved: {
      program: null,
      cwd: '/tmp',
      envBaselineId: '',
      engine: null,
      profile: null,
      interactive: null,
      backend: 'rust',
      cleanupScope: 'job',
    },
    retainedRange: null,
    artifacts: [],
    nativeError: null,
  };
}

function successHarness(status: unknown) {
  const requests: RunRequest[] = [];
  const resizes: Array<{
    session: string;
    operation: string;
    cols: number;
    rows: number;
  }> = [];
  const broker = {
    run: async (request: RunRequest) => {
      requests.push(request);
      return {
        ok: true as const,
        value: {
          operation: { operationId: 'op-1' },
          status,
        },
      };
    },
    resize: async (input: {
      session: string;
      operation: string;
      cols: number;
      rows: number;
    }) => {
      resizes.push(input);
      return {
        ok: true as const,
        value: { cols: input.cols, rows: input.rows, applied: true },
      };
    },
    status: () => ({ ok: true as const, value: status }),
  } as unknown as ManagedOperationBroker;
  const registry = { describe: () => null } as unknown as OperationRegistry;
  const admission = {
    retryTimestamp: () => 1,
    lookup: async () => null,
  } as unknown as AdmissionService;
  return { requests, resizes, broker, registry, admission };
}

describe('managed I/O launch readiness', () => {
  function readyHarness() {
    const harnessed = successHarness({ ...pipelineStatus(), state: 'queued' });
    const completion = new AbortController();
    const call = new AbortController();
    let active = true;
    const wait = vi.fn<ManagedOperationBroker['wait']>();
    harnessed.broker.wait = wait;
    const context = createManagedIoContext(
      { ...harnessed, limits },
      {
        session: 'handle',
        isActive: () => active,
        completion: completion.signal,
        onOperation: () => undefined,
      },
    );
    const status = (version: number, overrides: Record<string, unknown> = {}) =>
      ({
        ok: true as const,
        value: {
          status: {
            ...pipelineStatus(),
            version,
            state: 'starting',
            ...overrides,
          },
          changed: true,
          cursor: { stdout: 0, stderr: 0 },
        },
      }) as Awaited<ReturnType<ManagedOperationBroker['wait']>>;
    return {
      context,
      call,
      completion,
      wait,
      status,
      deactivate: () => {
        active = false;
      },
    };
  }

  it('keeps ready pending through admission updates and an observation timeout until real launch', async () => {
    const h = readyHarness();
    let release!: (
      result: Awaited<ReturnType<ManagedOperationBroker['wait']>>,
    ) => void;
    const launch = new Promise<
      Awaited<ReturnType<ManagedOperationBroker['wait']>>
    >((resolve) => {
      release = resolve;
    });
    h.wait
      .mockResolvedValueOnce(h.status(2))
      .mockResolvedValueOnce({
        ...h.status(2),
        value: {
          status: { ...pipelineStatus(), version: 2 },
          changed: false,
          cursor: { stdout: 0, stderr: 0 },
        },
      } as Awaited<ReturnType<ManagedOperationBroker['wait']>>)
      .mockImplementationOnce(() => launch);
    let settled = false;
    const pending = h.context
      .dispatch('ready', { operation: 'op-1' }, h.call.signal)
      .then((result) => {
        settled = true;
        return result;
      });
    await new Promise<void>((resolve) => setImmediate(resolve));
    const beforeLaunch = {
      settled,
      calls: h.wait.mock.calls.map(([input]) => input),
    };
    release(
      h.status(3, { startedAt: '2026-01-01T00:00:00.000Z', state: 'running' }),
    );
    const result = await pending;
    expect(beforeLaunch.settled).toBe(false);
    expect(beforeLaunch.calls.map((input) => input.afterVersion)).toEqual([
      1, 2, 2,
    ]);
    expect(
      beforeLaunch.calls.every(
        (input) =>
          input.maxWaitMs! > 0 &&
          input.maxWaitMs! <= limits.operations.runWaitMaxMs,
      ),
    ).toBe(true);
    expect(result).toMatchObject({
      ok: true,
      result: {
        launched: true,
        status: { version: 3, startedAt: '2026-01-01T00:00:00.000Z' },
      },
    });
  });

  it('returns false only with the actual terminal outcome before launch', async () => {
    const h = readyHarness();
    const nativeFailure = {
      kind: 'launch-failure',
      error: {
        code: 'NATIVE_ERROR',
        phase: 'launch',
        message: 'owned launch failed',
        retryable: false,
        certainty: 'proved',
      },
    };
    h.wait
      .mockResolvedValueOnce(h.status(2))
      .mockResolvedValueOnce(
        h.status(3, { terminal: 'failed', terminalCause: nativeFailure }),
      );
    await expect(
      h.context.dispatch('ready', { operation: 'op-1' }, h.call.signal),
    ).resolves.toMatchObject({
      ok: true,
      result: {
        launched: false,
        status: {
          version: 3,
          terminal: 'failed',
          terminalCause: nativeFailure,
          startedAt: null,
        },
      },
    });
  });

  it('returns an uncertain launch failure as the exact error instead of settled no-launch', async () => {
    const h = readyHarness();
    const error = {
      code: 'NATIVE_ERROR',
      phase: 'launch',
      message: 'creation is still owned',
      retryable: true,
      certainty: 'uncertain',
      nativeCode: 996,
    };
    h.wait.mockResolvedValueOnce(
      h.status(2, {
        terminal: 'failed',
        terminalCause: { kind: 'launch-failure', error },
      }),
    );
    const result = await h.context.dispatch(
      'ready',
      { operation: 'op-1' },
      h.call.signal,
    );
    expect(result.ok).toBe(false);
    if (result.ok)
      throw new Error('uncertain creation was reported as settled');
    expect(result.error).toEqual(error);
    expect(h.wait).toHaveBeenCalledTimes(1);
  });

  it('reports an observed launch even with an earlier uncertain launch-failure cause', async () => {
    const h = readyHarness();
    const terminalCause = {
      kind: 'launch-failure',
      error: {
        code: 'NATIVE_ERROR',
        phase: 'launch',
        message: 'earlier creation reply was uncertain',
        retryable: true,
        certainty: 'uncertain',
      },
    };
    h.wait.mockResolvedValueOnce(
      h.status(2, {
        terminal: 'failed',
        terminalCause,
        startedAt: '2026-01-01T00:00:00.000Z',
      }),
    );
    await expect(
      h.context.dispatch('ready', { operation: 'op-1' }, h.call.signal),
    ).resolves.toMatchObject({
      ok: true,
      result: {
        launched: true,
        status: { terminalCause, startedAt: '2026-01-01T00:00:00.000Z' },
      },
    });
  });

  it.each(['call', 'cell'] as const)(
    'interrupts held readiness on %s settlement and ignores late launch',
    async (which) => {
      const h = readyHarness();
      let release!: (
        result: Awaited<ReturnType<ManagedOperationBroker['wait']>>,
      ) => void;
      h.wait.mockImplementationOnce(
        () =>
          new Promise((resolve) => {
            release = resolve;
          }),
      );
      let settled: unknown;
      const pending = h.context
        .dispatch('ready', { operation: 'op-1' }, h.call.signal)
        .then((result) => {
          settled = result;
          return result;
        });
      (which === 'call' ? h.call : h.completion).abort();
      await new Promise<void>((resolve) => setImmediate(resolve));
      const interrupted = settled;
      release(h.status(2, { startedAt: '2026-01-01T00:00:00.000Z' }));
      await pending;
      expect(interrupted).toMatchObject({
        ok: false,
        error: { code: 'SESSION_RESET', phase: 'admission' },
      });
      expect(settled).toEqual(interrupted);
      expect(h.wait).toHaveBeenCalledTimes(1);
    },
  );

  it('checks isActive again after a bounded wait instead of returning late launch', async () => {
    const h = readyHarness();
    h.wait.mockImplementationOnce(async () => {
      h.deactivate();
      return h.status(2, { startedAt: '2026-01-01T00:00:00.000Z' });
    });
    await expect(
      h.context.dispatch('ready', { operation: 'op-1' }, h.call.signal),
    ).resolves.toMatchObject({ ok: false, error: { code: 'SESSION_RESET' } });
  });

  it('preserves the exact broker error while readiness is pending', async () => {
    const h = readyHarness();
    const error = {
      code: 'SESSION_RESET' as const,
      phase: 'read' as const,
      message: 'generation retired',
      retryable: false,
      certainty: 'proved' as const,
    };
    h.wait.mockResolvedValueOnce({ ok: false, error });
    const result = await h.context.dispatch(
      'ready',
      { operation: 'op-1' },
      h.call.signal,
    );
    expect(result).toMatchObject({ ok: false, error });
  });

  it('refuses readiness from an already completed cell without observing the broker', async () => {
    const h = readyHarness();
    h.completion.abort();
    await expect(
      h.context.dispatch('ready', { operation: 'op-1' }, h.call.signal),
    ).resolves.toMatchObject({ ok: false, error: { code: 'SESSION_RESET' } });
    expect(h.wait).not.toHaveBeenCalled();
  });

  it('keeps wait as one bounded observation with its requested cursor', async () => {
    const h = readyHarness();
    h.wait.mockResolvedValueOnce(h.status(2));
    await expect(
      h.context.dispatch(
        'wait',
        { operation: 'op-1', timeoutMs: 25, afterVersion: 1 },
        h.call.signal,
      ),
    ).resolves.toMatchObject({
      ok: true,
      result: { done: false, status: { version: 2, startedAt: null } },
    });
    expect(h.wait).toHaveBeenCalledExactlyOnceWith({
      session: 'handle',
      operation: 'op-1',
      maxWaitMs: 25,
      afterVersion: 1,
    });
  });
});

describe('managed I/O pipeline dispatch', () => {
  it('runs the pipeline kind and shapes the view from explicit stage identities', async () => {
    const { requests, broker, registry, admission } =
      successHarness(pipelineStatus());
    const context = createManagedIoContext(
      { registry, broker, admission, limits },
      {
        session: 'handle',
        isActive: () => true,
        completion: new AbortController().signal,
        onOperation: () => undefined,
      },
    );
    const spec = {
      kind: 'pipeline',
      requestId: 'r1.1700000000000.' + 'b'.repeat(32),
      stages: [{ program: 'a.exe' }, { program: 'b.exe' }],
      stdin: 'pipe',
      completion: 'strict',
    };
    const result = await context.dispatch(
      'pipeline',
      spec,
      new AbortController().signal,
    );
    expect(requests).toHaveLength(1);
    expect(requests[0].spec).toMatchObject({ kind: 'pipeline', stdin: 'pipe' });
    expect(result.ok).toBe(true);
    if (!result.ok) return;
    const view = (result.result as { streams: Record<string, unknown> })
      .streams;
    expect(view).toMatchObject({
      kind: 'pipeline',
      stdin: { streamNumber: 10 },
      stdout: { streamNumber: 14 },
      stderr: [
        { stageIndex: 0, stream: { streamNumber: 12 } },
        { stageIndex: 1, stream: { streamNumber: 15 } },
      ],
    });
    const stderr = (view as { stderr: Array<{ stageIndex: number }> }).stderr;
    expect(stderr.map((item) => item.stageIndex)).toEqual([0, 1]);
    const stages = (view as { stages: Array<{ index: number }> }).stages;
    expect(stages.map((item) => item.index)).toEqual([0, 1]);
  });

  it('refuses malformed pipeline requests and a closed cell before dispatch', async () => {
    const { requests, broker, registry, admission } =
      successHarness(pipelineStatus());
    const context = createManagedIoContext(
      { registry, broker, admission, limits },
      {
        session: 'handle',
        isActive: () => true,
        completion: new AbortController().signal,
        onOperation: () => undefined,
      },
    );
    expect(
      await context.dispatch(
        'pipeline',
        { kind: 'spawn', requestId: 'r1.1700000000000.' + 'c'.repeat(32) },
        new AbortController().signal,
      ),
    ).toMatchObject({ ok: false, error: { code: 'ARGUMENT_INVALID' } });
    expect(
      await context.dispatch('pipeline', {}, new AbortController().signal),
    ).toMatchObject({ ok: false, error: { code: 'ARGUMENT_INVALID' } });
    const aborted = new AbortController();
    aborted.abort();
    expect(
      await context.dispatch(
        'pipeline',
        {
          kind: 'pipeline',
          requestId: 'r1.1700000000000.' + 'd'.repeat(32),
        },
        aborted.signal,
      ),
    ).toMatchObject({ ok: false, error: { code: 'SESSION_RESET' } });
    expect(requests).toHaveLength(0);
  });

  it('keeps the old process view for a spawn result', async () => {
    const status = {
      ...pipelineStatus(),
      stages: [],
      streams: [
        streamStatus('process-stdin', 'in', 3),
        streamStatus('process-stdout', 'out', 1),
        streamStatus('process-stderr', 'out', 2),
      ],
    };
    const { broker, registry, admission } = successHarness(status);
    const context = createManagedIoContext(
      { registry, broker, admission, limits },
      {
        session: 'handle',
        isActive: () => true,
        completion: new AbortController().signal,
        onOperation: () => undefined,
      },
    );
    const result = await context.dispatch(
      'spawn',
      {
        kind: 'spawn',
        requestId: 'r1.1700000000000.' + 'e'.repeat(32),
      },
      new AbortController().signal,
    );
    if (!result.ok) throw result.error;
    expect((result.result as { streams: { kind: string } }).streams.kind).toBe(
      'process',
    );
  });
});

describe('managed I/O terminal view and resize', () => {
  function terminalStatus() {
    return {
      ...pipelineStatus(),
      startedAt: '2026-01-01T00:00:00.000Z',
      stages: [],
      streams: [
        streamStatus('terminal-input', 'in', 10),
        streamStatus('terminal-output', 'out', 11),
      ],
    };
  }

  function contextFor(
    harnessed: ReturnType<typeof successHarness>,
    isActive: () => boolean = () => true,
  ) {
    return createManagedIoContext(
      {
        registry: harnessed.registry,
        broker: harnessed.broker,
        admission: harnessed.admission,
        limits,
      },
      {
        session: 'handle',
        isActive,
        completion: new AbortController().signal,
        onOperation: () => undefined,
      },
    );
  }

  it('preserves the requested terminal view and explicit pair across spawn and ready', async () => {
    const harnessed = successHarness(terminalStatus());
    const context = contextFor(harnessed);
    const spawned = await context.dispatch(
      'spawn',
      {
        kind: 'spawn',
        requestId: 'r1.1700000000000.' + 'f'.repeat(32),
        program: 'cmd.exe',
        mode: 'terminal',
        terminal: { cols: 80, rows: 24 },
      },
      new AbortController().signal,
    );
    if (!spawned.ok) throw spawned.error;
    expect(
      (spawned.result as { streams: Record<string, unknown> }).streams,
    ).toMatchObject({
      kind: 'terminal',
      input: { streamNumber: 10, kind: 'terminal-input', direction: 'in' },
      output: { streamNumber: 11, kind: 'terminal-output', direction: 'out' },
    });
    const ready = await context.dispatch(
      'ready',
      { operation: 'op-1' },
      new AbortController().signal,
    );
    if (!ready.ok) throw ready.error;
    expect(
      (
        ready.result as {
          status: { streams: Array<{ stream: { kind: string } }> };
        }
      ).status.streams.map((item) => item.stream.kind),
    ).toEqual(['terminal-input', 'terminal-output']);
    expect((harnessed.requests[0]?.spec as { mode?: string }).mode).toBe(
      'terminal',
    );
  });

  it('dispatches resize before the stream branch under the same cell fence', async () => {
    const harnessed = successHarness(terminalStatus());
    const context = contextFor(harnessed);
    const resized = await context.dispatch(
      'resize',
      { operation: 'op-1', cols: 100, rows: 40 },
      new AbortController().signal,
    );
    expect(resized).toMatchObject({
      ok: true,
      result: { cols: 100, rows: 40, applied: true },
    });
    expect(harnessed.resizes).toEqual([
      { session: 'handle', operation: 'op-1', cols: 100, rows: 40 },
    ]);

    for (const geometry of [
      { cols: 0, rows: 24 },
      { cols: 1001, rows: 24 },
      { cols: 80.5, rows: 24 },
      { cols: 80, rows: -1 },
    ]) {
      expect(
        await context.dispatch(
          'resize',
          { operation: 'op-1', ...geometry },
          new AbortController().signal,
        ),
      ).toMatchObject({ ok: false, error: { code: 'ARGUMENT_INVALID' } });
    }
    expect(harnessed.resizes).toHaveLength(1);

    const stopped = contextFor(harnessed, () => false);
    expect(
      await stopped.dispatch(
        'resize',
        { operation: 'op-1', cols: 90, rows: 30 },
        new AbortController().signal,
      ),
    ).toMatchObject({ ok: false, error: { code: 'SESSION_RESET' } });
    const aborted = new AbortController();
    aborted.abort();
    expect(
      await context.dispatch(
        'resize',
        { operation: 'op-1', cols: 90, rows: 30 },
        aborted.signal,
      ),
    ).toMatchObject({ ok: false, error: { code: 'SESSION_RESET' } });
    expect(harnessed.resizes).toHaveLength(1);
  });
});

describe('managed input offsets', () => {
  function inputHarness() {
    const harnessed = successHarness(pipelineStatus());
    const offsets: number[] = [];
    Object.assign(harnessed.broker, {
      write: async (input: { offset: number; bytes: Uint8Array }) => {
        offsets.push(input.offset);
        return {
          ok: true as const,
          value: {
            acceptedBytes: input.bytes.byteLength,
            nextOffset: input.offset + input.bytes.byteLength,
          },
        };
      },
      closeStdin: async (input: { finalOffset: number }) => {
        offsets.push(input.finalOffset);
        return { ok: true as const, value: { fence: 'queued' } };
      },
    });
    const context = createManagedIoContext(
      {
        registry: harnessed.registry,
        broker: harnessed.broker,
        admission: harnessed.admission,
        limits,
      },
      {
        session: 'handle',
        isActive: () => true,
        completion: new AbortController().signal,
        onOperation: () => undefined,
      },
    );
    const stream = streamRef('process-stdin', 'in', 10);
    const write = (offset: unknown) =>
      context.dispatch(
        'write',
        {
          operation: 'op-1',
          stream,
          writeId: 'w',
          offset,
          data: 'AQID',
          encoding: 'base64',
        },
        new AbortController().signal,
      );
    const closeStdin = (finalOffset: unknown) =>
      context.dispatch(
        'closeStdin',
        { operation: 'op-1', stream, finalOffset },
        new AbortController().signal,
      );
    return { offsets, write, closeStdin };
  }

  it('accepts the decimal-string form the MCP surface accepts', async () => {
    const { offsets, write, closeStdin } = inputHarness();
    expect(await write('0')).toMatchObject({
      ok: true,
      result: { nextOffset: 3 },
    });
    expect(await closeStdin('3')).toMatchObject({ ok: true });
    expect(offsets).toEqual([0, 3]);
  });

  it('refuses an above-ceiling offset in either form with STREAM_OFFSET_OVERFLOW', async () => {
    const { offsets, write, closeStdin } = inputHarness();
    for (const above of ['9007199254740992', 2 ** 53]) {
      expect(await write(above)).toMatchObject({
        ok: false,
        error: { code: 'STREAM_OFFSET_OVERFLOW' },
      });
      expect(await closeStdin(above)).toMatchObject({
        ok: false,
        error: { code: 'STREAM_OFFSET_OVERFLOW' },
      });
    }
    for (const malformed of ['-1', '1.5', '0x10', '', 1.5, null]) {
      expect(await write(malformed)).toMatchObject({
        ok: false,
        error: { code: 'ARGUMENT_INVALID' },
      });
      expect(await closeStdin(malformed)).toMatchObject({
        ok: false,
        error: { code: 'ARGUMENT_INVALID' },
      });
    }
    expect(offsets).toEqual([]);
  });
});

describe('managed cancellation grace', () => {
  const pending = {
    cleanupComplete: false,
    cleanupCertainty: 'proved' as const,
    cleanupScope: 'job' as const,
  };
  const complete = {
    cleanupComplete: true,
    cleanupCertainty: 'proved' as const,
    cleanupScope: 'job' as const,
  };

  function cancelHarness(
    current: typeof pending,
    settled: typeof pending | null,
  ) {
    const calls: Array<{ method: string; input: unknown }> = [];
    const broker = {
      cancel: async (input: unknown) => {
        calls.push({ method: 'cancel', input });
        return {
          ok: true as const,
          value: {
            requested: true,
            acknowledgedAt: '2026-01-01T00:00:00.000Z',
            cleanup: 'pending' as const,
            scope: 'job' as const,
            discarded: null,
          },
        };
      },
      status: async () => ({ ok: true as const, value: current }),
      wait: async (input: { maxWaitMs?: number }) => {
        calls.push({ method: 'wait', input });
        if (settled === null) {
          await new Promise((resolve) => setTimeout(resolve, input.maxWaitMs));
          return {
            ok: true as const,
            value: { status: current, changed: false },
          };
        }
        return { ok: true as const, value: { status: settled, changed: true } };
      },
    } as unknown as ManagedOperationBroker;
    const registry = { describe: () => null } as unknown as OperationRegistry;
    const admission = {
      retryTimestamp: () => 1,
      lookup: async () => null,
    } as unknown as AdmissionService;
    const context = createManagedIoContext(
      { registry, broker, admission, limits },
      {
        session: 'handle',
        isActive: () => true,
        completion: new AbortController().signal,
        onOperation: () => undefined,
      },
    );
    return { calls, context };
  }

  it('waits a custom interval and reports the cleanup it observed', async () => {
    const { calls, context } = cancelHarness(pending, complete);
    const result = await context.dispatch(
      'cancel',
      { operation: 'op-1', gracefulMs: 50 },
      new AbortController().signal,
    );
    expect(result).toMatchObject({
      ok: true,
      result: { requested: true, cleanup: 'complete', scope: 'job' },
    });
    expect(calls.map((call) => call.method)).toEqual(['cancel', 'wait']);
    expect(calls[0]?.input).toEqual({ session: 'handle', operation: 'op-1' });
    const waited = calls[1]?.input as { maxWaitMs: number };
    expect(waited.maxWaitMs).toBeGreaterThan(0);
    expect(waited.maxWaitMs).toBeLessThanOrEqual(50);
  });

  it('skips the wait when cleanup is already complete', async () => {
    const { calls, context } = cancelHarness(complete, null);
    const result = await context.dispatch(
      'cancel',
      { operation: 'op-1', gracefulMs: 50 },
      new AbortController().signal,
    );
    expect(result).toMatchObject({
      ok: true,
      result: { requested: true, cleanup: 'complete' },
    });
    expect(calls.map((call) => call.method)).toEqual(['cancel']);
  });

  it('refuses an interval that is not an exact non-negative count in bounds', async () => {
    const { calls, context } = cancelHarness(pending, null);
    for (const gracefulMs of [
      -1,
      1.5,
      limits.cancellation.cleanupObjectiveMs + 1,
    ]) {
      expect(
        await context.dispatch(
          'cancel',
          { operation: 'op-1', gracefulMs },
          new AbortController().signal,
        ),
      ).toMatchObject({
        ok: false,
        error: { code: 'ARGUMENT_INVALID', phase: 'admission' },
      });
    }
    expect(calls).toEqual([]);
  });
});
