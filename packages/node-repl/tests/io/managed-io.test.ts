/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

import { describe, expect, it } from 'vitest';

import {
  createManagedIo,
  setCurrentManagedIo,
} from '../../src/runtime/managed-io.mjs';

const LIMITS = {
  requestMaxBytes: 4_096,
  replyMaxBytes: 4_096,
  writeMaxBytes: 1_024,
  readMaxBytes: 1_024,
  pendingMax: 2,
};

type ManagedIo = ReturnType<typeof createManagedIo>;

interface TestFrame {
  readonly type: 'ioRequest';
  readonly execId: string;
  readonly callId: string;
  readonly method: string;
  readonly payload: Record<string, unknown>;
}

function isTestFrame(value: object): value is TestFrame {
  const frame = value as Record<string, unknown>;
  return (
    frame['type'] === 'ioRequest' &&
    typeof frame['execId'] === 'string' &&
    typeof frame['callId'] === 'string' &&
    typeof frame['method'] === 'string' &&
    frame['payload'] !== null &&
    typeof frame['payload'] === 'object'
  );
}

function stringField(frame: TestFrame, key: string): string {
  const value = frame.payload[key];
  if (typeof value !== 'string') {
    throw new Error(`expected string payload field ${key}`);
  }
  return value;
}

function frameOf(sent: readonly TestFrame[], method: string): TestFrame {
  const frame = sent.find((entry) => entry.method === method);
  if (frame === undefined) {
    throw new Error(`no ${method} frame was sent`);
  }
  return frame;
}

interface ViewStreams {
  readonly stdin: null;
  readonly stdout: { readonly streamNumber: number };
  readonly stderr: { readonly streamNumber: number };
}

interface StubView {
  readonly operationId: string;
  readonly requestId: string;
  readonly streams: ViewStreams | null;
}

function view(operationId = 'op-1'): StubView {
  return {
    operationId,
    requestId: 'r1.1.0123456789abcdef0123456789abcdef',
    streams: {
      stdin: null,
      stdout: { streamNumber: 1 },
      stderr: { streamNumber: 2 },
    },
  };
}

function bridgeFor(
  execId: string,
  signal: AbortSignal = new AbortController().signal,
): { managed: ManagedIo; sent: TestFrame[] } {
  const sent: TestFrame[] = [];
  const managed = createManagedIo({
    sendFrame: (frame: object) => {
      if (!isTestFrame(frame)) {
        throw new Error('managed-I/O sent an unrecognized frame');
      }
      sent.push(frame);
    },
    execId,
    retryTimestamp: 7,
    mintRequestId: (seed: number) => `r1.${seed}.${'a'.repeat(32)}`,
    limits: LIMITS,
    signal,
  });
  setCurrentManagedIo(managed);
  return { managed, sent };
}

function resolve(
  managed: ManagedIo,
  execId: string,
  callId: string,
  result: StubView = view(),
) {
  managed.handleResult({
    type: 'ioResult',
    execId,
    callId,
    result: { ok: true, response: {}, result },
  });
}

describe('managed-I/O facade', () => {
  it('returns a managed command-file handle without interpreting its arguments', async () => {
    const { managed, sent } = bridgeFor('exec-cmd');
    const spec = {
      requestId: 'r1.1.' + 'a'.repeat(32),
      path: 'npm.cmd',
      args: ['', '%PATH%', 'a&b'],
    };
    const pending = managed.bridge.cmdFile(spec);
    expect(sent[0]).toMatchObject({ method: 'cmdFile', payload: spec });
    resolve(managed, 'exec-cmd', sent[0].callId);
    const handle = await pending;
    expect(handle.operationId).toBe('op-1');
    expect(typeof handle.cancel).toBe('function');
    setCurrentManagedIo(null);
  });
  it('mints request ids from the host seed, not a kernel clock', () => {
    const { managed } = bridgeFor('exec-1');
    const id = managed.bridge.newRequestId();
    expect(id).toBe(`r1.7.${'a'.repeat(32)}`);
    setCurrentManagedIo(null);
  });

  it('fails closed when no request-id minter was injected', () => {
    const managed = createManagedIo({
      sendFrame: () => {},
      execId: 'exec-x',
      retryTimestamp: 3,
      limits: LIMITS,
      signal: new AbortController().signal,
    });
    expect(() => managed.bridge.newRequestId()).toThrow(/no request-id minter/);
  });

  it('keeps the durable request id and uses an ephemeral call id on the wire', async () => {
    const { managed, sent } = bridgeFor('exec-1');
    const spec = {
      requestId: 'r1.1.0123456789abcdef0123456789abcdef',
      program: 'echo',
      mode: 'bytes',
    };
    const pending = managed.bridge.spawn(spec);
    expect(sent[0]).toMatchObject({
      type: 'ioRequest',
      execId: 'exec-1',
      callId: 'exec-1:1',
      method: 'spawn',
    });
    expect(sent[0].payload['requestId']).toBe(spec.requestId);
    resolve(managed, 'exec-1', sent[0].callId);
    const handle = await pending;
    expect(handle.operationId).toBe('op-1');
    expect(handle.requestId).toBe(view().requestId);
    setCurrentManagedIo(null);
  });

  it('lets a session-lifetime handle from one cell address the next cell bridge', async () => {
    const first = bridgeFor('exec-1');
    const pending = first.managed.bridge.spawn({
      requestId: 'r1.1.0123456789abcdef0123456789abcdef',
      program: 'echo',
      mode: 'bytes',
    });
    resolve(first.managed, 'exec-1', first.sent[0].callId);
    const handle = await pending;
    first.managed.settle();

    const second = bridgeFor('exec-2');
    const status = handle.status();
    expect(second.sent[0]).toMatchObject({
      type: 'ioRequest',
      execId: 'exec-2',
      method: 'status',
      payload: { operation: 'op-1' },
    });
    second.managed.handleResult({
      type: 'ioResult',
      execId: 'exec-2',
      callId: second.sent[0].callId,
      result: { ok: true, response: {}, result: { state: 'running' } },
    });
    await expect(status).resolves.toEqual({ state: 'running' });
    setCurrentManagedIo(null);
  });

  it('rejects handle calls when no cell is executing', async () => {
    const { managed, sent } = bridgeFor('exec-1');
    const pending = managed.bridge.spawn({
      requestId: 'r1.1.0123456789abcdef0123456789abcdef',
      program: 'echo',
      mode: 'bytes',
    });
    resolve(managed, 'exec-1', sent[0].callId);
    const handle = await pending;
    setCurrentManagedIo(null);
    expect(() => handle.status()).toThrow('no managed-I/O cell');
  });

  it('bounds writes by raw bytes, not by base64 text length', async () => {
    const { managed, sent } = bridgeFor('exec-1');
    const pending = managed.bridge.spawn({
      requestId: 'r1.1.0123456789abcdef0123456789abcdef',
      program: 'echo',
      mode: 'bytes',
    });
    resolve(managed, 'exec-1', sent[0].callId);
    const handle = await pending;
    setCurrentManagedIo(managed);
    const raw = new Uint8Array(800);
    const write = handle.write({
      stream: { streamNumber: 1 },
      writeId: 'w1',
      offset: 0,
      bytes: raw,
    });
    const frame = frameOf(sent, 'write');
    expect(stringField(frame, 'encoding')).toBe('base64');
    expect(Buffer.from(stringField(frame, 'data'), 'base64').length).toBe(800);
    managed.handleResult({
      type: 'ioResult',
      execId: 'exec-1',
      callId: frame.callId,
      result: {
        ok: true,
        response: {},
        result: { acceptedBytes: 800, nextOffset: 800, replayed: false },
      },
    });
    await expect(write).resolves.toMatchObject({ acceptedBytes: 800 });
    expect(() =>
      handle.write({
        stream: { streamNumber: 1 },
        writeId: 'w2',
        offset: 800,
        bytes: new Uint8Array(1_025),
      }),
    ).toThrow(/raw byte bound/);
    setCurrentManagedIo(null);
  });

  it('rejects a retained read above its bound instead of clamping', async () => {
    const { managed, sent } = bridgeFor('exec-1');
    const pending = managed.bridge.spawn({
      requestId: 'r1.1.0123456789abcdef0123456789abcdef',
      program: 'echo',
      mode: 'bytes',
    });
    resolve(managed, 'exec-1', sent[0].callId);
    const handle = await pending;
    setCurrentManagedIo(managed);
    expect(() =>
      handle.readRetained({
        stream: { streamNumber: 1 },
        cursor: 0,
        maxBytes: 1_025,
        decoder: 'bytes',
      }),
    ).toThrow(/exceeds its bound/);
    setCurrentManagedIo(null);
  });

  it('refreshes stream references from status replies', async () => {
    const { managed, sent } = bridgeFor('exec-1');
    const pending = managed.bridge.spawn({
      requestId: 'r1.1.0123456789abcdef0123456789abcdef',
      program: 'echo',
      mode: 'bytes',
    });
    resolve(managed, 'exec-1', sent[0].callId, {
      operationId: 'op-1',
      requestId: 'r1.1.0123456789abcdef0123456789abcdef',
      streams: null,
    });
    const handle = await pending;
    setCurrentManagedIo(managed);
    const status = handle.status();
    const statusFrame = frameOf(sent, 'status');
    managed.handleResult({
      type: 'ioResult',
      execId: 'exec-1',
      callId: statusFrame.callId,
      result: {
        ok: true,
        response: {},
        result: {
          state: 'running',
          streams: {
            stdin: null,
            stdout: { streamNumber: 5 },
            stderr: { streamNumber: 6 },
          },
        },
      },
    });
    await status;
    expect(handle.streams).toMatchObject({ stdout: { streamNumber: 5 } });
    setCurrentManagedIo(null);
  });

  it('bounds pending calls and aggregate pending bytes', async () => {
    const { managed } = bridgeFor('exec-1');
    void managed.bridge.spawn({
      requestId: 'r1.1.0123456789abcdef0123456789abcdef',
      program: 'echo',
      mode: 'bytes',
    });
    void managed.bridge.spawn({
      requestId: 'r1.2.0123456789abcdef0123456789abcdef',
      program: 'echo',
      mode: 'bytes',
    });
    await expect(
      managed.bridge.spawn({
        requestId: 'r1.3.0123456789abcdef0123456789abcdef',
        program: 'echo',
        mode: 'bytes',
      }),
    ).rejects.toMatchObject({ code: 'CAPACITY_EXCEEDED' });
    setCurrentManagedIo(null);
  });

  it('rejects and aborts pending calls when the cell settles', async () => {
    const { managed } = bridgeFor('exec-1');
    const pending = managed.bridge.spawn({
      requestId: 'r1.1.0123456789abcdef0123456789abcdef',
      program: 'echo',
      mode: 'bytes',
    });
    managed.settle();
    await expect(pending).rejects.toMatchObject({
      code: 'CAPABILITY_UNAVAILABLE',
    });
    setCurrentManagedIo(null);
  });

  it('preserves the structured error from a failed ToolResult', async () => {
    const { managed, sent } = bridgeFor('exec-1');
    const pending = managed.bridge.spawn({
      requestId: 'r1.1.0123456789abcdef0123456789abcdef',
      program: 'echo',
      mode: 'bytes',
    });
    managed.handleResult({
      type: 'ioResult',
      execId: 'exec-1',
      callId: sent[0].callId,
      result: {
        ok: false,
        response: { visibleText: 'denied' },
        error: { code: 'OPERATION_NOT_OWNED', message: 'not yours' },
      },
    });
    await expect(pending).rejects.toMatchObject({
      code: 'OPERATION_NOT_OWNED',
      message: 'not yours',
    });
    setCurrentManagedIo(null);
  });
});

function pipelineViewStub(overrides: Record<string, unknown> = {}) {
  return {
    operationId: 'op-p',
    requestId: 'r1.1.0123456789abcdef0123456789abcdef',
    streams: {
      kind: 'pipeline',
      stdin: null,
      stdout: { streamNumber: 14 },
      stderr: [
        { stageIndex: 0, stream: { streamNumber: 12 } },
        { stageIndex: 1, stream: { streamNumber: 15 } },
      ],
      stages: [],
    },
    ...overrides,
  };
}

function resolveAny(
  managed: ManagedIo,
  execId: string,
  callId: string,
  result: unknown,
) {
  managed.handleResult({
    type: 'ioResult',
    execId,
    callId,
    result: { ok: true, response: {}, result },
  });
}

function pipelineStatusFromWire(streams: unknown[], stages: unknown[] = []) {
  return { state: 'running', streams, stages };
}

describe('managed-I/O pipeline facade', () => {
  it('sends the pipeline method and keeps the pipeline view across status refresh', async () => {
    const { managed, sent } = bridgeFor('exec-p');
    const spec = {
      requestId: 'r1.1.0123456789abcdef0123456789abcdef',
      stages: [{ program: 'a.exe' }, { program: 'b.exe' }],
      stdin: 'pipe',
      completion: 'strict',
    };
    const pending = managed.bridge.pipeline(spec);
    expect(sent[0]).toMatchObject({ method: 'pipeline' });
    expect(sent[0].payload['requestId']).toBe(spec.requestId);
    resolveAny(managed, 'exec-p', sent[0].callId, pipelineViewStub());
    const handle = await pending;
    expect(handle.streams).toMatchObject({ kind: 'pipeline' });
    setCurrentManagedIo(managed);

    const status = handle.status();
    const statusFrame = frameOf(sent, 'status');
    resolveAny(
      managed,
      'exec-p',
      statusFrame.callId,
      pipelineStatusFromWire(
        [
          {
            stageIndex: 1,
            stream: {
              streamNumber: 15,
              direction: 'out',
              kind: 'process-stderr',
            },
          },
          {
            stream: {
              streamNumber: 10,
              direction: 'in',
              kind: 'process-stdin',
            },
          },
          {
            stageIndex: 0,
            stream: {
              streamNumber: 12,
              direction: 'out',
              kind: 'process-stderr',
            },
          },
          // No stage identity: never guessed into a stderr slot.
          {
            stream: {
              streamNumber: 99,
              direction: 'out',
              kind: 'process-stderr',
            },
          },
          {
            stageIndex: 1,
            stream: {
              streamNumber: 14,
              direction: 'out',
              kind: 'process-stdout',
            },
          },
        ],
        [{ index: 0 }, { index: 1 }],
      ),
    );
    await status;
    const view = handle.streams as {
      kind: string;
      stdin: { streamNumber: number } | null;
      stdout: { streamNumber: number } | null;
      stderr: Array<{ stageIndex: number; stream: { streamNumber: number } }>;
      stages: Array<{ index: number }>;
    };
    expect(view.kind).toBe('pipeline');
    expect(view.stdin?.streamNumber).toBe(10);
    expect(view.stdout?.streamNumber).toBe(14);
    expect(view.stderr.map((item) => item.stageIndex)).toEqual([0, 1]);
    expect(view.stderr.map((item) => item.stream.streamNumber)).toEqual([
      12, 15,
    ]);
    expect(view.stages.map((item) => item.index)).toEqual([0, 1]);
    setCurrentManagedIo(null);
  });

  it('reports null and empty refs while the graph is opening', async () => {
    const { managed, sent } = bridgeFor('exec-open');
    const pending = managed.bridge.pipeline({
      requestId: 'r1.1.0123456789abcdef0123456789abcdef',
      stages: [{ program: 'a.exe' }],
    });
    resolveAny(managed, 'exec-open', sent[0].callId, {
      ...pipelineViewStub(),
      streams: null,
    });
    const handle = await pending;
    setCurrentManagedIo(managed);
    expect(handle.streams).toBeNull();
    const ready = handle.ready();
    const frame = frameOf(sent, 'ready');
    resolveAny(managed, 'exec-open', frame.callId, {
      launched: false,
      status: pipelineStatusFromWire([], []),
    });
    await ready;
    expect(handle.streams).toEqual({
      kind: 'pipeline',
      stdin: null,
      stdout: null,
      stderr: [],
      stages: [],
    });
    setCurrentManagedIo(null);
  });

  it('addresses each stderr selector explicitly and preserves the per-stream cursor map', async () => {
    const { managed, sent } = bridgeFor('exec-read');
    const pending = managed.bridge.pipeline({
      requestId: 'r1.1.0123456789abcdef0123456789abcdef',
      stages: [{ program: 'a.exe' }, { program: 'b.exe' }],
    });
    resolveAny(managed, 'exec-read', sent[0].callId, pipelineViewStub());
    const handle = await pending;
    setCurrentManagedIo(managed);
    const view = handle.streams as {
      stderr: Array<{ stageIndex: number; stream: Record<string, unknown> }>;
    };
    for (const entry of view.stderr) {
      const read = handle.readRetained({
        stream: entry.stream,
        cursor: 0,
        maxBytes: 64,
        decoder: 'utf-8',
      });
      const frame = sent[sent.length - 1];
      expect(frame.method).toBe('readRetained');
      expect(
        (frame.payload['stream'] as { streamNumber: number }).streamNumber,
      ).toBe(entry.stream['streamNumber']);
      resolveAny(managed, 'exec-read', frame.callId, {
        data: 'x',
        cursor: { streams: { [String(entry.stream['streamNumber'])]: 1 } },
      });
      await expect(read).resolves.toMatchObject({
        cursor: { streams: { [String(entry.stream['streamNumber'])]: 1 } },
      });
    }
    setCurrentManagedIo(null);
  });

  it('rejects pending pipeline calls when the cell settles', async () => {
    const { managed } = bridgeFor('exec-settle');
    const pending = managed.bridge.pipeline({
      requestId: 'r1.1.0123456789abcdef0123456789abcdef',
      stages: [{ program: 'a.exe' }],
    });
    managed.settle();
    await expect(pending).rejects.toMatchObject({
      code: 'CAPABILITY_UNAVAILABLE',
    });
    setCurrentManagedIo(null);
  });
});

describe('managed-I/O terminal facade', () => {
  const inputRef = {
    streamNumber: 10,
    kind: 'terminal-input',
    direction: 'in',
    workerIncarnation: 'w1',
  };
  const outputRef = {
    streamNumber: 11,
    kind: 'terminal-output',
    direction: 'out',
    workerIncarnation: 'w1',
  };
  const terminalView = () => ({
    operationId: 'op-t',
    requestId: 'r1.1.0123456789abcdef0123456789abcdef',
    streams: { kind: 'terminal', input: inputRef, output: outputRef },
  });
  const terminalStatus = (base = 20) => ({
    state: 'running',
    streams: [
      { stream: { ...inputRef, streamNumber: base } },
      { stream: { ...outputRef, streamNumber: base + 1 } },
    ],
  });

  it('keeps the terminal pair across provisional/ready refresh and sends resize', async () => {
    const { managed, sent } = bridgeFor('exec-t');
    const pending = managed.bridge.spawn({
      requestId: 'r1.1.0123456789abcdef0123456789abcdef',
      program: 'cmd.exe',
      mode: 'terminal',
      terminal: { cols: 80, rows: 24 },
    });
    resolve(managed, 'exec-t', sent[0].callId, terminalView() as never);
    const handle = await pending;
    expect(handle.streams).toMatchObject({
      kind: 'terminal',
      input: { streamNumber: 10, direction: 'in' },
      output: { streamNumber: 11, direction: 'out' },
    });
    setCurrentManagedIo(managed);
    const ready = handle.ready();
    const readyFrame = frameOf(sent, 'ready');
    managed.handleResult({
      type: 'ioResult',
      execId: 'exec-t',
      callId: readyFrame.callId,
      result: {
        ok: true,
        response: {},
        result: { launched: false, status: terminalStatus() },
      },
    });
    await ready;
    expect(handle.streams).toMatchObject({
      kind: 'terminal',
      input: { streamNumber: 20 },
      output: { streamNumber: 21 },
    });

    const resized = handle.resize({ cols: 100, rows: 40 });
    const resizeFrame = frameOf(sent, 'resize');
    expect(resizeFrame.payload).toMatchObject({
      operation: 'op-t',
      cols: 100,
      rows: 40,
    });
    managed.handleResult({
      type: 'ioResult',
      execId: 'exec-t',
      callId: resizeFrame.callId,
      result: {
        ok: true,
        response: {},
        result: { cols: 100, rows: 40, applied: true },
      },
    });
    expect(await resized).toMatchObject({ applied: true });
    await expect(handle.resize({ cols: 0, rows: 40 })).rejects.toMatchObject({
      code: 'ARGUMENT_INVALID',
    });
    setCurrentManagedIo(null);
  });

  it('uses the combined terminal output selector and fails resize after cell cancellation', async () => {
    const controller = new AbortController();
    const { managed, sent } = bridgeFor('exec-t2', controller.signal);
    const pending = managed.bridge.spawn({
      requestId: 'r1.1.0123456789abcdef0123456789abcdef',
      program: 'cmd.exe',
      mode: 'terminal',
      terminal: { cols: 80, rows: 24 },
    });
    resolve(managed, 'exec-t2', sent[0].callId, terminalView() as never);
    const handle = await pending;
    setCurrentManagedIo(managed);
    const read = handle.readRetained({
      stream: handle.streams.output,
      cursor: 0,
      maxBytes: 16,
      decoder: 'bytes',
    });
    const readFrame = frameOf(sent, 'readRetained');
    const readPayload = readFrame.payload as { stream?: unknown };
    expect(readPayload.stream).toMatchObject({
      streamNumber: 11,
      direction: 'out',
      kind: 'terminal-output',
    });
    managed.handleResult({
      type: 'ioResult',
      execId: 'exec-t2',
      callId: readFrame.callId,
      result: { ok: true, response: {}, result: { data: '', cursor: 0 } },
    });
    await read;
    controller.abort();
    await expect(handle.resize({ cols: 90, rows: 30 })).rejects.toMatchObject({
      code: 'CAPABILITY_UNAVAILABLE',
    });
    setCurrentManagedIo(null);
  });
});
