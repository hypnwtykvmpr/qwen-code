/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

import { describe, expect, it } from 'vitest';

import { createManagedIoFacade } from '../../src/runtime/managed-io-facade.mjs';
import type {
  EndpointRef,
  FileSink,
  FileSource,
  PipeConnection,
} from '../../src/io/types.js';

const LIMITS = { readMaxBytes: 1_024, writeMaxBytes: 1_024 };

// Exhaustive key tables: a missing or extra member fails to compile, and the
// runtime own-key check below compares the delivered handle to the same list.
const FILE_SOURCE_KEY_TABLE = {
  endpoint: true,
  path: true,
  stream: true,
  consumerMode: true,
  readRetained: true,
  cancel: true,
  close: true,
  ref: true,
} satisfies Record<keyof FileSource, true>;
const FILE_SINK_KEY_TABLE = {
  endpoint: true,
  path: true,
  stream: true,
  cancel: true,
  close: true,
  ref: true,
} satisfies Record<keyof FileSink, true>;

interface Call {
  readonly method: string;
  readonly payload: Record<string, unknown>;
}

function makeFacade(
  handler: (call: Call) => unknown,
  sync: (method: string) => unknown = (method) =>
    method === 'limits'
      ? LIMITS
      : method === 'newRequestId'
        ? 'r1.7.0123456789abcdef0123456789abcdef'
        : undefined,
) {
  const calls: Call[] = [];
  const bridge = {
    managedIoSync: (method: string) =>
      JSON.stringify({ ok: true, result: sync(method) }),
    managedIoCall: async (method: string, payload: string) => {
      const parsed = JSON.parse(payload) as Record<string, unknown>;
      calls.push({ method, payload: parsed });
      return JSON.stringify(handler({ method, payload: parsed }));
    },
  };
  return { facade: createManagedIoFacade(bridge), calls };
}

const stream = (
  kind: string,
  direction: 'in' | 'out',
  streamNumber: number,
  stageIndex?: number,
) => ({
  ...(stageIndex === undefined ? {} : { stageIndex }),
  stream: { streamNumber, direction, kind, workerIncarnation: 'w1' },
});

const pipelineView = () => ({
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
});

describe('VM managed-I/O facade pipeline', () => {
  it('keeps the pipeline shape across status refresh and maps stderr by stage', async () => {
    const status: unknown = {
      state: 'running',
      streams: [
        stream('process-stderr', 'out', 15, 1),
        stream('process-stdin', 'in', 10),
        stream('process-stderr', 'out', 12, 0),
        stream('process-stderr', 'out', 99),
        stream('process-stdout', 'out', 14, 1),
      ],
      stages: [{ index: 0 }, { index: 1 }],
    };
    const { facade, calls } = makeFacade(({ method }) =>
      method === 'pipeline'
        ? { ok: true, result: pipelineView() }
        : { ok: true, result: status },
    );
    const handle = await facade.pipeline({
      requestId: 'r1.1.0123456789abcdef0123456789abcdef',
      stages: [{ program: 'a.exe' }, { program: 'b.exe' }],
    });
    expect(calls[0]?.method).toBe('pipeline');
    expect(handle.streams.kind).toBe('pipeline');
    await handle.status();
    const view = handle.streams;
    expect(view.kind).toBe('pipeline');
    expect(view.stdin?.streamNumber).toBe(10);
    expect(view.stdout?.streamNumber).toBe(14);
    expect(
      view.stderr.map((item: { stageIndex: number }) => item.stageIndex),
    ).toEqual([0, 1]);
    expect(
      view.stderr.map(
        (item: { stream: { streamNumber: number } }) =>
          item.stream.streamNumber,
      ),
    ).toEqual([12, 15]);
    expect(view.stages.map((item: { index: number }) => item.index)).toEqual([
      0, 1,
    ]);
  });

  it('reports null and empty refs while the graph is opening, then refreshes on ready', async () => {
    let ready = false;
    const { facade } = makeFacade(({ method }) =>
      method === 'pipeline'
        ? {
            ok: true,
            result: {
              ...pipelineView(),
              streams: {
                kind: 'pipeline',
                stdin: null,
                stdout: null,
                stderr: [],
                stages: [],
              },
            },
          }
        : {
            ok: true,
            result: ready
              ? {
                  launched: true,
                  status: {
                    state: 'running',
                    streams: [stream('process-stdout', 'out', 14, 1)],
                    stages: [{ index: 0 }, { index: 1 }],
                  },
                }
              : { launched: false, status: { streams: [], stages: [] } },
          },
    );
    const handle = await facade.pipeline({
      requestId: 'r1.1.0123456789abcdef0123456789abcdef',
      stages: [{ program: 'a.exe' }, { program: 'b.exe' }],
    });
    expect(handle.streams).toEqual({
      kind: 'pipeline',
      stdin: null,
      stdout: null,
      stderr: [],
      stages: [],
    });
    await handle.ready();
    expect(handle.streams.stdout).toBeNull();
    ready = true;
    await handle.ready();
    expect(handle.streams.stdout?.streamNumber).toBe(14);
  });

  it('addresses each stderr selector explicitly and preserves the stream cursor map', async () => {
    const { facade, calls } = makeFacade(({ method, payload }) => {
      if (method === 'pipeline') return { ok: true, result: pipelineView() };
      return {
        ok: true,
        result: {
          data: 'x',
          cursor: {
            streams: {
              [String(
                (payload['stream'] as { streamNumber?: number } | undefined)
                  ?.streamNumber,
              )]: 1,
            },
          },
        },
      };
    });
    const handle = await facade.pipeline({
      requestId: 'r1.1.0123456789abcdef0123456789abcdef',
      stages: [{ program: 'a.exe' }, { program: 'b.exe' }],
    });
    for (const entry of handle.streams.stderr) {
      const page = await handle.readRetained({
        stream: entry.stream,
        cursor: 0,
        maxBytes: 64,
        decoder: 'utf-8',
      });
      const sent = calls[calls.length - 1];
      expect(sent?.method).toBe('readRetained');
      expect(
        (sent?.payload['stream'] as { streamNumber: number }).streamNumber,
      ).toBe(entry.stream.streamNumber);
      expect(page.cursor).toEqual({
        streams: { [String(entry.stream.streamNumber)]: 1 },
      });
    }
  });

  it('rejects malformed pipeline reads locally and preserves host errors', async () => {
    const { facade } = makeFacade(({ method }) =>
      method === 'pipeline'
        ? { ok: true, result: pipelineView() }
        : {
            ok: false,
            response: {},
            error: { code: 'ARGUMENT_INVALID', message: 'bad pipeline call' },
          },
    );
    const handle = await facade.pipeline({
      requestId: 'r1.1.0123456789abcdef0123456789abcdef',
      stages: [{ program: 'a.exe' }],
    });
    expect(() =>
      handle.readRetained({
        stream: {},
        cursor: 0,
        maxBytes: 0,
        decoder: 'utf-8',
      }),
    ).toThrow(/positive/);
    await expect(handle.cancel()).rejects.toMatchObject({
      code: 'ARGUMENT_INVALID',
      message: 'bad pipeline call',
    });
  });

  it('propagates a cell cancellation instead of inventing a pipeline result', async () => {
    const { facade } = makeFacade(({ method }) => {
      if (method === 'pipeline') return { ok: true, result: pipelineView() };
      return {
        ok: false,
        response: {},
        error: { code: 'SESSION_RESET', message: 'the cell was cancelled' },
      };
    });
    const handle = await facade.pipeline({
      requestId: 'r1.1.0123456789abcdef0123456789abcdef',
      stages: [{ program: 'a.exe' }],
    });
    await expect(handle.ready()).rejects.toMatchObject({
      code: 'SESSION_RESET',
    });
  });

  it('keeps the old process view for a spawn handle', async () => {
    const status: unknown = {
      state: 'running',
      streams: [
        stream('process-stdin', 'in', 3),
        stream('process-stdout', 'out', 1),
        stream('process-stderr', 'out', 2),
      ],
    };
    const { facade } = makeFacade(({ method }) =>
      method === 'spawn'
        ? {
            ok: true,
            result: {
              operationId: 'op-s',
              requestId: 'r1.1.0123456789abcdef0123456789abcdef',
              streams: {
                kind: 'process',
                stdin: null,
                stdout: { streamNumber: 1 },
                stderr: null,
              },
            },
          }
        : { ok: true, result: status },
    );
    const handle = await facade.spawn({
      requestId: 'r1.1.0123456789abcdef0123456789abcdef',
      program: 'echo',
      mode: 'bytes',
    });
    await handle.status();
    expect(handle.streams.kind).toBe('process');
    expect(handle.streams.stdout.streamNumber).toBe(1);
    expect(handle.streams.stderr.streamNumber).toBe(2);
  });
});

describe('VM managed-I/O facade terminal view', () => {
  const inputRef = {
    streamNumber: 10,
    direction: 'in',
    kind: 'terminal-input',
    workerIncarnation: 'w1',
  };
  const outputRef = {
    streamNumber: 11,
    direction: 'out',
    kind: 'terminal-output',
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
      stream('terminal-input', 'in', base),
      stream('terminal-output', 'out', base + 1),
    ],
  });

  it('keeps the terminal shape across ready/status and reports resize application', async () => {
    const { facade, calls } = makeFacade(({ method, payload }) => {
      if (method === 'spawn') return { ok: true, result: terminalView() };
      if (method === 'ready')
        return {
          ok: true,
          result: { launched: false, status: terminalStatus() },
        };
      if (method === 'resize') {
        const resize = payload as { cols: number; rows: number };
        return {
          ok: true,
          result: {
            cols: resize.cols,
            rows: resize.rows,
            applied: resize.cols === 100,
          },
        };
      }
      return { ok: true, result: {} };
    });
    const handle = await facade.spawn({
      requestId: 'r1.1.0123456789abcdef0123456789abcdef',
      program: 'cmd.exe',
      mode: 'terminal',
      terminal: { cols: 80, rows: 24 },
    });
    expect(handle.streams).toMatchObject({
      kind: 'terminal',
      input: { streamNumber: 10, direction: 'in' },
      output: { streamNumber: 11, direction: 'out' },
    });
    await handle.ready();
    expect(handle.streams).toMatchObject({
      kind: 'terminal',
      input: { streamNumber: 20 },
      output: { streamNumber: 21 },
    });
    const applied = await handle.resize({ cols: 100, rows: 40 });
    expect(applied).toMatchObject({
      cols: 100,
      rows: 40,
      applied: true,
    });
    const pending = await handle.resize({ cols: 80, rows: 24 });
    expect(pending).toMatchObject({ applied: false });
    const resizes = calls.filter((call) => call.method === 'resize');
    expect(resizes.map((call) => call.payload)).toEqual([
      { operation: 'op-t', cols: 100, rows: 40 },
      { operation: 'op-t', cols: 80, rows: 24 },
    ]);
    await expect(handle.resize({ cols: 1001, rows: 40 })).rejects.toMatchObject(
      { code: 'ARGUMENT_INVALID' },
    );
  });

  it('reads through the combined terminal output selector', async () => {
    const { facade, calls } = makeFacade(({ method }) => {
      if (method === 'spawn')
        return {
          ok: true,
          result: {
            operationId: 'op-t',
            requestId: 'r1.1.0123456789abcdef0123456789abcdef',
            streams: {
              kind: 'terminal',
              input: inputRef,
              output: outputRef,
            },
          },
        };
      if (method === 'readRetained')
        return { ok: true, result: { data: '', cursor: 0 } };
      return { ok: true, result: {} };
    });
    const handle = await facade.spawn({
      requestId: 'r1.1.0123456789abcdef0123456789abcdef',
      program: 'cmd.exe',
      mode: 'terminal',
      terminal: { cols: 80, rows: 24 },
    });
    await handle.readRetained({
      stream: handle.streams.output,
      cursor: 0,
      maxBytes: 16,
      decoder: 'bytes',
    });
    const read = calls.find((call) => call.method === 'readRetained');
    const readPayload = read?.payload as { stream?: unknown } | undefined;
    expect(readPayload?.stream).toMatchObject({
      streamNumber: 11,
      direction: 'out',
      kind: 'terminal-output',
    });
  });
});

describe('VM managed-I/O facade file handles', () => {
  it('returns handles that are the declared FileSource and FileSink types', async () => {
    const views = {
      fileSource: {
        endpointId: 'ep-src',
        path: '/fixture/payload.bin',
        state: 'ready',
        consumerMode: 'live',
        streams: [
          {
            streamNumber: 12,
            direction: 'out',
            kind: 'file-source',
            workerIncarnation: 'w1',
          },
        ],
      },
      fileSink: {
        endpointId: 'ep-sink',
        path: '/fixture/copy.bin',
        state: 'ready',
        consumerMode: 'live',
        streams: [
          {
            streamNumber: 13,
            direction: 'in',
            kind: 'file-sink',
            workerIncarnation: 'w1',
          },
        ],
      },
    };
    const { facade } = makeFacade(({ method }) => {
      if (method === 'fileSource')
        return { ok: true, result: views.fileSource };
      if (method === 'fileSink') return { ok: true, result: views.fileSink };
      return { ok: true, result: {} };
    });

    const source: FileSource = await facade.file.source({
      requestId: 'r1.1.0123456789abcdef0123456789abcdef',
      path: '/fixture/payload.bin',
    });
    const sink: FileSink = await facade.file.sink({
      requestId: 'r1.2.0123456789abcdef0123456789abcdef',
      path: '/fixture/copy.bin',
      overwrite: false,
    });

    expect(Object.getOwnPropertyNames(source).sort()).toEqual(
      Object.keys(FILE_SOURCE_KEY_TABLE).sort(),
    );
    expect(Object.getOwnPropertyNames(sink).sort()).toEqual(
      Object.keys(FILE_SINK_KEY_TABLE).sort(),
    );
    const sourceEndpoint = Object.getOwnPropertyDescriptor(source, 'endpoint');
    const sinkEndpoint = Object.getOwnPropertyDescriptor(sink, 'endpoint');
    expect(typeof sourceEndpoint?.get).toBe('function');
    expect(typeof sinkEndpoint?.get).toBe('function');

    // The product produces the shared EndpointRef value: each handle names
    // itself, and the payload is that exact handle.
    const sourceRef: EndpointRef = source.ref();
    const sinkRef: EndpointRef = sink.ref();
    expect(sourceRef).toEqual({ kind: 'file-source', source });
    expect(sourceRef.kind === 'file-source' && sourceRef.source).toBe(source);
    expect(sinkRef).toEqual({ kind: 'file-sink', sink });
    expect(sinkRef.kind === 'file-sink' && sinkRef.sink).toBe(sink);
    // The lone-stream variant comes from the documented constructor.
    expect(facade.endpointRef(source.stream)).toEqual({
      kind: 'stream',
      stream: source.stream,
    });
  });
});

describe('VM managed-I/O facade bounds', () => {
  it('refuses an over-bound retained read with one code on every handle', async () => {
    const fileView = {
      endpointId: 'ep-b',
      path: '/fixture/bounded.bin',
      state: 'ready',
      consumerMode: 'retained',
      streams: [
        {
          streamNumber: 12,
          direction: 'out',
          kind: 'file-source',
          workerIncarnation: 'w1',
        },
      ],
    };
    const pipeView = {
      endpointId: 'ep-c',
      state: 'ready',
      consumerMode: 'live',
      streams: [
        {
          streamNumber: 21,
          direction: 'out',
          kind: 'pipe',
          workerIncarnation: 'w1',
        },
        {
          streamNumber: 21,
          direction: 'in',
          kind: 'pipe',
          workerIncarnation: 'w1',
        },
      ],
    };
    const { facade } = makeFacade(({ method }) => {
      if (method === 'fileSource') return { ok: true, result: fileView };
      if (method === 'pipeConnect') return { ok: true, result: pipeView };
      if (method === 'spawn')
        return {
          ok: true,
          result: {
            operationId: 'op-b',
            requestId: 'r1.1.0123456789abcdef0123456789abcdef',
            streams: {
              kind: 'process',
              stdin: null,
              stdout: { streamNumber: 1 },
              stderr: null,
            },
          },
        };
      return { ok: true, result: {} };
    });
    const operation = await facade.spawn({
      requestId: 'r1.1.0123456789abcdef0123456789abcdef',
      program: 'echo',
      mode: 'bytes',
    });
    const source = await facade.file.source({
      requestId: 'r1.2.0123456789abcdef0123456789abcdef',
      path: '/fixture/bounded.bin',
      consumerMode: 'retained',
    });
    const connection = (await facade.pipe.connect({
      requestId: 'r1.3.0123456789abcdef0123456789abcdef',
      endpoint: { kind: 'local', name: 'bounded' },
    })) as PipeConnection;
    const over = LIMITS.readMaxBytes + 1;
    const codes: string[] = [];
    const attempts = [
      () =>
        operation.readRetained({
          stream: operation.streams.stdout,
          cursor: 0,
          maxBytes: over,
          decoder: 'bytes',
        }),
      () =>
        source.readRetained({ cursor: 0, maxBytes: over, decoder: 'bytes' }),
      () =>
        connection.readRetained({
          cursor: 0,
          maxBytes: over,
          decoder: 'bytes',
        }),
    ];
    for (const attempt of attempts) {
      try {
        attempt();
        codes.push('accepted');
      } catch (error) {
        codes.push((error as { code?: string }).code ?? 'missing-code');
      }
    }
    // One bound, one code: the broker validates io_read.maxBytes as an argument
    // bound, so no handle may report a native frame size here.
    expect(codes).toEqual([
      'ARGUMENT_INVALID',
      'ARGUMENT_INVALID',
      'ARGUMENT_INVALID',
    ]);
  });
});
