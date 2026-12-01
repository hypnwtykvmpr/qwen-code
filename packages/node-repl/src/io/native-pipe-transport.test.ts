/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

import { readFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';

import type { Frame } from './frame-codec.js';
import { FRAME_TYPE } from './frame-codec.js';
import type { NativePipePort } from './native-pipe-port.js';
import {
  NATIVE_PIPE_MAX_OUT_CREDIT,
  NATIVE_PIPE_OUTPUT_BOUNDS,
  NativePipeTransport,
} from './native-pipe-transport.js';
import type { DuplexEndpoint } from './pipe-contract.js';
import type { CleanupFacts } from './process-contract.js';
import type { Owner } from './types.js';

const here = path.dirname(fileURLToPath(import.meta.url));
/** The cross-language golden frames the Unix worker renders. */
const golden = JSON.parse(
  readFileSync(
    path.resolve(here, '../../tests/io/fixtures/unix-worker-frames.json'),
    'utf8',
  ),
) as Record<string, Record<string, unknown>>;

const owner: Owner = {
  hostId: 'h',
  brokerInstance: 'b',
  sessionId: 's',
  generation: 1,
};

type ObjectValue = Record<string, unknown>;

function tick(): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, 0));
}

async function waitUntil(
  predicate: () => boolean,
  timeoutMs = 30_000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error('condition not met');
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

function stream(suffix: string): DuplexEndpoint {
  return { kind: 'local', name: '-local' + suffix };
}

class FakePort implements NativePipePort {
  readonly owner = owner;
  time = 1_000;
  incarnationValue: string | null = 'inc.1';
  started = 0;
  readonly requests: Array<{ payload: ObjectValue; deadline: number }> = [];
  readonly controls: ObjectValue[] = [];
  readonly data: Array<{ number: number; offset: number; bytes: Uint8Array }> =
    [];
  readonly retireCalls: string[] = [];
  readonly inUse = new Set<number>();
  readonly handlers = new Map<
    string,
    (payload: ObjectValue) => ObjectValue | Promise<ObjectValue>
  >();
  failData = false;
  failControl = 0;
  emitBeforeResolve = true;
  onStatus: ((payload: ObjectValue) => void) | null = null;
  afterResolve: (() => void) | null = null;
  private readonly base = Date.now();

  now(): number {
    return this.time + (Date.now() - this.base);
  }

  async start(): Promise<void> {
    this.started += 1;
  }

  incarnation(): string | null {
    return this.incarnationValue;
  }

  async request(payload: ObjectValue, deadline: number): Promise<ObjectValue> {
    this.requests.push({ payload, deadline });
    const handler = this.handlers.get(String(payload['kind']));
    if (handler === undefined) {
      throw {
        code: 'INTERNAL',
        phase: 'admission',
        message: 'no handler for ' + String(payload['kind']),
        retryable: false,
      };
    }
    const result = await handler(payload);
    // The root router reports STATUS before the pending request settles.
    if (this.emitBeforeResolve && this.onStatus !== null) this.onStatus(result);
    if (this.afterResolve !== null) {
      const hook = this.afterResolve;
      this.afterResolve = null;
      hook();
    }
    return result;
  }

  sendControl(payload: ObjectValue): void {
    if (this.failControl > 0) {
      this.failControl -= 1;
      throw new Error('the control queue is full');
    }
    this.controls.push(payload);
  }

  sendData(number: number, offset: number, bytes: Uint8Array): void {
    if (this.failData) throw new Error('the data queue is full');
    this.data.push({ number, offset, bytes: Uint8Array.from(bytes) });
  }

  numberInUse(number: number): boolean {
    return this.inUse.has(number);
  }

  async retireWhenSoleOwner(endpointId: string): Promise<CleanupFacts> {
    this.retireCalls.push(endpointId);
    return { scope: null, complete: true, certainty: 'proved', pending: [] };
  }

  on(
    kind: string,
    handler: (payload: ObjectValue) => ObjectValue | Promise<ObjectValue>,
  ): void {
    this.handlers.set(kind, handler);
  }

  commands(kind: string): ObjectValue[] {
    return this.requests
      .map((request) => request.payload)
      .filter((payload) => payload['kind'] === kind);
  }

  ack(payload: ObjectValue, extra: ObjectValue = {}): ObjectValue {
    return {
      v: 1,
      epoch: 1,
      transport: 'native-pipe',
      requestId: payload['requestId'],
      endpointId: payload['endpointId'],
      accepted: true,
      ...extra,
    };
  }
}

function openPayload(
  port: FakePort,
  endpointId: string,
  number: number,
  direction: 'in' | 'out',
): ObjectValue {
  return {
    v: 1,
    epoch: 1,
    kind: 'open',
    streamNumber: number,
    operationId: null,
    endpointId,
    direction,
    media: 'bytes',
    owner: { ...port.owner },
    workerIncarnation: port.incarnation(),
    kindName: direction === 'out' ? 'endpoint-source' : 'endpoint-sink',
    halfClose: 'unsupported',
    finalOffset: null,
  };
}

function emitOpen(
  transport: NativePipeTransport,
  port: FakePort,
  endpointId: string,
  number: number,
  direction: 'in' | 'out',
): void {
  transport.onOpen(openPayload(port, endpointId, number, direction));
}

function frame(
  type: number,
  direction: 'in' | 'out',
  number: number,
  offset: number,
  payload: Buffer = Buffer.alloc(0),
): Frame {
  return {
    header: {
      frameType: type as Frame['header']['frameType'],
      direction,
      streamNumber: number,
      byteOffset: offset,
      payloadLength: payload.length,
      incarnationEpoch: 1,
    },
    payload,
  };
}

function closeAck(
  port: FakePort,
  payload: ObjectValue,
  extra: ObjectValue = {},
): ObjectValue {
  return port.ack(payload, {
    closed: true,
    closedDirections: ['out', 'in'],
    disposition: 'drained',
    discarded: [],
    finalOffsetOut: 0,
    pendingOut: false,
    cleanup: { complete: true, certainty: 'proved', pending: [] },
    ...extra,
  });
}

interface Harness {
  readonly port: FakePort;
  readonly transport: NativePipeTransport;
}

function harness(enabled = true): Harness {
  const port = new FakePort();
  const transport = new NativePipeTransport(port, { enabled });
  port.onStatus = (payload) => transport.onStatus(payload);
  return { port, transport };
}

const signal = () => new AbortController().signal;

async function connectReady(
  harnessValue: Harness,
  options: {
    requestId?: string;
    endpointId?: string;
    number?: number;
    consumerMode?: 'live' | 'retained';
    peer?: unknown;
  } = {},
): Promise<{
  handle: Awaited<ReturnType<NativePipeTransport['connect']>>;
  endpointId: string;
}> {
  const { port, transport } = harnessValue;
  const requestId = options.requestId ?? 'r1';
  const endpointId = options.endpointId ?? 'ep.1';
  const number = options.number ?? 7;
  port.on('pipe-connect', (payload) => {
    emitOpen(transport, port, endpointId, number, 'out');
    emitOpen(transport, port, endpointId, number, 'in');
    return port.ack(payload, {
      streamNumber: number,
      peer: options.peer === undefined ? 'pid:42' : options.peer,
    });
  });
  const handle = await transport.connect({
    owner,
    requestId,
    endpointId,
    endpoint: stream('one'),
    consumerMode: options.consumerMode ?? 'live',
    deadlineNativeMs: port.time + 60_000,
    signal: signal(),
  });
  return { handle, endpointId };
}

describe('native pipe transport', () => {
  it('I45 granular pipe diagnostics preserve directions and whole proof without retiring the worker', async () => {
    const { port, transport } = harness();
    const { handle, endpointId } = await connectReady({ port, transport });
    port.on('pipe-connection-close', (payload) =>
      closeAck(port, payload, {
        closedDirections:
          payload['direction'] === undefined
            ? ['out', 'in']
            : [payload['direction']],
      }),
    );
    await handle.close({
      direction: 'in',
      deadlineNativeMs: port.time + 60_000,
    });
    expect(
      transport.diagnosticNativeEndpoint({ endpointId, scope: 'in' }),
    ).toEqual({ available: true, value: { proved: true } });
    expect(
      transport.diagnosticNativeEndpoint({ endpointId, scope: 'out' }),
    ).toEqual({ available: true, value: { proved: false } });
    expect(
      transport.diagnosticNativeEndpoint({ endpointId, scope: 'whole' }),
    ).toEqual({ available: true, value: { proved: false } });
    await handle.close({
      direction: 'out',
      deadlineNativeMs: port.time + 60_000,
    });
    expect(
      transport.diagnosticNativeEndpoint({ endpointId, scope: 'whole' }),
    ).toEqual({ available: true, value: { proved: false } });
    await handle.close({ deadlineNativeMs: port.time + 60_000 });
    expect(transport.size).toBe(0);
    const calls = port.requests.length;
    const starts = port.started;
    port.now = () => {
      throw new Error('diagnostics must not read the clock');
    };
    expect(
      transport.diagnosticNativeEndpoint({ endpointId, scope: 'whole' }),
    ).toEqual({ available: true, value: { proved: true } });
    expect(
      transport.diagnosticNativeEndpoint({ endpointId, scope: 'out' }),
    ).toEqual({ available: true, value: { proved: true } });
    expect(
      transport.diagnosticNativeEndpoint({ endpointId, scope: 'identity' }),
    ).toEqual({ available: false, reason: 'proof-unavailable' });
    expect(port.requests).toHaveLength(calls);
    expect(port.started).toBe(starts);
    expect(port.retireCalls).toEqual([]);
  });

  it('I45 granular pipe diagnostics retain known retirement proof but reject unknown and listener direction scopes', async () => {
    const { port, transport } = harness();
    const { endpointId } = await connectReady({ port, transport });
    port.on('pipe-listen', (payload) =>
      port.ack(payload, {
        listenerId: 'ls.diagnostics',
        resolved: {
          kind: 'windows-pipe',
          path: '\\\\.\\pipe\\diagnostics-fixture',
        },
      }),
    );
    await transport.listen({
      owner,
      requestId: 'diagnostic-listener',
      endpointId: 'ep.diagnostic-listener',
      listenerId: 'ls.diagnostics',
      endpoint: stream('diagnostics'),
      consumerMode: 'live',
      maxConnections: 1,
      deadlineNativeMs: port.time + 60_000,
      signal: signal(),
    });
    transport.workerFailed({
      code: 'BACKEND_UNAVAILABLE',
      phase: 'cleanup',
      message: 'fixture loss',
      retryable: false,
    });
    expect(
      transport.diagnosticNativeEndpoint({ endpointId, scope: 'whole' }),
    ).toEqual({ available: true, value: { proved: false } });
    expect(
      transport.diagnosticNativeEndpoint({
        endpointId: 'ep.diagnostic-listener',
        scope: 'in',
      }),
    ).toEqual({ available: false, reason: 'proof-unavailable' });
    transport.workerRetired();
    expect(
      transport.diagnosticNativeEndpoint({ endpointId, scope: 'whole' }),
    ).toEqual({ available: true, value: { proved: true } });
    expect(
      transport.diagnosticNativeEndpoint({
        endpointId: 'ep.diagnostic-listener',
        scope: 'whole',
      }),
    ).toEqual({ available: true, value: { proved: true } });
    expect(
      transport.diagnosticNativeEndpoint({
        endpointId: 'ep.diagnostic-listener',
        scope: 'out',
      }),
    ).toEqual({ available: false, reason: 'proof-unavailable' });
    expect(
      transport.diagnosticNativeEndpoint({
        endpointId: 'ep.never-owned',
        scope: 'whole',
      }),
    ).toEqual({ available: false, reason: 'proof-unavailable' });
  });

  it('I45 granular pipe diagnostics keep close unproved until its required output prefix arrives', async () => {
    const { port, transport } = harness();
    const { handle, endpointId } = await connectReady({ port, transport });
    port.on('pipe-connection-close', (payload) =>
      closeAck(port, payload, { finalOffsetOut: 3 }),
    );
    const closing = handle.close({ deadlineNativeMs: port.time + 2_000 });
    await waitUntil(() => port.commands('pipe-connection-close').length === 1);
    expect(
      transport.diagnosticNativeEndpoint({ endpointId, scope: 'whole' }),
    ).toEqual({ available: true, value: { proved: false } });
    transport.onData(frame(FRAME_TYPE.DATA, 'out', 7, 0, Buffer.from('end')));
    expect((await closing).complete).toBe(true);
    expect(
      transport.diagnosticNativeEndpoint({ endpointId, scope: 'whole' }),
    ).toEqual({ available: true, value: { proved: true } });
  });

  it('advertises native duplex only when explicitly enabled', () => {
    const off = harness(false);
    expect(off.transport.capabilities()).toMatchObject({
      listen: false,
      connect: false,
      halfClose: false,
      bytePath: 'native',
    });
    const on = harness();
    expect(on.transport.capabilities()).toMatchObject({
      listen: true,
      connect: true,
      halfClose: false,
      bytePath: 'native',
    });
    expect(on.transport.clock().capability).toEqual({
      kind: 'monotonic',
      suspendAware: true,
    });
  });

  it('never advertises duplex when the worker hello denies user pipes', () => {
    const denied = new NativePipeTransport(new FakePort(), {
      enabled: true,
      workerDenied: () => true,
    });
    expect(denied.capabilities()).toMatchObject({
      listen: false,
      connect: false,
      halfClose: false,
      detail: 'the worker hello declares userPipes unsupported',
    });
    const allowed = new NativePipeTransport(new FakePort(), {
      enabled: true,
      workerDenied: () => false,
    });
    expect(allowed.capabilities()).toMatchObject({
      listen: true,
      connect: true,
      detail: null,
    });
  });

  it('opens a connection only after a valid OPEN pair and acknowledges each stream', async () => {
    const { port, transport } = harness();
    const { handle } = await connectReady({ port, transport });
    expect(port.started).toBe(1);
    expect(handle.streamNumber).toBe(7);
    expect(handle.workerIncarnation).toBe('inc.1');
    expect(handle.peer).toBe('pid:42');
    expect(handle.halfClose).toBe('unsupported');
    expect(handle.outputBounds).toEqual(NATIVE_PIPE_OUTPUT_BOUNDS);
    expect(handle.listenerId).toBeNull();
    expect(transport.size).toBe(1);
    expect(transport.ownsEndpoint('ep.1')).toBe(true);
    expect(transport.ownsNumber(7)).toBe(true);
    expect(transport.opening).toBe(false);
    expect(port.controls).toEqual([
      { kind: 'open-ack', streamNumber: 7, accepted: true },
      { kind: 'open-ack', streamNumber: 7, accepted: true },
    ]);
  });

  it('rejects a malformed OPEN pair without publishing a handle', async () => {
    const { port, transport } = harness();
    port.on('pipe-connect', (payload) => {
      transport.onOpen({
        ...openPayload(port, 'ep.1', 7, 'out'),
        kindName: 'endpoint-sink',
      });
      emitOpen(transport, port, 'ep.1', 7, 'in');
      return port.ack(payload, { streamNumber: 7, peer: null });
    });
    await expect(
      transport.connect({
        owner,
        requestId: 'bad1',
        endpointId: 'ep.1',
        endpoint: stream('bad'),
        consumerMode: 'live',
        deadlineNativeMs: port.time + 60_000,
        signal: signal(),
      }),
    ).rejects.toMatchObject({ code: 'PROTOCOL_VIOLATION' });
    expect(port.controls.some((control) => control['accepted'] === false)).toBe(
      true,
    );
  });

  it('refuses an OPEN number already owned outside the pipe adapter', async () => {
    const { port, transport } = harness();
    port.inUse.add(7);
    port.on('pipe-connect', (payload) => {
      emitOpen(transport, port, 'ep.1', 7, 'out');
      emitOpen(transport, port, 'ep.1', 7, 'in');
      return port.ack(payload, { streamNumber: 7, peer: null });
    });
    await expect(
      transport.connect({
        owner,
        requestId: 'num1',
        endpointId: 'ep.1',
        endpoint: stream('num'),
        consumerMode: 'live',
        deadlineNativeMs: port.time + 60_000,
        signal: signal(),
      }),
    ).rejects.toMatchObject({ code: 'PROTOCOL_VIOLATION' });
  });

  it('delivers exact bytes, acknowledges only a whole delivered frame, and reports EOF', async () => {
    const { port, transport } = harness();
    const { handle } = await connectReady({ port, transport });
    transport.onData(frame(FRAME_TYPE.DATA, 'out', 7, 0, Buffer.from('abc')));
    expect(
      port.controls.filter((control) => control['kind'] === 'output-ack'),
    ).toHaveLength(0);
    const first = await handle.read({
      cursor: 0,
      maxBytes: 2,
      deadlineNativeMs: port.time + 1_000,
      signal: signal(),
    });
    expect(Buffer.from(first.bytes).toString()).toBe('ab');
    expect(first.eof).toBe(false);
    // A partial read does not acknowledge: the worker's only resend authority is
    // the accepted frontier, so the frame is acknowledged once fully delivered.
    expect(
      port.controls.filter((control) => control['kind'] === 'output-ack'),
    ).toHaveLength(0);
    const second = await handle.read({
      cursor: 2,
      maxBytes: 8,
      deadlineNativeMs: port.time + 1_000,
      signal: signal(),
    });
    expect(Buffer.from(second.bytes).toString()).toBe('c');
    expect(
      port.controls.filter((control) => control['kind'] === 'output-ack'),
    ).toEqual([{ kind: 'output-ack', streamNumber: 7, acceptedBytes: 3 }]);
    transport.onControl(frame(FRAME_TYPE.EOF, 'out', 7, 3));
    const end = await handle.read({
      cursor: 3,
      maxBytes: 8,
      deadlineNativeMs: port.time + 1_000,
      signal: signal(),
    });
    expect(end).toEqual({ bytes: new Uint8Array(0), eof: true });
  });

  it('does not adopt a timely acknowledgement reported before the request settles', async () => {
    const { port, transport } = harness();
    await connectReady({ port, transport });
    expect(transport.size).toBe(1);
    expect(port.commands('pipe-connection-close')).toHaveLength(0);
  });

  it('retains a timed-out close until the final output data arrives', async () => {
    const { port, transport } = harness();
    const { handle } = await connectReady({ port, transport });
    let closeRequestId = '';
    port.on('pipe-connection-close', (payload) => {
      closeRequestId = String(payload['requestId']);
      port.time += 1_000;
      throw {
        code: 'DEADLINE_EXPIRED',
        phase: 'cleanup',
        message: 'late close',
        retryable: false,
      };
    });
    const first = await handle.close({ deadlineNativeMs: port.time + 100 });
    expect(first.complete).toBe(false);
    expect(transport.size).toBe(1);
    transport.onStatus({
      v: 1,
      epoch: 1,
      transport: 'native-pipe',
      kind: 'pipe-connection-close-ack',
      requestId: closeRequestId,
      endpointId: 'ep.1',
      accepted: true,
      closed: true,
      closedDirections: ['out', 'in'],
      disposition: 'drained',
      discarded: [],
      finalOffsetOut: 3,
      pendingOut: false,
      cleanup: { complete: true, certainty: 'proved', pending: [] },
    });
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(transport.size).toBe(1);
    transport.onData(frame(FRAME_TYPE.DATA, 'out', 7, 0, Buffer.from('abc')));
    await waitUntil(() => transport.size === 0);
  });

  it('retains an output acknowledgement across a control enqueue failure', async () => {
    const { port, transport } = harness();
    const { handle } = await connectReady({ port, transport });
    port.failControl = 1;
    transport.onData(frame(FRAME_TYPE.DATA, 'out', 7, 0, Buffer.from('ab')));
    const read = await handle.read({
      cursor: 0,
      maxBytes: 8,
      deadlineNativeMs: port.time + 1_000,
      signal: signal(),
    });
    expect(Buffer.from(read.bytes).toString()).toBe('ab');
    expect(
      port.controls.filter((control) => control['kind'] === 'output-ack'),
    ).toHaveLength(0);
    transport.onStatus({
      kind: 'credit',
      streamNumber: 7,
      direction: 'in',
      bytes: 1,
    });
    expect(
      port.controls.filter((control) => control['kind'] === 'output-ack'),
    ).toEqual([{ kind: 'output-ack', streamNumber: 7, acceptedBytes: 2 }]);
  });

  it('fails explicitly when the control channel cannot accept an acknowledgement', async () => {
    const { port, transport } = harness();
    const { handle } = await connectReady({ port, transport });
    port.failControl = 100;
    transport.onData(frame(FRAME_TYPE.DATA, 'out', 7, 0, Buffer.from('ab')));
    await handle.read({
      cursor: 0,
      maxBytes: 8,
      deadlineNativeMs: port.time + 1_000,
      signal: signal(),
    });
    port.time += 3_000;
    transport.onStatus({
      kind: 'credit',
      streamNumber: 7,
      direction: 'in',
      bytes: 1,
    });
    await expect(
      handle.read({
        cursor: 2,
        maxBytes: 1,
        deadlineNativeMs: port.time + 100,
        signal: signal(),
      }),
    ).rejects.toMatchObject({ code: 'CONTROL_CAPACITY' });
  });

  it('does not retire an open whose native outcome is unresolved, and tags every command', async () => {
    const { port, transport } = harness();
    let openRequestId = '';
    port.on('pipe-connect', (payload) => {
      openRequestId = String(payload['requestId']);
      port.time += 1_000;
      throw {
        code: 'DEADLINE_EXPIRED',
        phase: 'admission',
        message: 'late',
        retryable: false,
      };
    });
    port.on('pipe-cancel', (payload) =>
      port.ack(payload, { targetRequestId: 'x', cancelled: false }),
    );
    await expect(
      transport.connect({
        owner,
        requestId: 'pending1',
        endpointId: 'ep.pending',
        endpoint: stream('pending'),
        consumerMode: 'live',
        deadlineNativeMs: port.time + 500,
        signal: signal(),
      }),
    ).rejects.toMatchObject({ code: 'DEADLINE_EXPIRED' });
    const first = await transport.cleanupOpen({
      owner,
      requestId: 'pending1',
      endpointId: 'ep.pending',
      deadlineNativeMs: port.time + 2_000,
    });
    expect(first.complete).toBe(false);
    expect(port.retireCalls).toEqual([]);
    transport.onStatus({
      v: 1,
      epoch: 1,
      transport: 'native-pipe',
      kind: 'pipe-connect-ack',
      requestId: openRequestId,
      endpointId: 'ep.pending',
      accepted: false,
      error: {
        code: 'ENDPOINT_MISSING',
        phase: 'admission',
        message: 'gone',
        retryable: false,
      },
    });
    const second = await transport.cleanupOpen({
      owner,
      requestId: 'pending1',
      endpointId: 'ep.pending',
      deadlineNativeMs: port.time + 2_000,
    });
    expect(second.complete).toBe(true);
    expect(port.retireCalls).toEqual(['ep.pending']);
    for (const request of port.requests) {
      expect(request.payload['transport']).toBe('native-pipe');
    }
  });

  it('fails the stream on a DATA offset gap instead of appending', async () => {
    const { port, transport } = harness();
    const { handle } = await connectReady({ port, transport });
    transport.onData(frame(FRAME_TYPE.DATA, 'out', 7, 5, Buffer.from('x')));
    await expect(
      handle.read({
        cursor: 0,
        maxBytes: 4,
        deadlineNativeMs: port.time + 500,
        signal: signal(),
      }),
    ).rejects.toMatchObject({ code: 'STREAM_OFFSET_MISMATCH' });
  });

  it('writes only within input credit and separates queued from proved prefixes', async () => {
    const { port, transport } = harness();
    const { handle } = await connectReady({ port, transport });
    transport.onStatus({
      kind: 'credit',
      streamNumber: 7,
      direction: 'in',
      bytes: 2,
    });
    const partial = await handle.write({
      offset: 0,
      bytes: Uint8Array.from([1, 2, 3, 4]),
      deadlineNativeMs: port.time + 1_000,
      signal: signal(),
    });
    expect(partial).toMatchObject({
      kind: 'accepted',
      acceptedBytes: 2,
      writtenBytes: 0,
      nextOffset: 2,
    });
    expect(port.data).toEqual([
      { number: 7, offset: 0, bytes: Uint8Array.from([1, 2]) },
    ]);
    transport.onStatus({
      kind: 'pipe-progress',
      endpointId: 'ep.1',
      streamNumber: 7,
      direction: 'in',
      acceptedOffset: 2,
      writtenOffset: 1,
      pending: true,
      discarded: [],
    });
    expect(handle.counters('in')).toMatchObject({ accepted: 2, written: 1 });
    const waiting = handle.settleIo({
      direction: 'in',
      deadlineNativeMs: port.time + 100,
    });
    port.time += 500;
    expect((await waiting).complete).toBe(false);
    port.time += 500;
    transport.onStatus({
      kind: 'pipe-progress',
      endpointId: 'ep.1',
      streamNumber: 7,
      direction: 'in',
      acceptedOffset: 2,
      writtenOffset: 2,
      pending: false,
      discarded: [],
    });
    expect(
      (
        await handle.settleIo({
          direction: 'in',
          deadlineNativeMs: port.time + 1_000,
        })
      ).complete,
    ).toBe(true);
  });

  it('writes before the real deadline when the native clock crosses a millisecond', async () => {
    const { port, transport } = harness();
    const { handle } = await connectReady({ port, transport });
    const bytes = Uint8Array.from([0x00, 0xff, 0x0a, 0x41, 0x00, 0xff]);
    transport.onStatus({
      kind: 'credit',
      streamNumber: 7,
      direction: 'in',
      bytes: bytes.length + 1,
    });
    const before = port.now();
    let firstSample = true;
    port.now = () => {
      if (!firstSample) return before + 1;
      firstSample = false;
      return before;
    };

    const outcome = await handle.write({
      offset: 0,
      bytes,
      deadlineNativeMs: before + 500,
      signal: signal(),
    });
    expect(outcome).toMatchObject({
      kind: 'accepted',
      acceptedBytes: bytes.length,
      nextOffset: bytes.length,
    });
    expect(port.data).toEqual([{ number: 7, offset: 0, bytes }]);

    const expired = await handle.write({
      offset: bytes.length,
      bytes: Uint8Array.of(0x42),
      deadlineNativeMs: before + 1,
      signal: signal(),
    });
    expect(expired).toMatchObject({
      kind: 'rejected',
      acceptedBytes: 0,
      error: { code: 'DEADLINE_EXPIRED', retryable: true },
    });
    expect(port.data).toHaveLength(1);
  });

  it('refuses a write with no input credit at the deadline', async () => {
    const { port, transport } = harness();
    const { handle } = await connectReady({ port, transport });
    const writing = handle.write({
      offset: 0,
      bytes: Uint8Array.from([1]),
      deadlineNativeMs: port.time + 40,
      signal: signal(),
    });
    await tick();
    port.time += 200;
    const outcome = await writing;
    expect(outcome).toMatchObject({
      kind: 'rejected',
      acceptedBytes: 0,
      error: { code: 'DEADLINE_EXPIRED', retryable: true },
    });
  });

  it('reports unread buffered output as an exact discard when closing', async () => {
    const { port, transport } = harness();
    const { handle } = await connectReady({ port, transport });
    transport.onData(
      frame(FRAME_TYPE.DATA, 'out', 7, 0, Buffer.from('unread')),
    );
    await handle.read({
      cursor: 0,
      maxBytes: 2,
      deadlineNativeMs: port.time + 1_000,
      signal: signal(),
    });
    port.on('pipe-connection-close', (payload) =>
      closeAck(port, payload, {
        finalOffsetOut: 6,
        discarded: [{ direction: 'out', start: 4, end: 6 }],
        disposition: 'discarded',
      }),
    );
    const closed = await handle.close({ deadlineNativeMs: port.time + 1_000 });
    expect(closed.complete).toBe(true);
    expect(closed.disposition).toBe('discarded');
    expect(closed.discarded).toEqual([{ direction: 'out', start: 2, end: 6 }]);
    expect(handle.counters('out')).toMatchObject({
      written: 2,
      retained: 0,
      discarded: 4,
    });
  });

  it('wakes a pending read when only its readable direction closes', async () => {
    const { port, transport } = harness();
    const { handle } = await connectReady({ port, transport });
    port.on('pipe-connection-close', (payload) =>
      closeAck(port, payload, { closedDirections: ['out'] }),
    );
    const reading = handle
      .read({
        cursor: 0,
        maxBytes: 1,
        deadlineNativeMs: port.time + 5_000,
        signal: signal(),
      })
      .then(
        () => 'unexpected-success',
        (error) => error.code,
      );
    await tick();
    await handle.close({
      direction: 'out',
      deadlineNativeMs: port.time + 1_000,
    });
    const result = await Promise.race([
      reading,
      new Promise((resolve) => setTimeout(() => resolve('still-waiting'), 150)),
    ]);
    // Settle the old implementation's observer too, so a red probe leaves no timer.
    port.time += 10_000;
    await reading;
    expect(result).toBe('ENDPOINT_CLOSED');
  });

  it('keeps the opposite direction usable after a logical close', async () => {
    const { port, transport } = harness();
    const { handle } = await connectReady({ port, transport });
    port.on('pipe-connection-close', (payload) => {
      expect(payload['direction']).toBe('in');
      expect(payload['streamNumber']).toBe(7);
      expect(payload['finalOffsetIn']).toBe(0);
      return closeAck(port, payload, { closedDirections: ['in'] });
    });
    const closed = await handle.close({
      direction: 'in',
      deadlineNativeMs: port.time + 2_000,
    });
    expect(closed.complete).toBe(true);
    expect(closed.closedDirections).toEqual(['in']);
    await expect(
      handle.write({
        offset: 0,
        bytes: Uint8Array.from([1]),
        deadlineNativeMs: port.time + 1_000,
        signal: signal(),
      }),
    ).rejects.toMatchObject({ code: 'ENDPOINT_CLOSED' });
    transport.onData(frame(FRAME_TYPE.DATA, 'out', 7, 0, Buffer.from('still')));
    const read = await handle.read({
      cursor: 0,
      maxBytes: 8,
      deadlineNativeMs: port.time + 1_000,
      signal: signal(),
    });
    expect(Buffer.from(read.bytes).toString()).toBe('still');
  });

  it('keeps the binding until the final output prefix arrives after a close ack', async () => {
    const { port, transport } = harness();
    const { handle } = await connectReady({ port, transport });
    let pending = true;
    port.on('pipe-connection-close', (payload) =>
      closeAck(port, payload, {
        finalOffsetOut: 3,
        pendingOut: pending,
        closed: true,
      }),
    );
    const first = handle.close({ deadlineNativeMs: port.time + 60 });
    await tick();
    port.time += 200;
    const observation = await first;
    expect(observation.complete).toBe(false);
    expect(observation.pending).toContain('data:ep.1:out');
    expect(transport.size).toBe(1);
    transport.onData(frame(FRAME_TYPE.DATA, 'out', 7, 0, Buffer.from('abc')));
    expect(
      port.controls.filter((control) => control['kind'] === 'output-ack'),
    ).toEqual([{ kind: 'output-ack', streamNumber: 7, acceptedBytes: 3 }]);
    pending = false;
    const retry = await handle.close({ deadlineNativeMs: port.time + 2_000 });
    expect(retry.complete).toBe(true);
    expect(transport.size).toBe(0);
  });

  it('surfaces exact discard ranges and refuses a missing direction', async () => {
    const { port, transport } = harness();
    const first = await connectReady({ port, transport });
    port.on('pipe-connection-close', (payload) =>
      closeAck(port, payload, {
        closedDirections: ['in'],
        disposition: 'discarded',
        discarded: [{ direction: 'in', start: 2, end: 4 }],
      }),
    );
    const exact = await first.handle.close({
      direction: 'in',
      deadlineNativeMs: port.time + 2_000,
    });
    expect(exact.discarded).toEqual([{ direction: 'in', start: 2, end: 4 }]);
    expect(exact.disposition).toBe('discarded');
    // The same acknowledgement observed twice must not double-count anything.
    const again = await first.handle.close({
      direction: 'in',
      deadlineNativeMs: port.time + 2_000,
    });
    expect(again.discarded).toEqual([{ direction: 'in', start: 2, end: 4 }]);

    const second = await connectReady(
      { port, transport },
      { requestId: 'r2', endpointId: 'ep.2', number: 8 },
    );
    port.on('pipe-connection-close', (payload) =>
      closeAck(port, payload, {
        closedDirections: ['in'],
        disposition: 'discarded',
        discarded: [{ start: 1, end: 2 }],
      }),
    );
    const untyped = await second.handle.close({
      direction: 'in',
      deadlineNativeMs: port.time + 2_000,
    });
    expect(untyped.complete).toBe(false);
    expect(untyped.pending).toContain('wire:discard');
    expect(untyped.discarded).toEqual([]);
  });

  it('retains ownership on worker failure and clears it only on exact retirement', async () => {
    const { port, transport } = harness();
    const { handle } = await connectReady({ port, transport });
    transport.workerFailed({
      code: 'BACKEND_UNAVAILABLE',
      phase: 'running',
      message: 'worker lost',
      retryable: false,
    });
    expect(transport.size).toBe(1);
    await expect(
      handle.read({
        cursor: 0,
        maxBytes: 1,
        deadlineNativeMs: port.time + 100,
        signal: signal(),
      }),
    ).rejects.toMatchObject({ code: 'BACKEND_UNAVAILABLE' });
    const unproved = await handle.close({ deadlineNativeMs: port.time + 500 });
    expect(unproved.complete).toBe(false);
    transport.workerRetired();
    expect(transport.size).toBe(0);
    expect(transport.ownsEndpoint('ep.1')).toBe(false);
  });

  it('deduplicates a repeated open and conflicts on changed arguments', async () => {
    const { port, transport } = harness();
    const first = await connectReady({ port, transport });
    const second = await transport.connect({
      owner,
      requestId: 'r1',
      endpointId: 'ep.1',
      endpoint: stream('one'),
      consumerMode: 'live',
      deadlineNativeMs: port.time + 60_000,
      signal: signal(),
    });
    expect(second.streamNumber).toBe(first.handle.streamNumber);
    expect(port.commands('pipe-connect')).toHaveLength(1);
    await expect(
      transport.connect({
        owner,
        requestId: 'r1',
        endpointId: 'ep.1',
        endpoint: stream('one'),
        consumerMode: 'retained',
        deadlineNativeMs: port.time + 60_000,
        signal: signal(),
      }),
    ).rejects.toMatchObject({ code: 'REQUEST_CONFLICT' });
  });

  it('listens without allocating a number and reports pending accepts on close', async () => {
    const { port, transport } = harness();
    port.on('pipe-listen', (payload) =>
      port.ack(payload, {
        listenerId: 'ls.1',
        resolved: { kind: 'windows-pipe', path: '\\\\.\\pipe\\native-1' },
      }),
    );
    const listener = await transport.listen({
      owner,
      requestId: 'l1',
      endpointId: 'ep.l',
      listenerId: 'ls.1',
      endpoint: stream('listener'),
      consumerMode: 'live',
      maxConnections: 4,
      deadlineNativeMs: port.time + 60_000,
      signal: signal(),
    });
    if (!('resolved' in listener))
      throw new Error('expected a duplex listener handle');
    expect(listener.resolved).toEqual({
      kind: 'windows-pipe',
      path: '\\\\.\\pipe\\native-1',
    });
    expect(listener.maxConnections).toBe(4);
    expect(transport.ownsNumber(7)).toBe(false);
    port.on('pipe-listener-close', (payload) =>
      port.ack(payload, {
        listenerId: 'ls.1',
        closed: true,
        pendingAccepts: ['r9'],
        closedUndelivered: 0,
        cleanup: { complete: true, certainty: 'proved', pending: [] },
      }),
    );
    const closed = await listener.close({
      deadlineNativeMs: port.time + 2_000,
    });
    expect(closed.complete).toBe(false);
    expect(closed.pending).toEqual(['accept:r9']);
    expect(transport.size).toBe(1);
  });

  it('cleans up a timed-out open with cancel and sole-owner retirement', async () => {
    const { port, transport } = harness();
    port.on('pipe-connect', () => {
      port.time += 1_000;
      throw {
        code: 'DEADLINE_EXPIRED',
        phase: 'admission',
        message: 'late',
        retryable: false,
      };
    });
    port.on('pipe-cancel', (payload) =>
      port.ack(payload, { targetRequestId: 'x', cancelled: true }),
    );
    await expect(
      transport.connect({
        owner,
        requestId: 'late1',
        endpointId: 'ep.late',
        endpoint: stream('late'),
        consumerMode: 'live',
        deadlineNativeMs: port.time + 500,
        signal: signal(),
      }),
    ).rejects.toMatchObject({ code: 'DEADLINE_EXPIRED' });
    expect(transport.size).toBe(1);
    const facts = await transport.cleanupOpen({
      owner,
      requestId: 'late1',
      endpointId: 'ep.late',
      deadlineNativeMs: port.time + 2_000,
    });
    expect(facts).toMatchObject({ complete: true, certainty: 'proved' });
    expect(port.retireCalls).toEqual(['ep.late']);
    expect(port.commands('pipe-cancel')).toHaveLength(1);
    expect(transport.size).toBe(0);
  });

  it('adopts a late connection and closes it instead of delivering it', async () => {
    const { port, transport } = harness();
    let openRequestId = '';
    port.on('pipe-connect', (payload) => {
      openRequestId = String(payload['requestId']);
      port.time += 1_000;
      throw {
        code: 'DEADLINE_EXPIRED',
        phase: 'admission',
        message: 'late',
        retryable: false,
      };
    });
    port.on('pipe-connection-close', (payload) =>
      closeAck(port, payload, { finalOffsetOut: 0 }),
    );
    await expect(
      transport.connect({
        owner,
        requestId: 'late2',
        endpointId: 'ep.late2',
        endpoint: stream('late2'),
        consumerMode: 'live',
        deadlineNativeMs: port.time + 500,
        signal: signal(),
      }),
    ).rejects.toMatchObject({ code: 'DEADLINE_EXPIRED' });
    emitOpen(transport, port, 'ep.late2', 11, 'out');
    emitOpen(transport, port, 'ep.late2', 11, 'in');
    transport.onStatus({
      v: 1,
      epoch: 1,
      transport: 'native-pipe',
      kind: 'pipe-connect-ack',
      requestId: openRequestId,
      endpointId: 'ep.late2',
      accepted: true,
      streamNumber: 11,
      peer: 'pid:9',
    });
    await waitUntil(() => transport.size === 0);
    expect(port.commands('pipe-connection-close')).toHaveLength(1);
  });

  it('cancels and retains a revoked open instead of dispatching again', async () => {
    const { port, transport } = harness();
    port.on(
      'pipe-connect',
      (payload) =>
        new Promise<ObjectValue>(() => {
          void payload;
        }),
    );
    port.on('pipe-cancel', (payload) =>
      port.ack(payload, { targetRequestId: 'x', cancelled: true }),
    );
    const controller = new AbortController();
    const opening = transport.connect({
      owner,
      requestId: 'revoked',
      endpointId: 'ep.revoked',
      endpoint: stream('revoked'),
      consumerMode: 'live',
      deadlineNativeMs: port.time + 60_000,
      signal: controller.signal,
    });
    await tick();
    controller.abort();
    await expect(opening).rejects.toMatchObject({ code: 'SESSION_RESET' });
    expect(port.commands('pipe-cancel')).toHaveLength(1);
    expect(transport.size).toBe(1);
    expect(transport.opening).toBe(false);
  });

  it('passes arbitrary bytes unchanged in both directions', async () => {
    const { port, transport } = harness();
    const { handle } = await connectReady({ port, transport });
    transport.onStatus({
      kind: 'credit',
      streamNumber: 7,
      direction: 'in',
      bytes: 10,
    });
    const bytes = Uint8Array.from([0, 255, 1, 254, 128]);
    const written = await handle.write({
      offset: 0,
      bytes,
      deadlineNativeMs: port.time + 1_000,
      signal: signal(),
    });
    expect(written.acceptedBytes).toBe(5);
    expect(port.data[0]?.bytes).toEqual(bytes);
    transport.onData(frame(FRAME_TYPE.DATA, 'out', 7, 0, Buffer.from(bytes)));
    const read = await handle.read({
      cursor: 0,
      maxBytes: 10,
      deadlineNativeMs: port.time + 1_000,
      signal: signal(),
    });
    expect(Array.from(read.bytes)).toEqual(Array.from(bytes));
  });

  it('fails on malformed or regressed progress facts', async () => {
    const { port, transport } = harness();
    const { handle } = await connectReady({ port, transport });
    transport.onStatus({
      kind: 'pipe-progress',
      endpointId: 'ep.1',
      streamNumber: 7,
      direction: 'in',
      acceptedOffset: 1,
      writtenOffset: 2,
      pending: false,
      discarded: [],
    });
    expect(
      (
        await handle.settleIo({
          direction: 'in',
          deadlineNativeMs: port.time + 100,
        })
      ).complete,
    ).toBe(false);
    await expect(
      handle.read({
        cursor: 0,
        maxBytes: 1,
        deadlineNativeMs: port.time + 100,
        signal: signal(),
      }),
    ).rejects.toMatchObject({ code: 'PROTOCOL_VIOLATION' });
  });

  it('holds one unacknowledged frame per direction and reserves its bounds', async () => {
    const { port, transport } = harness();
    const { handle } = await connectReady({ port, transport });
    transport.onData(frame(FRAME_TYPE.DATA, 'out', 7, 0, Buffer.from('ab')));
    transport.onData(frame(FRAME_TYPE.DATA, 'out', 7, 2, Buffer.from('cd')));
    await expect(
      handle.read({
        cursor: 0,
        maxBytes: 1,
        deadlineNativeMs: port.time + 100,
        signal: signal(),
      }),
    ).rejects.toMatchObject({ code: 'PROTOCOL_VIOLATION' });
    expect(
      NATIVE_PIPE_OUTPUT_BOUNDS.producerBufferedBytes,
    ).toBeGreaterThanOrEqual(NATIVE_PIPE_MAX_OUT_CREDIT + 65_536);
  });

  it('never publishes a handle retired between the ack and the continuation', async () => {
    const { port, transport } = harness();
    port.on('pipe-connect', (payload) => {
      emitOpen(transport, port, 'ep.retired', 12, 'out');
      emitOpen(transport, port, 'ep.retired', 12, 'in');
      return port.ack(payload, { streamNumber: 12, peer: null });
    });
    port.afterResolve = () => transport.workerRetired();
    await expect(
      transport.connect({
        owner,
        requestId: 'retired',
        endpointId: 'ep.retired',
        endpoint: stream('retired'),
        consumerMode: 'live',
        deadlineNativeMs: port.time + 60_000,
        signal: signal(),
      }),
    ).rejects.toMatchObject({ code: 'OPERATION_TERMINAL' });
    expect(transport.size).toBe(0);
  });

  it('keeps an aborted post-ack open owned for exact cleanup', async () => {
    const { port, transport } = harness();
    const controller = new AbortController();
    port.on('pipe-connect', (payload) => {
      emitOpen(transport, port, 'ep.aborted', 13, 'out');
      emitOpen(transport, port, 'ep.aborted', 13, 'in');
      return port.ack(payload, { streamNumber: 13, peer: null });
    });
    port.on('pipe-cancel', (payload) =>
      port.ack(payload, { targetRequestId: 'x', cancelled: true }),
    );
    port.on('pipe-connection-close', (payload) =>
      closeAck(port, payload, { finalOffsetOut: 0 }),
    );
    port.afterResolve = () => controller.abort();
    await expect(
      transport.connect({
        owner,
        requestId: 'aborted',
        endpointId: 'ep.aborted',
        endpoint: stream('aborted'),
        consumerMode: 'live',
        deadlineNativeMs: port.time + 60_000,
        signal: controller.signal,
      }),
    ).rejects.toMatchObject({ code: 'SESSION_RESET' });
    expect(transport.size).toBe(1);
    const facts = await transport.cleanupOpen({
      owner,
      requestId: 'aborted',
      endpointId: 'ep.aborted',
      deadlineNativeMs: port.time + 2_000,
    });
    expect(facts.complete).toBe(true);
    expect(transport.size).toBe(0);
  });

  it('keeps a completed-late open owned instead of inferring absence', async () => {
    const { port, transport } = harness();
    port.on('pipe-connect', (payload) => {
      emitOpen(transport, port, 'ep.latecompletion', 14, 'out');
      emitOpen(transport, port, 'ep.latecompletion', 14, 'in');
      return port.ack(payload, { streamNumber: 14, peer: null });
    });
    port.on('pipe-connection-close', (payload) =>
      closeAck(port, payload, { finalOffsetOut: 0 }),
    );
    port.afterResolve = () => {
      port.time += 10_000;
    };
    await expect(
      transport.connect({
        owner,
        requestId: 'latecompletion',
        endpointId: 'ep.latecompletion',
        endpoint: stream('latecompletion'),
        consumerMode: 'live',
        deadlineNativeMs: port.time + 500,
        signal: signal(),
      }),
    ).rejects.toMatchObject({ code: 'DEADLINE_EXPIRED' });
    expect(transport.size).toBe(1);
    const facts = await transport.cleanupOpen({
      owner,
      requestId: 'latecompletion',
      endpointId: 'ep.latecompletion',
      deadlineNativeMs: port.time + 2_000,
    });
    expect(facts.complete).toBe(true);
    expect(port.retireCalls).toEqual([]);
    expect(transport.size).toBe(0);
  });

  it('routes accept by listenerId, not by the listener endpoint id', async () => {
    const { port, transport } = harness();
    port.on('pipe-listen', (payload) =>
      port.ack(payload, {
        listenerId: 'ls.named',
        resolved: { kind: 'windows-pipe', path: '\\\\.\\pipe\\native-1' },
      }),
    );
    const listener = await transport.listen({
      owner,
      requestId: 'listen1',
      endpointId: 'ep.listener',
      listenerId: 'ls.named',
      endpoint: stream('listener'),
      consumerMode: 'live',
      maxConnections: 2,
      deadlineNativeMs: port.time + 60_000,
      signal: signal(),
    });
    expect(listener.listenerId).toBe('ls.named');
    port.on('pipe-accept', (payload) => {
      emitOpen(transport, port, 'ep.conn', 21, 'out');
      emitOpen(transport, port, 'ep.conn', 21, 'in');
      return port.ack(payload, {
        streamNumber: 21,
        peer: null,
        listenerId: 'ls.named',
      });
    });
    const accepted = await transport.accept({
      owner,
      requestId: 'accept1',
      endpointId: 'ep.conn',
      listenerId: 'ls.named',
      consumerMode: 'live',
      deadlineNativeMs: port.time + 60_000,
      signal: signal(),
    });
    expect(accepted.listenerId).toBe('ls.named');
    expect(accepted.streamNumber).toBe(21);
    await expect(
      transport.listen({
        owner,
        requestId: 'listen2',
        endpointId: 'ep.other',
        listenerId: 'ls.named',
        endpoint: stream('other'),
        consumerMode: 'live',
        maxConnections: 2,
        deadlineNativeMs: port.time + 60_000,
        signal: signal(),
      }),
    ).rejects.toMatchObject({ code: 'REQUEST_CONFLICT' });
  });

  it('reports a bounded accept with no peer as the deadline it is', async () => {
    const { port, transport } = harness();
    port.on('pipe-listen', (payload) =>
      port.ack(payload, {
        listenerId: 'ls.deadline',
        resolved: { kind: 'windows-pipe', path: '\\\\.\\pipe\\native-2' },
      }),
    );
    await transport.listen({
      owner,
      requestId: 'listen-deadline',
      endpointId: 'ep.listen',
      listenerId: 'ls.deadline',
      endpoint: stream('listener'),
      consumerMode: 'live',
      maxConnections: 2,
      deadlineNativeMs: port.time + 60_000,
      signal: signal(),
    });
    port.on('pipe-accept', () => {
      // The control waiter reports the caller-deadline bound directly; the
      // transport must not invent that from a host-cap native error.
      port.time += 1_000;
      throw {
        code: 'DEADLINE_EXPIRED',
        phase: 'admission',
        message: 'The pipe command deadline elapsed before a reply arrived.',
        retryable: true,
        certainty: 'uncertain',
      };
    });
    await expect(
      transport.accept({
        owner,
        requestId: 'accept-deadline',
        endpointId: 'ep.wait',
        listenerId: 'ls.deadline',
        consumerMode: 'live',
        deadlineNativeMs: port.time + 100,
        signal: signal(),
      }),
    ).rejects.toMatchObject({
      code: 'DEADLINE_EXPIRED',
      phase: 'admission',
      retryable: true,
      certainty: 'uncertain',
    });
    // The listener is still accepting: the next bounded wait reaches the native
    // layer again rather than being refused as closed.
    await expect(
      transport.accept({
        owner,
        requestId: 'accept-deadline-again',
        endpointId: 'ep.wait-again',
        listenerId: 'ls.deadline',
        consumerMode: 'live',
        deadlineNativeMs: port.time + 100,
        signal: signal(),
      }),
    ).rejects.toMatchObject({ code: 'DEADLINE_EXPIRED' });
    expect(port.commands('pipe-accept')).toHaveLength(2);
    // The peer that arrives later is the only connection consumed, and the
    // identical retry returns that same connection without a third accept.
    port.on('pipe-accept', (payload) => {
      emitOpen(transport, port, 'ep.conn', 21, 'out');
      emitOpen(transport, port, 'ep.conn', 21, 'in');
      return port.ack(payload, {
        streamNumber: 21,
        peer: null,
        listenerId: 'ls.deadline',
      });
    });
    const accepted = await transport.accept({
      owner,
      requestId: 'accept-paired',
      endpointId: 'ep.conn',
      listenerId: 'ls.deadline',
      consumerMode: 'live',
      deadlineNativeMs: port.time + 60_000,
      signal: signal(),
    });
    expect(accepted.streamNumber).toBe(21);
    const repeated = await transport.accept({
      owner,
      requestId: 'accept-paired',
      endpointId: 'ep.conn',
      listenerId: 'ls.deadline',
      consumerMode: 'live',
      deadlineNativeMs: port.time + 60_000,
      signal: signal(),
    });
    expect(repeated.streamNumber).toBe(21);
    expect(port.commands('pipe-accept')).toHaveLength(3);
  });

  it('keeps a worker that is silent before the deadline a native error', async () => {
    const { port, transport } = harness();
    port.on('pipe-listen', (payload) =>
      port.ack(payload, {
        listenerId: 'ls.silent',
        resolved: { kind: 'windows-pipe', path: '\\\\.\\pipe\\native-3' },
      }),
    );
    await transport.listen({
      owner,
      requestId: 'listen-silent',
      endpointId: 'ep.silent-listen',
      listenerId: 'ls.silent',
      endpoint: stream('listener'),
      consumerMode: 'live',
      maxConnections: 2,
      deadlineNativeMs: port.time + 60_000,
      signal: signal(),
    });
    port.on('pipe-accept', () => {
      // Control-cap silence stays a typed native error even if the caller
      // deadline has also elapsed by the time the continuation resumes.
      port.time += 120_000;
      throw {
        code: 'NATIVE_ERROR',
        phase: 'launch',
        message: 'worker did not answer pipe-accept',
        retryable: false,
        nativeCode: 'control-cap-timeout',
      };
    });
    await expect(
      transport.accept({
        owner,
        requestId: 'accept-silent',
        endpointId: 'ep.silent',
        listenerId: 'ls.silent',
        consumerMode: 'live',
        deadlineNativeMs: port.time + 60_000,
        signal: signal(),
      }),
    ).rejects.toMatchObject({
      code: 'NATIVE_ERROR',
      retryable: false,
      nativeCode: 'control-cap-timeout',
    });
  });

  it('reclaims an accept that never left the host as a definite refusal', async () => {
    const { port, transport } = harness();
    port.on('pipe-listen', (payload) =>
      port.ack(payload, {
        listenerId: 'ls.unsent',
        resolved: { kind: 'windows-pipe', path: '\\\\.\\pipe\\native-unsent' },
      }),
    );
    await transport.listen({
      owner,
      requestId: 'listen-unsent',
      endpointId: 'ep.unsent-listen',
      listenerId: 'ls.unsent',
      endpoint: stream('listener'),
      consumerMode: 'live',
      maxConnections: 2,
      deadlineNativeMs: port.time + 60_000,
      signal: signal(),
    });
    port.on('pipe-accept', () => {
      throw {
        code: 'DEADLINE_EXPIRED',
        phase: 'admission',
        message:
          'The pipe command deadline elapsed before the request was sent.',
        retryable: true,
        certainty: 'proved',
        nativeCode: 'control-not-sent',
      };
    });
    await expect(
      transport.accept({
        owner,
        requestId: 'accept-unsent',
        endpointId: 'ep.unsent',
        listenerId: 'ls.unsent',
        consumerMode: 'live',
        deadlineNativeMs: port.time + 100,
        signal: signal(),
      }),
    ).rejects.toMatchObject({
      code: 'DEADLINE_EXPIRED',
      certainty: 'proved',
      nativeCode: 'control-not-sent',
    });
    expect(port.commands('pipe-cancel')).toHaveLength(0);
    // A later accept still reaches the native layer on the same listener.
    port.on('pipe-accept', (payload) => {
      emitOpen(transport, port, 'ep.unsent-conn', 31, 'out');
      emitOpen(transport, port, 'ep.unsent-conn', 31, 'in');
      return port.ack(payload, {
        streamNumber: 31,
        peer: null,
        listenerId: 'ls.unsent',
      });
    });
    const accepted = await transport.accept({
      owner,
      requestId: 'accept-unsent-fresh',
      endpointId: 'ep.unsent-conn',
      listenerId: 'ls.unsent',
      consumerMode: 'live',
      deadlineNativeMs: port.time + 60_000,
      signal: signal(),
    });
    expect(accepted.streamNumber).toBe(31);
    expect(port.commands('pipe-accept')).toHaveLength(2);
  });

  it('marks a native accept deadline refusal retryable', async () => {
    const { port, transport } = harness();
    port.on('pipe-listen', (payload) =>
      port.ack(payload, {
        listenerId: 'ls.refused',
        resolved: { kind: 'windows-pipe', path: '\\\\.\\pipe\\native-4' },
      }),
    );
    await transport.listen({
      owner,
      requestId: 'listen-refused',
      endpointId: 'ep.refused-listen',
      listenerId: 'ls.refused',
      endpoint: stream('listener'),
      consumerMode: 'live',
      maxConnections: 2,
      deadlineNativeMs: port.time + 60_000,
      signal: signal(),
    });
    port.on('pipe-accept', (payload) => {
      port.time += 100;
      return {
        ...port.ack(payload, { listenerId: 'ls.refused' }),
        accepted: false,
        error: {
          code: 'DEADLINE_EXPIRED',
          phase: 'admission',
          message: 'the pipe request deadline elapsed',
          retryable: false,
          certainty: 'proved',
        },
      };
    });
    await expect(
      transport.accept({
        owner,
        requestId: 'accept-refused',
        endpointId: 'ep.refused',
        listenerId: 'ls.refused',
        consumerMode: 'live',
        deadlineNativeMs: port.time + 50,
        signal: signal(),
      }),
    ).rejects.toMatchObject({
      code: 'DEADLINE_EXPIRED',
      phase: 'admission',
      retryable: true,
      certainty: 'proved',
    });
  });

  it('proves exact retired cleanup without inventing write proof', async () => {
    const { port, transport } = harness();
    const { handle } = await connectReady({ port, transport });
    port.on('pipe-listen', (payload) =>
      port.ack(payload, {
        listenerId: 'ls.retire',
        resolved: { kind: 'windows-pipe', path: '\\\\.\\pipe\\native-r' },
      }),
    );
    const listener = await transport.listen({
      owner,
      requestId: 'retire-listen',
      endpointId: 'ep.retire-listener',
      listenerId: 'ls.retire',
      endpoint: stream('retire-listener'),
      consumerMode: 'live',
      maxConnections: 1,
      deadlineNativeMs: port.time + 60_000,
      signal: signal(),
    });
    transport.workerRetired();
    expect(transport.size).toBe(0);
    const closed = await handle.close({ deadlineNativeMs: port.time + 1_000 });
    expect(closed).toMatchObject({ complete: true, certainty: 'proved' });
    const facts = await listener.close({ deadlineNativeMs: port.time + 1_000 });
    expect(facts).toMatchObject({ complete: true, certainty: 'proved' });
    const cleanup = await transport.cleanupOpen({
      owner,
      requestId: 'r1',
      endpointId: 'ep.1',
      deadlineNativeMs: port.time + 1_000,
    });
    expect(cleanup).toMatchObject({ complete: true, certainty: 'proved' });
    expect(handle.counters('out')).toMatchObject({ accepted: 0, written: 0 });
    expect(
      (
        await handle.settleIo({
          direction: 'in',
          deadlineNativeMs: port.time + 100,
        })
      ).complete,
    ).toBe(false);
    await expect(
      handle.read({
        cursor: 0,
        maxBytes: 1,
        deadlineNativeMs: port.time + 100,
        signal: signal(),
      }),
    ).rejects.toMatchObject({ code: 'OPERATION_TERMINAL' });
  });

  it('accepts a Unicode Windows pipe name above 256 UTF-8 bytes', async () => {
    const { port, transport } = harness();
    const bs = String.fromCharCode(92);
    const prefix = bs + bs + '.' + bs + 'pipe' + bs;
    const name = 'é'.repeat(200);
    const path = prefix + name;
    expect(Buffer.byteLength(path)).toBeGreaterThan(256);
    expect(path.length).toBeLessThanOrEqual(256);
    port.on('pipe-connect', (payload) => {
      emitOpen(transport, port, 'ep.unicode', 31, 'out');
      emitOpen(transport, port, 'ep.unicode', 31, 'in');
      return port.ack(payload, { streamNumber: 31, peer: null });
    });
    const handle = await transport.connect({
      owner,
      requestId: 'unicode',
      endpointId: 'ep.unicode',
      endpoint: { kind: 'windows-pipe', path },
      consumerMode: 'live',
      deadlineNativeMs: port.time + 60_000,
      signal: signal(),
    });
    expect(handle.streamNumber).toBe(31);
    port.on('pipe-listen', (payload) =>
      port.ack(payload, {
        listenerId: 'ls.unicode',
        resolved: { kind: 'windows-pipe', path },
      }),
    );
    const listener = await transport.listen({
      owner,
      requestId: 'unicode-listen',
      endpointId: 'ep.unicode-listener',
      listenerId: 'ls.unicode',
      endpoint: { kind: 'windows-pipe', path },
      consumerMode: 'live',
      maxConnections: 1,
      deadlineNativeMs: port.time + 60_000,
      signal: signal(),
    });
    if (!('resolved' in listener))
      throw new Error('expected a duplex listener handle');
    expect(listener.resolved.path).toBe(path);
  });

  it('rejects a Windows pipe name over 256 UTF-16 units and malformed forms', async () => {
    const { port, transport } = harness();
    const bs = String.fromCharCode(92);
    const prefix = bs + bs + '.' + bs + 'pipe' + bs;
    const call = (path: string, requestId: string) =>
      transport.connect({
        owner,
        requestId,
        endpointId: 'ep.' + requestId,
        endpoint: { kind: 'windows-pipe', path },
        consumerMode: 'live',
        deadlineNativeMs: port.time + 60_000,
        signal: signal(),
      });
    await expect(
      call(prefix + 'a'.repeat(248), 'toolong'),
    ).rejects.toMatchObject({
      code: 'ENDPOINT_PATH_LIMIT',
    });
    await expect(
      call(prefix + 'a' + String.fromCharCode(0) + 'b', 'nul'),
    ).rejects.toMatchObject({ code: 'ARGUMENT_NUL' });
    await expect(
      call(prefix + 'a' + bs + 'b', 'separator'),
    ).rejects.toMatchObject({
      code: 'ARGUMENT_INVALID',
    });
    await expect(call('a-relative-path', 'relative')).rejects.toMatchObject({
      code: 'ARGUMENT_INVALID',
    });
  });

  it('refuses a pipe tail that can leave the pipe namespace', async () => {
    const { port, transport } = harness();
    const bs = String.fromCharCode(92);
    const prefix = bs + bs + '.' + bs + 'pipe' + bs;
    const call = (path: string, requestId: string) =>
      transport.connect({
        owner,
        requestId,
        endpointId: 'ep.' + requestId,
        endpoint: { kind: 'windows-pipe', path },
        consumerMode: 'live',
        deadlineNativeMs: port.time + 60_000,
        signal: signal(),
      });
    // The audit repro: a dot segment plus forward slashes is traversal
    // material the moment any separator form survives normalization.
    await expect(
      call(prefix + '../C:/Windows/win.ini', 'audit-repro'),
    ).rejects.toMatchObject({ code: 'ARGUMENT_INVALID' });
    await expect(call(prefix + '..', 'dotdot')).rejects.toMatchObject({
      code: 'ARGUMENT_INVALID',
    });
    await expect(call(prefix + '.', 'dot')).rejects.toMatchObject({
      code: 'ARGUMENT_INVALID',
    });
    await expect(call(prefix + 'a/../b', 'embedded')).rejects.toMatchObject({
      code: 'ARGUMENT_INVALID',
    });
    await expect(call(prefix + 'a/b', 'fwdslash')).rejects.toMatchObject({
      code: 'ARGUMENT_INVALID',
    });
    // The UNC form never enters: only the documented prefix is admitted.
    await expect(
      call(bs + bs + '?' + bs + 'pipe' + bs + 'valid-name', 'unc'),
    ).rejects.toMatchObject({ code: 'ARGUMENT_INVALID' });
    await expect(call('//./pipe/valid-name', 'fwdunc')).rejects.toMatchObject({
      code: 'ARGUMENT_INVALID',
    });
  });

  it('never reports a foreign or unresolved owner as absent cleanup', async () => {
    const { port, transport } = harness();
    const { handle, endpointId } = await connectReady({ port, transport });
    const requestId = 'r1';
    const wrongRequest = await transport.cleanupOpen({
      owner,
      requestId: 'other-request',
      endpointId,
      deadlineNativeMs: port.time + 1_000,
    });
    expect(wrongRequest.complete).toBe(false);
    expect(wrongRequest.pending).toContain('identity:' + endpointId);
    const wrongOwner = await transport.cleanupOpen({
      owner: { ...owner, sessionId: 'another-session' },
      requestId,
      endpointId,
      deadlineNativeMs: port.time + 1_000,
    });
    expect(wrongOwner.complete).toBe(false);
    port.on('pipe-connection-close', (payload) =>
      closeAck(port, payload, { finalOffsetOut: 0 }),
    );
    const closed = await handle.close({ deadlineNativeMs: port.time + 2_000 });
    expect(closed.complete).toBe(true);
    const proved = await transport.cleanupOpen({
      owner,
      requestId,
      endpointId,
      deadlineNativeMs: port.time + 1_000,
    });
    expect(proved).toMatchObject({ complete: true, certainty: 'proved' });
    const foreign = await transport.cleanupOpen({
      owner,
      requestId: 'not-the-owner',
      endpointId,
      deadlineNativeMs: port.time + 1_000,
    });
    expect(foreign.complete).toBe(false);
    expect(foreign.pending).toContain('identity:' + endpointId);
    const unknown = await transport.cleanupOpen({
      owner,
      requestId: 'never-seen',
      endpointId: 'ep.never',
      deadlineNativeMs: port.time + 1_000,
    });
    expect(unknown).toMatchObject({ complete: true, certainty: 'proved' });
  });

  const bs = String.fromCharCode(92);
  const oneWayPath = bs + bs + '.' + bs + 'pipe' + bs + 'oneway-fixture';

  it('opens a one-way endpoint from listen and answers with its single connection', async () => {
    const { port, transport } = harness();
    const endpoint = {
      kind: 'fifo' as const,
      path: oneWayPath,
      direction: 'read' as const,
    };
    port.on('pipe-listen', (payload) => {
      emitOpen(transport, port, 'ep.ow', 11, 'out');
      return port.ack(payload, {
        listenerId: payload['listenerId'],
        streamNumber: 11,
        direction: 'read',
        resolved: { kind: 'fifo', path: oneWayPath, direction: 'read' },
      });
    });
    const handle = await transport.listen({
      owner,
      requestId: 'ow1',
      endpointId: 'ep.ow',
      listenerId: 'ls.ow',
      endpoint,
      consumerMode: 'live',
      maxConnections: 1,
      deadlineNativeMs: port.time + 60_000,
      signal: signal(),
    });
    // The request carried its direction to the worker.
    expect(port.commands('pipe-listen')[0]['endpoint']).toEqual(endpoint);
    if (!('streamNumber' in handle))
      throw new Error('expected a connection handle');
    expect(handle.streamNumber).toBe(11);
    expect(handle.listenerId).toBe('ls.ow');
    expect(handle.halfClose).toBe('unsupported');
    // A whole close reports exactly the one direction and names none of them.
    port.on('pipe-connection-close', (payload) =>
      closeAck(port, payload, { closedDirections: ['out'], finalOffsetOut: 0 }),
    );
    const closed = await handle.close({ deadlineNativeMs: port.time + 2_000 });
    expect(closed.closedDirections).toEqual(['out']);
    expect(closed.complete).toBe(true);
    expect(
      port.commands('pipe-connection-close')[0]['direction'],
    ).toBeUndefined();
  });

  it('refuses a one-way acknowledgement that changed the declared direction', async () => {
    const { port, transport } = harness();
    port.on('pipe-listen', (payload) => {
      emitOpen(transport, port, 'ep.oww', 12, 'out');
      return port.ack(payload, {
        listenerId: payload['listenerId'],
        streamNumber: 12,
        direction: 'write',
        resolved: { kind: 'fifo', path: oneWayPath, direction: 'write' },
      });
    });
    await expect(
      transport.listen({
        owner,
        requestId: 'ow2',
        endpointId: 'ep.oww',
        listenerId: 'ls.oww',
        endpoint: { kind: 'fifo', path: oneWayPath, direction: 'read' },
        consumerMode: 'live',
        maxConnections: 1,
        deadlineNativeMs: port.time + 60_000,
        signal: signal(),
      }),
    ).rejects.toMatchObject({ code: 'PROTOCOL_VIOLATION' });
  });

  it('refuses a one-way OPEN in the direction its endpoint did not declare', async () => {
    const { port, transport } = harness();
    port.on('pipe-connect', (payload) => {
      emitOpen(transport, port, 'ep.owwrong', 13, 'in');
      return port.ack(payload, {
        streamNumber: 13,
        direction: 'read',
        resolved: { kind: 'fifo', path: oneWayPath, direction: 'read' },
      });
    });
    await expect(
      transport.connect({
        owner,
        requestId: 'ow3',
        endpointId: 'ep.owwrong',
        endpoint: { kind: 'fifo', path: oneWayPath, direction: 'read' },
        consumerMode: 'live',
        deadlineNativeMs: port.time + 60_000,
        signal: signal(),
      }),
    ).rejects.toMatchObject({ code: 'PROTOCOL_VIOLATION' });
  });

  it('closes a late one-way listen answer as a connection, never as a listener', async () => {
    const { port, transport } = harness();
    let requestId = '';
    port.on('pipe-listen', (payload) => {
      requestId = String(payload['requestId']);
      port.time += 1_000;
      throw {
        code: 'DEADLINE_EXPIRED',
        phase: 'admission',
        message: 'late',
        retryable: false,
      };
    });
    port.on('pipe-connection-close', (payload) =>
      closeAck(port, payload, { closedDirections: ['out'], finalOffsetOut: 0 }),
    );
    await expect(
      transport.listen({
        owner,
        requestId: 'ow4',
        endpointId: 'ep.owlate',
        listenerId: 'ls.owlate',
        endpoint: { kind: 'fifo', path: oneWayPath, direction: 'read' },
        consumerMode: 'live',
        maxConnections: 1,
        deadlineNativeMs: port.time + 500,
        signal: signal(),
      }),
    ).rejects.toMatchObject({ code: 'DEADLINE_EXPIRED' });
    emitOpen(transport, port, 'ep.owlate', 14, 'out');
    transport.onStatus({
      v: 1,
      epoch: 1,
      transport: 'native-pipe',
      kind: 'pipe-listen-ack',
      requestId,
      endpointId: 'ep.owlate',
      accepted: true,
      streamNumber: 14,
      listenerId: 'ls.owlate',
      direction: 'read',
      resolved: { kind: 'fifo', path: oneWayPath, direction: 'read' },
    });
    await waitUntil(() => transport.size === 0);
    expect(port.commands('pipe-connection-close')).toHaveLength(1);
    expect(port.commands('pipe-listener-close')).toHaveLength(0);
  });

  it('accepts a late one-way listener answer that carries the fifo form', async () => {
    const { port, transport } = harness();
    let requestId = '';
    port.on('pipe-listen', (payload) => {
      requestId = String(payload['requestId']);
      port.time += 1_000;
      throw {
        code: 'DEADLINE_EXPIRED',
        phase: 'admission',
        message: 'late',
        retryable: false,
      };
    });
    port.on('pipe-listener-close', (payload) =>
      port.ack(payload, {
        listenerId: payload['listenerId'],
        closed: true,
        pendingAccepts: [],
        closedUndelivered: 0,
        cleanup: { complete: true, certainty: 'proved', pending: [] },
      }),
    );
    await expect(
      transport.listen({
        owner,
        requestId: 'ow5',
        endpointId: 'ep.owlate2',
        listenerId: 'ls.owlate2',
        endpoint: { kind: 'fifo', path: oneWayPath, direction: 'write' },
        consumerMode: 'live',
        maxConnections: 1,
        deadlineNativeMs: port.time + 500,
        signal: signal(),
      }),
    ).rejects.toMatchObject({ code: 'DEADLINE_EXPIRED' });
    // No OPEN arrived, so this answer is adopted as a resolved endpoint.
    transport.onStatus({
      v: 1,
      epoch: 1,
      transport: 'native-pipe',
      kind: 'pipe-listen-ack',
      requestId,
      endpointId: 'ep.owlate2',
      accepted: true,
      streamNumber: 15,
      listenerId: 'ls.owlate2',
      direction: 'write',
      resolved: { kind: 'fifo', path: oneWayPath, direction: 'write' },
    });
    await waitUntil(() => transport.size === 0);
    expect(port.commands('pipe-listener-close')).toHaveLength(1);
  });

  it('adopts the golden Unix listener acknowledgement exactly', async () => {
    const { port, transport } = harness();
    const listen = golden['pipeListenAck']!;
    port.on('pipe-listen', (payload) => ({
      ...listen,
      requestId: payload['requestId'],
      endpointId: payload['endpointId'],
    }));
    const listener = await transport.listen({
      owner,
      requestId: 'golden-listen',
      endpointId: 'ep.golden',
      listenerId: 'l',
      endpoint: { kind: 'unix-socket', path: '/run/user/1000/nr-x.sock' },
      consumerMode: 'live',
      maxConnections: 1,
      deadlineNativeMs: port.time + 60_000,
      signal: signal(),
    });
    if (!('resolved' in listener))
      throw new Error('expected a duplex listener handle');
    expect(listener.resolved).toEqual({
      kind: 'unix-socket',
      path: '/run/user/1000/nr-x.sock',
    });
    expect(listener.listenerId).toBe('l');
  });

  it('advertises the one-way form only when the worker hello declares it', () => {
    const port = new FakePort();
    const declared = { value: true };
    const declaredTransport = new NativePipeTransport(port, {
      enabled: true,
      oneWayDeclared: () => declared.value,
    });
    expect(declaredTransport.capabilities().oneWay).toBe(true);
    declared.value = false;
    expect(declaredTransport.capabilities().oneWay).toBe(false);
    const absent = new NativePipeTransport(new FakePort(), { enabled: true });
    expect(absent.capabilities().oneWay).toBe(false);
    const disabled = new NativePipeTransport(new FakePort(), {
      enabled: false,
      oneWayDeclared: () => true,
    });
    expect(disabled.capabilities().oneWay).toBe(false);
  });

  it('separates an adopted denial from a hello that was never read', () => {
    // A hello that declares the adapter narrows nothing.
    const declared = new NativePipeTransport(new FakePort(), {
      enabled: true,
      oneWayDeclared: () => true,
      oneWayNarrowed: () => false,
    });
    expect(declared.capabilities()).toMatchObject({
      oneWay: true,
      oneWayNarrowed: false,
    });
    // An adopted hello without the declaration narrows the manifest.
    const narrowed = new NativePipeTransport(new FakePort(), {
      enabled: true,
      oneWayDeclared: () => false,
      oneWayNarrowed: () => true,
    });
    expect(narrowed.capabilities()).toMatchObject({
      oneWay: false,
      oneWayNarrowed: true,
    });
    // No hello at all: oneWay is still false, but nothing is narrowed, so the
    // provisioning manifest keeps the answer.
    const notAdopted = new NativePipeTransport(new FakePort(), {
      enabled: true,
    });
    expect(notAdopted.capabilities()).toMatchObject({
      oneWay: false,
      oneWayNarrowed: false,
    });
  });

  it('surfaces the worker stream-number exhaustion exactly', async () => {
    const { port, transport } = harness();
    port.on('pipe-connect', (payload) =>
      port.ack(payload, {
        accepted: false,
        error: {
          code: 'STREAM_NUMBER_EXHAUSTED',
          message: 'stream numbers are exhausted',
        },
      }),
    );
    await expect(
      transport.connect({
        owner,
        requestId: 'exhausted',
        endpointId: 'ep.exhausted',
        endpoint: stream('exhausted'),
        consumerMode: 'live',
        deadlineNativeMs: port.time + 60_000,
        signal: signal(),
      }),
    ).rejects.toMatchObject({
      code: 'STREAM_NUMBER_EXHAUSTED',
      message: 'stream numbers are exhausted',
    });
  });
});
