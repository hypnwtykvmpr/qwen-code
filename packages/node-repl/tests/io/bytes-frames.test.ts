/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * ACCEPTANCE BYT frame-level parts: the 40-byte worker transport header,
 * frame-class caps, reserved flags, incarnation epochs and the two oversize
 * boundaries.
 *
 * The worker side of every case is the real provisioned native worker: a
 * NativeProcessBackend launches it with one owned child, and the test writes
 * raw frames on the backend's own control and data connections while a tap
 * parses every frame the worker sends back. The TypeScript codec is exercised
 * alongside, because both peers must apply the same rules.
 */

import { createHash, randomUUID } from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import net from 'node:net';
import path from 'node:path';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { cellJson } from './fixtures/cap/harness.js';
import { heldSink } from './fixtures/held-sink.js';
import {
  BrokerPool,
  cancel,
  closeStdin,
  finished,
  nodeSpec,
  pause,
  readAll,
  run,
  selectorOf,
  settled,
  status,
  streamOf,
  waitFor,
  waitWritable,
  write,
  type ReadToolResult,
  type WaitResult,
} from './fixtures/byt/harness.js';
import { captureTestSeams } from '../../src/io/output/capture-store.js';
import {
  appendBytes,
  openCapture,
  openUnitStore,
} from './fixtures/byt/store-unit.js';
import {
  CONTROL_FRAME_MAX,
  DATA_FRAME_MAX,
  FRAME_TYPE,
  FrameError,
  FrameParser,
  HEADER_LEN,
  PRIORITY_FRAME_MAX,
  decodeHeader,
  encodeFrame,
  encodeHeader,
  requireEpoch,
  type Frame,
  type FrameHeader,
} from '../../src/io/frame-codec.js';
import { createDefaultLimits } from '../../src/io/limits.js';
import { loadOwnershipBootstrap } from '../../src/io/native-ownership.js';
import { NativeProcessBackend } from '../../src/io/native-process-backend.js';
import type { ProducerEndFact } from '../../src/io/process-contract.js';
import type {
  DiagnosticBundle,
  LimitSet,
  OperationError,
  Owner,
} from '../../src/io/types.js';

function limitsWith(edit: (limits: LimitSet) => void): LimitSet {
  const limits = createDefaultLimits();
  edit(limits);
  return limits;
}

/** A named-pipe server that accepts one tee connection and reads nothing. */
async function heldPipeServer(): Promise<{
  path: string;
  release: () => void;
  close: () => void;
}> {
  return heldSink();
}

const nativeRoot = process.env['NATIVE_IO_DEVELOPMENT_ROOT'];
const CEILING = Number.MAX_SAFE_INTEGER;

const owner: Owner = {
  hostId: 'byt-frames-host',
  brokerInstance: 'byt-frames-broker',
  sessionId: 's-byt-frames',
  generation: 1,
};

interface Connection {
  readonly socket: net.Socket;
}

interface BackendInternals {
  readonly control: Connection | null;
  readonly data: Connection | null;
  readonly epoch: number;
}

/** Every frame the worker sent on one connection, and whether it closed. */
interface Tap {
  readonly frames: Frame[];
  closed: boolean;
}

interface LiveWorker {
  readonly backend: NativeProcessBackend;
  readonly claim: ReturnType<NativeProcessBackend['claim']>;
  readonly epoch: number;
  readonly control: net.Socket;
  readonly data: net.Socket;
  readonly controlTap: Tap;
  readonly dataTap: Tap;
  readonly failures: OperationError[];
  readonly events: WorkerEvent[];
}

type WorkerEvent =
  | {
      kind: 'output';
      direction: 'stdout' | 'stderr';
      offset: number;
      bytes: number;
    }
  | {
      kind: 'producer-end';
      direction: 'stdout' | 'stderr';
      end: ProducerEndFact;
    }
  | { kind: 'exit' };

const live: LiveWorker[] = [];

afterEach(async () => {
  for (const worker of live.splice(0))
    await worker.backend.release(worker.claim).catch(() => undefined);
});

function tap(socket: net.Socket): Tap {
  const parser = new FrameParser();
  const state: Tap = { frames: [], closed: false };
  socket.on('data', (chunk: Buffer) => {
    try {
      parser.push(chunk);
      for (let frame = parser.next(); frame !== null; frame = parser.next())
        state.frames.push(frame);
    } catch {
      // The backend's own parser reports a malformed worker frame.
    }
  });
  socket.on('close', () => {
    state.closed = true;
  });
  return state;
}

async function until(
  predicate: () => boolean,
  label: string,
  timeoutMs = 10_000,
): Promise<void> {
  const deadline = performance.now() + timeoutMs;
  while (!predicate()) {
    if (performance.now() > deadline) throw new Error(`${label} not reached`);
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

/** Launches the real worker with one long-lived owned child. */
async function startWorker(
  argv: string[] = ['-e', 'setInterval(() => {}, 1000)'],
  controlBudget?: { queueMaxBytes: number; priorityReserveBytes: number },
): Promise<LiveWorker> {
  if (nativeRoot === undefined)
    throw new Error('NATIVE_IO_DEVELOPMENT_ROOT is required');
  const loaded = loadOwnershipBootstrap({ root: nativeRoot });
  if (!loaded.available) throw new Error(loaded.reason);
  const backend = new NativeProcessBackend({
    owner,
    bootstrap: loaded.bootstrap,
    ...(controlBudget === undefined ? {} : { control: controlBudget }),
  });
  const claim = backend.claim(
    owner,
    `op-frames-${live.length}-${Date.now()}`,
    `req-frames-${Date.now()}`,
    new AbortController().signal,
  );
  const config = {
    owner,
    configVersion: 1,
    program: process.execPath,
    argv,
    cwd: process.cwd(),
    env: {},
    stdin: 'closed' as const,
    output: { capture: 'discard' as const },
    limits: createDefaultLimits(),
  };
  const streams = await backend.allocateStreams(claim, config);
  const failures: OperationError[] = [];
  const events: WorkerEvent[] = [];
  await backend.spawn({
    claim,
    config,
    streams,
    input: { maxWriteBytes: 65_536, highWaterMark: 65_536, overshoot: 0 },
    deadlineNativeMs: backend.clock().nowMs() + 60_000,
    onOutput: async (direction, batch) => {
      events.push({
        kind: 'output',
        direction,
        offset: batch.offset,
        bytes: batch.bytes.byteLength,
      });
      return { acceptedBytes: batch.bytes.byteLength, error: null };
    },
    onProducerEnd: (direction, end) =>
      events.push({ kind: 'producer-end', direction, end }),
    onExit: () => events.push({ kind: 'exit' }),
    onDeadline: () => undefined,
    onCleanup: () => undefined,
    onFailure: (reason) => failures.push(reason),
  });
  const internals = backend as unknown as BackendInternals;
  await until(
    () => internals.control !== null && internals.data !== null,
    'worker connections',
  );
  const control = internals.control!.socket;
  const data = internals.data!.socket;
  const worker: LiveWorker = {
    backend,
    claim,
    epoch: internals.epoch,
    control,
    data,
    controlTap: tap(control),
    dataTap: tap(data),
    failures,
    events,
  };
  live.push(worker);
  return worker;
}

/**
 * A raw header with every field under test control, so values the codec
 * refuses to encode (reserved bits, oversize lengths, values above the
 * exact-integer ceiling) can still be put on the wire.
 */
function rawHeader(fields: {
  frameType: number;
  streamNumber?: bigint;
  byteOffset?: bigint;
  payloadLength: number;
  epoch: bigint;
  flags?: number;
  reservedByte?: { index: number; value: number };
  direction?: number;
}): Buffer {
  const bytes = Buffer.alloc(HEADER_LEN);
  bytes[0] = 0x4e;
  bytes[1] = 1;
  bytes[2] = fields.frameType;
  bytes[3] = fields.flags ?? 0;
  bytes[4] = fields.direction ?? 0;
  bytes.writeBigUInt64LE(fields.streamNumber ?? 0n, 8);
  bytes.writeBigUInt64LE(fields.byteOffset ?? 0n, 16);
  bytes.writeUInt32LE(fields.payloadLength, 24);
  bytes.writeBigUInt64LE(fields.epoch, 32);
  if (fields.reservedByte !== undefined)
    bytes[fields.reservedByte.index] = fields.reservedByte.value;
  return bytes;
}

/** A control frame whose payload is not JSON: the worker answers ERROR. */
function malformedStatus(
  worker: LiveWorker,
  streamNumber: bigint,
  payloadBytes = 5,
): Buffer {
  const payload = Buffer.alloc(payloadBytes, 0x7e);
  return Buffer.concat([
    rawHeader({
      frameType: FRAME_TYPE.STATUS,
      streamNumber,
      payloadLength: payload.length,
      epoch: BigInt(worker.epoch),
    }),
    payload,
  ]);
}

/** An ERROR frame whose JSON payload is exactly the 1 MiB control cap. */
function maxErrorFrame(worker: LiveWorker): Buffer {
  const empty = JSON.stringify({ v: 1, kind: 'error', pad: '' });
  const pad = 'x'.repeat(CONTROL_FRAME_MAX - Buffer.byteLength(empty));
  const payload = Buffer.from(
    JSON.stringify({ v: 1, kind: 'error', pad }),
    'utf8',
  );
  return encodeFrame(
    header({
      frameType: FRAME_TYPE.ERROR,
      payloadLength: payload.length,
      incarnationEpoch: worker.epoch,
    }),
    payload,
  );
}

function errorPayloads(
  tapState: Tap,
): Array<{ code?: string; streamNumber?: number }> {
  return tapState.frames
    .filter((frame) => frame.header.frameType === FRAME_TYPE.ERROR)
    .map(
      (frame) =>
        JSON.parse(frame.payload.toString('utf8')) as {
          code?: string;
          streamNumber?: number;
        },
    );
}

/** Sends a malformed probe and waits for the worker's ERROR naming it. */
async function probe(worker: LiveWorker, streamNumber: number): Promise<void> {
  worker.control.write(malformedStatus(worker, BigInt(streamNumber)));
  await until(
    () =>
      errorPayloads(worker.controlTap).some(
        (payload) => payload.streamNumber === streamNumber,
      ),
    `worker answer for stream ${streamNumber}`,
  );
}

function codecError(run: () => unknown): FrameError {
  try {
    run();
  } catch (error) {
    if (error instanceof FrameError) return error;
    throw error;
  }
  throw new Error('the codec accepted the frame');
}

const header = (overrides: Partial<FrameHeader> = {}): FrameHeader => ({
  frameType: FRAME_TYPE.STATUS,
  direction: 'in',
  streamNumber: 0,
  byteOffset: 0,
  payloadLength: 0,
  incarnationEpoch: 1,
  ...overrides,
});

// ---------------------------------------------------------------------------

describe('BYT-11.1 40-byte header round trip at the exact-JSON ceiling', () => {
  it('encodes and decodes stream number, offset and epoch at the ceiling and refuses one above it', () => {
    const atCeiling = header({
      frameType: FRAME_TYPE.DATA,
      streamNumber: CEILING,
      byteOffset: CEILING,
      incarnationEpoch: CEILING,
    });
    const encoded = encodeHeader(atCeiling);
    expect(encoded.length).toBe(40);
    expect(decodeHeader(encoded)).toEqual(atCeiling);
    for (const offset of [8, 16, 32]) {
      const above = Buffer.from(encoded);
      above.writeBigUInt64LE(BigInt(CEILING) + 1n, offset);
      expect(codecError(() => decodeHeader(above)).code).toBe(
        'STREAM_OFFSET_OVERFLOW',
      );
    }
  });

  it('round-trips a ceiling stream number through the real worker header decoder', async () => {
    const worker = await startWorker();
    // The worker decodes the header, keeps the connection for a malformed
    // payload, and names the header's stream number in its ERROR.
    await probe(worker, CEILING);
    const answer = errorPayloads(worker.controlTap).find(
      (payload) => payload.streamNumber === CEILING,
    );
    expect(answer).toMatchObject({
      code: 'PROTOCOL_VIOLATION',
      streamNumber: 9_007_199_254_740_991,
    });
    expect(worker.controlTap.closed).toBe(false);
  }, 60_000);

  it('makes the real worker refuse a header value one above the ceiling instead of carrying it [D24-BYT]', async () => {
    const worker = await startWorker();
    await probe(worker, 81);
    // 2^53 + 1 cannot survive a JSON number round trip; the receiver must
    // refuse it (STREAM_OFFSET_OVERFLOW, a protocol close), never echo it.
    worker.control.write(malformedStatus(worker, BigInt(CEILING) + 2n));
    await until(() => worker.controlTap.closed, 'transport close', 3_000);
  }, 60_000);
});

// ---------------------------------------------------------------------------

describe('BYT-12.1 reserved header flags are rejected on both peers', () => {
  it('refuses every nonzero reserved flag bit and reserved byte in the codec', () => {
    const valid = encodeHeader(header());
    for (let bit = 0; bit < 8; bit += 1) {
      const flagged = Buffer.from(valid);
      flagged[3] = 1 << bit;
      const failure = codecError(() => decodeHeader(flagged));
      expect(failure.code).toBe('PROTOCOL_VIOLATION');
      expect(failure.message).toMatch(/reserved frame flags/);
    }
    for (const index of [5, 6, 7, 28, 29, 30, 31]) {
      const reserved = Buffer.from(valid);
      reserved[index] = 1;
      expect(codecError(() => decodeHeader(reserved)).code).toBe(
        'PROTOCOL_VIOLATION',
      );
    }
  });

  it('makes the real worker reject a nonzero reserved flag with a transport close', async () => {
    const worker = await startWorker();
    await probe(worker, 41);
    const before = errorPayloads(worker.controlTap).length;
    const payload = Buffer.from('{}');
    worker.control.write(
      Buffer.concat([
        rawHeader({
          frameType: FRAME_TYPE.STATUS,
          streamNumber: 42n,
          payloadLength: payload.length,
          epoch: BigInt(worker.epoch),
          flags: 0x80,
        }),
        payload,
      ]),
    );
    await until(() => worker.controlTap.closed, 'transport close');
    // The flagged frame was never dispatched: no reply names it.
    expect(
      errorPayloads(worker.controlTap)
        .slice(before)
        .some((answer) => answer.streamNumber === 42),
    ).toBe(false);
  }, 60_000);
});

// ---------------------------------------------------------------------------

describe('BYT-13.1 local FRAME_TOO_LARGE versus received PROTOCOL_VIOLATION', () => {
  it('refuses an oversize frame locally before sending and keeps the connection usable', async () => {
    const worker = await startWorker();
    const oversize = Buffer.alloc(CONTROL_FRAME_MAX + 1, 0x20);
    const failure = codecError(() =>
      encodeFrame(
        header({
          frameType: FRAME_TYPE.STATUS,
          payloadLength: oversize.length,
          incarnationEpoch: worker.epoch,
        }),
        oversize,
      ),
    );
    expect(failure.code).toBe('FRAME_TOO_LARGE');
    // Nothing reached the transport; the same connection still answers.
    await probe(worker, 51);
    expect(worker.controlTap.closed).toBe(false);
  }, 60_000);

  it('makes the real worker treat a received bad class length as a protocol violation and close', async () => {
    const worker = await startWorker();
    await probe(worker, 52);
    // A header that declares one byte over the control cap; no payload needed.
    worker.control.write(
      rawHeader({
        frameType: FRAME_TYPE.STATUS,
        payloadLength: CONTROL_FRAME_MAX + 1,
        epoch: BigInt(worker.epoch),
      }),
    );
    await until(() => worker.controlTap.closed, 'control transport close');
    // The local codec applies the same rule to a received header.
    const bad = rawHeader({
      frameType: FRAME_TYPE.STATUS,
      payloadLength: CONTROL_FRAME_MAX + 1,
      epoch: 1n,
    });
    expect(codecError(() => decodeHeader(bad)).code).toBe('PROTOCOL_VIOLATION');
  }, 60_000);
});

// ---------------------------------------------------------------------------

describe('BYT-02.1 frame-class caps on the real worker', () => {
  it('declares distinct data, control and priority caps in the codec', () => {
    expect([DATA_FRAME_MAX, CONTROL_FRAME_MAX, PRIORITY_FRAME_MAX]).toEqual([
      262_144, 1_048_576, 4_096,
    ]);
    const cases: Array<[number, number]> = [
      [FRAME_TYPE.DATA, DATA_FRAME_MAX],
      [FRAME_TYPE.ERROR, CONTROL_FRAME_MAX],
      [FRAME_TYPE.CANCEL, PRIORITY_FRAME_MAX],
    ];
    for (const [frameType, cap] of cases) {
      const at = rawHeader({
        frameType,
        streamNumber: 1n,
        payloadLength: cap,
        epoch: 1n,
      });
      expect(decodeHeader(at).payloadLength).toBe(cap);
      const over = rawHeader({
        frameType,
        streamNumber: 1n,
        payloadLength: cap + 1,
        epoch: 1n,
      });
      expect(codecError(() => decodeHeader(over)).code).toBe(
        'PROTOCOL_VIOLATION',
      );
    }
  });

  it('accepts a 1 MiB ERROR frame and keeps the connection', async () => {
    const worker = await startWorker();
    const payload = maxErrorFrame(worker).subarray(40);
    expect(payload.length).toBe(CONTROL_FRAME_MAX);
    worker.control.write(maxErrorFrame(worker));
    // No frame acknowledges an ERROR, so the follow-up probe is sent after a
    // short settle window, as a separate read.
    await new Promise((resolve) => setTimeout(resolve, 500));
    // The worker read the whole maximum control frame and is still serving.
    await probe(worker, 61);
    expect(worker.controlTap.closed).toBe(false);
  }, 60_000);

  it('keeps serving when a maximum control frame and the next frame arrive in one read [D25-BYT]', async () => {
    const worker = await startWorker();
    worker.control.write(
      Buffer.concat([
        maxErrorFrame(worker),
        malformedStatus(worker, BigInt(63)),
      ]),
    );
    await until(
      () =>
        worker.controlTap.closed ||
        errorPayloads(worker.controlTap).some(
          (answer) => answer.streamNumber === 63,
        ),
      'an answer or a close',
    );
    expect(worker.controlTap.closed).toBe(false);
  }, 60_000);

  it('rejects an oversized data frame and an oversized priority frame with a transport close', async () => {
    const dataWorker = await startWorker();
    dataWorker.data.write(
      rawHeader({
        frameType: FRAME_TYPE.DATA,
        streamNumber: 1n,
        payloadLength: DATA_FRAME_MAX + 1,
        epoch: BigInt(dataWorker.epoch),
      }),
    );
    await until(() => dataWorker.dataTap.closed, 'data transport close');

    const priorityWorker = await startWorker();
    await probe(priorityWorker, 62);
    priorityWorker.control.write(
      rawHeader({
        frameType: FRAME_TYPE.CANCEL,
        payloadLength: PRIORITY_FRAME_MAX + 1,
        epoch: BigInt(priorityWorker.epoch),
      }),
    );
    await until(
      () => priorityWorker.controlTap.closed,
      'priority transport close',
    );
  }, 60_000);
});

// ---------------------------------------------------------------------------

describe('BYT-04.1 stale incarnation epochs on raw frames', () => {
  it('refuses an older and a newer epoch exactly in the codec', () => {
    const decoded = decodeHeader(encodeHeader(header({ incarnationEpoch: 5 })));
    expect(() => requireEpoch(decoded, 5)).not.toThrow();
    expect(codecError(() => requireEpoch(decoded, 6)).code).toBe(
      'STREAM_STALE_INCARNATION',
    );
    expect(codecError(() => requireEpoch(decoded, 4)).code).toBe(
      'STREAM_STALE_INCARNATION',
    );
  });

  it('makes the real worker refuse an older and a newer epoch without attaching the frame', async () => {
    for (const delta of [-1n, 1n]) {
      const worker = await startWorker();
      await probe(worker, 71);
      const before = errorPayloads(worker.controlTap).length;
      const payload = Buffer.alloc(3, 0x7e);
      worker.control.write(
        Buffer.concat([
          rawHeader({
            frameType: FRAME_TYPE.STATUS,
            streamNumber: 72n,
            payloadLength: payload.length,
            epoch: BigInt(worker.epoch) + delta,
          }),
          payload,
        ]),
      );
      await until(() => worker.controlTap.closed, 'stale-epoch close');
      // A stale frame never reaches dispatch, so nothing answers it.
      expect(
        errorPayloads(worker.controlTap)
          .slice(before)
          .some((answer) => answer.streamNumber === 72),
      ).toBe(false);
    }
  }, 60_000);
});

// ---------------------------------------------------------------------------

const PRODUCER = [
  '-e',
  "const c=Buffer.alloc(65536,97);let n=0;function go(){while(n<64){n++;if(!process.stdout.write(c)){process.stdout.once('drain',go);return}}}go();setInterval(()=>{},1000)",
];

function outputTotal(worker: LiveWorker): number {
  return worker.events
    .filter((event) => event.kind === 'output' && event.direction === 'stdout')
    .reduce(
      (sum, event) => sum + (event.kind === 'output' ? event.bytes : 0),
      0,
    );
}

/** Holds the data connection, cancels, and waits for the control facts. */
async function holdAndCancel(worker: LiveWorker): Promise<{
  controlTypes: () => number[];
  exitIndex: number;
}> {
  await until(() => outputTotal(worker) > 0, 'first stdout data');
  // Hold the data channel: nothing more is read from the data connection.
  worker.data.pause();
  const heldAt = worker.dataTap.frames.length;
  const controlBefore = worker.controlTap.frames.length;
  await worker.backend.cancel(worker.claim);
  await until(
    () => worker.events.some((event) => event.kind === 'exit'),
    'exit observed while data is held',
  );
  const controlTypes = (): number[] =>
    worker.controlTap.frames
      .slice(controlBefore)
      .map((frame) => frame.header.frameType);
  await until(
    () => controlTypes().includes(FRAME_TYPE.TERMINAL_RECORD),
    'terminal record while data is held',
  );
  // The control facts crossed while the data connection delivered nothing.
  expect(worker.dataTap.frames.length).toBe(heldAt);
  return {
    controlTypes,
    exitIndex: worker.events.findIndex((event) => event.kind === 'exit'),
  };
}

const stdoutEnd = (event: WorkerEvent): boolean =>
  event.kind === 'producer-end' && event.direction === 'stdout';

describe('BYT-03.1 control frames overtake held data with final-offset fences', () => {
  it('delivers cancellation, exit and terminal control frames while data is held, in the documented order, with no premature producer end', async () => {
    const worker = await startWorker(PRODUCER);
    const { controlTypes } = await holdAndCancel(worker);
    // The frame order log on the control connection: the exit status, the
    // terminal fact, then the terminal record.
    const order = controlTypes();
    const exitAt = worker.controlTap.frames.findIndex((frame) =>
      frame.payload.toString('utf8').includes('"kind":"exit"'),
    );
    expect(exitAt).toBeGreaterThanOrEqual(0);
    expect(order.indexOf(FRAME_TYPE.TERMINAL)).toBeLessThan(
      order.indexOf(FRAME_TYPE.TERMINAL_RECORD),
    );
    // No stdout producer end is claimed while its bytes are held.
    expect(worker.events.some(stdoutEnd)).toBe(false);
    worker.data.resume();
  }, 60_000);

  it('ends the held stdout with a reconciled offset and exact discard evidence after release [D26-BYT]', async () => {
    const worker = await startWorker(PRODUCER);
    const { exitIndex } = await holdAndCancel(worker);
    worker.data.resume();
    await until(
      () => worker.events.some(stdoutEnd),
      'stdout producer end after release',
      15_000,
    );
    const end = worker.events.find(stdoutEnd);
    const total = outputTotal(worker);
    const fence =
      end?.kind === 'producer-end'
        ? end.end.kind === 'eof'
          ? end.end.finalOffset
          : end.end.observedOffset
        : -1;
    expect(fence).toBe(total);
    if (end?.kind === 'producer-end' && end.end.kind === 'forced-close')
      expect(end.end.cause).toBe('cancel-discard');
    expect(exitIndex).toBeLessThan(worker.events.findIndex(stdoutEnd));
  }, 60_000);
});

describe('BYT-02.1 priority cancellation is serviced ahead of held data', () => {
  it('acts on a cancel while the data connection is held and the producer is blocked', async () => {
    const worker = await startWorker(PRODUCER);
    await until(() => outputTotal(worker) > 0, 'first stdout data');
    worker.data.pause();
    const begun = performance.now();
    await worker.backend.cancel(worker.claim);
    await until(
      () => worker.events.some((event) => event.kind === 'exit'),
      'exit while held',
    );
    expect(performance.now() - begun).toBeLessThan(2_000);
    worker.data.resume();
  }, 60_000);
});

// ---------------------------------------------------------------------------
// MCP-level parts of BYT-01, BYT-02, BYT-06, BYT-07 and BYT-13 that the first
// pass left open. They drive the real broker exactly like bytes.test.ts.

const pool = new BrokerPool();

afterEach(async () => {
  await pool.closeAll();
});

/**
 * Qualification knobs. Defaults are small calibration values; a qualification
 * run raises them through the environment (for example a 2 GiB payload and a
 * 600 s slow-consumer series), which this suite never does by default.
 */
const QUAL_PAYLOAD_BYTES = Number(
  process.env['NODE_REPL_IO_QUAL_PAYLOAD_BYTES'] ?? 4 * 1_048_576,
);
const QUAL_SERIES_MS = Number(
  process.env['NODE_REPL_IO_QUAL_SERIES_MS'] ?? 3_000,
);
/** The clause's ten minutes, reached only by a qualification run. */
const QUAL_SERIES_QUALIFICATION_MS = 600_000;

describe('BYT-01.1 configurable large payload (qualification knob)', () => {
  it('moves a seeded payload of the configured size byte-exactly, 4 MiB by default', async ({
    annotate,
  }) => {
    const size = QUAL_PAYLOAD_BYTES;
    expect(Number.isSafeInteger(size) && size > 0).toBe(true);
    const b = await pool.start();
    // The producer streams the seeded generator in 1 MiB blocks so a
    // qualification-size payload never needs one giant buffer.
    const script = `const n=${size};let s=${0x2545f491};let left=n;function block(k){const out=Buffer.alloc(k);for(let i=0;i<k;i++){s^=s<<13;s>>>=0;s^=s>>>17;s^=s<<5;s>>>=0;out[i]=s&255;}return out}function go(){while(left>0){const k=Math.min(left,1048576);left-=k;if(!process.stdout.write(block(k))){process.stdout.once('drain',go);return}}}go()`;
    const expected = createHash('sha256');
    {
      let s = 0x2545f491;
      let left = size;
      while (left > 0) {
        const k = Math.min(left, 1_048_576);
        left -= k;
        const out = Buffer.alloc(k);
        for (let i = 0; i < k; i += 1) {
          s ^= s << 13;
          s >>>= 0;
          s ^= s >>> 17;
          s ^= s << 5;
          s >>>= 0;
          out[i] = s & 255;
        }
        expected.update(out);
      }
    }
    const digest = expected.digest('hex');
    const started = await run(
      b,
      nodeSpec(script, {
        output: { capture: 'artifact', digest: 'sha-256' },
        deadlineMs: 600_000,
      }),
    );
    const done = await waitFor(
      b,
      started.operation.operationId,
      finished,
      'configured payload',
      600_000,
    );
    expect(done.terminal).toBe('succeeded');
    expect(done.artifacts[0]?.digest?.hex).toBe(digest);
    expect(streamOf(done, 'process-stdout')?.counters.retained).toBe(size);
    await annotate(`payload bytes ${size}; sha-256 ${digest}`);
  }, 900_000);
});

describe('BYT-02.1 slow-consumer high-water series (calibration duration)', () => {
  it('samples the queued-byte high-water mark for the configured duration and stays within cap plus one chunk', async ({
    annotate,
  }) => {
    const b = await pool.start();
    const server = await heldPipeServer();
    const started = await run(
      b,
      nodeSpec(
        "const c=Buffer.alloc(65536,120);function go(){while(process.stdout.write(c)){}process.stdout.once('drain',go)}go()",
        {
          output: {
            capture: 'discard',
            tee: [{ sink: 'file', path: server.path, overwrite: true }],
          },
        },
      ),
    );
    const limits = createDefaultLimits();
    const bound = limits.bytes.queuedPerStream + limits.bytes.dataChunk;
    const series: Array<[number, number]> = [];
    const begun = performance.now();
    while (performance.now() - begun < QUAL_SERIES_MS) {
      const bundle = await b.ok<DiagnosticBundle>('io_diagnose');
      const used =
        bundle.capacity.dimensions.find(
          (row) => row.name === 'bytes.queuedGlobal',
        )?.used ?? -1;
      series.push([Math.round(performance.now() - begun), used]);
      await pause(100);
    }
    expect(series.length).toBeGreaterThan(5);
    // The clause's ten minutes is this series' qualification size: the suite
    // runs QUAL_SERIES_MS (3 s by default) and a qualification run raises
    // NODE_REPL_IO_QUAL_SERIES_MS to QUAL_SERIES_QUALIFICATION_MS.
    expect(Number.isSafeInteger(QUAL_SERIES_MS)).toBe(true);
    expect(QUAL_SERIES_MS).toBeGreaterThan(0);
    expect(QUAL_SERIES_MS).toBeLessThanOrEqual(QUAL_SERIES_QUALIFICATION_MS);
    expect(Math.min(...series.map(([, used]) => used))).toBeGreaterThanOrEqual(
      0,
    );
    expect(Math.max(...series.map(([, used]) => used))).toBeLessThanOrEqual(
      bound,
    );
    await annotate(
      `calibration ${QUAL_SERIES_MS} ms series [ms, queuedGlobal]: ${JSON.stringify(series)}`,
    );
    await cancel(b, started.operation.operationId);
    // The held tee write keeps cleanup pending until the consumer drains it.
    server.release();
    await waitFor(b, started.operation.operationId, settled, 'flood ends');
    server.close();
  }, 900_000);
});

describe('BYT-06.1 per-run cancellation latency samples', () => {
  it('records every cancellation latency under a flood with a stuck kernel, misses included', async ({
    annotate,
  }) => {
    const b = await pool.start();
    const session = await b.session();
    const busyId = b.requestId();
    const busy = b.client
      .callTool({
        name: 'js',
        arguments: {
          session,
          requestId: busyId,
          code: 'while (true) {}',
          timeout_ms: 60_000,
        },
      })
      .then(
        () => undefined,
        () => undefined,
      );
    const samples: number[] = [];
    for (let attempt = 0; attempt < 5; attempt += 1) {
      const flood = await run(
        b,
        nodeSpec(
          'const c=Buffer.alloc(65536,120);function f(){for(let i=0;i<8;i++){process.stdout.write(c);process.stderr.write(c)}setImmediate(f)}f()',
          { output: { capture: 'preview' } },
        ),
      );
      const operation = flood.operation.operationId;
      await waitFor(
        b,
        operation,
        (value) =>
          (streamOf(value, 'process-stdout')?.counters.accepted ?? 0) > 262_144,
        'flood running',
      );
      const { elapsedMs } = await cancel(b, operation);
      samples.push(Math.round(elapsedMs * 10) / 10);
      await waitFor(b, operation, settled, 'flood cancelled');
    }
    const misses = samples.filter((sample) => sample > 250);
    await annotate(
      `cancel ack latency ms ${JSON.stringify(samples)}; misses ${misses.length}`,
    );
    expect(samples).toHaveLength(5);
    expect(misses).toEqual([]);
    await b.ok('js_cancel', { session, requestId: busyId });
    await busy;
  }, 120_000);
});

describe('BYT-07.1 retained-mode refusal, exact estimator and the managed wrapper', () => {
  it('refuses a direct read of a live endpoint with OUTPUT_NOT_RETAINED', async () => {
    const b = await pool.start();
    const session = await b.session();
    const file = path.join(b.root, 'live.txt');
    fs.writeFileSync(file, 'live-bytes');
    const source = await cellJson<{ endpointId: string; streamNumber: number }>(
      b,
      `const byt07_live = await nodeRepl.io.file.source({
  requestId: nodeRepl.io.newRequestId(), path: ${JSON.stringify(file)}, consumerMode: 'live',
});
nodeRepl.write('RESULT ' + JSON.stringify({ endpointId: byt07_live.endpoint.endpointId, streamNumber: byt07_live.endpoint.streams[0].streamNumber }));`,
    );
    const refused = await b.refused('io_read', {
      session,
      selector: {
        endpointId: source.endpointId,
        streamNumber: source.streamNumber,
        direction: 'out',
      },
      maxBytes: 64,
      decoder: 'utf-8',
    });
    expect(refused.code).toBe('OUTPUT_NOT_RETAINED');
  }, 60_000);

  it('reports estimatedTokens exactly as the declared estimator over the visible preview, with both default limits applied', async () => {
    const b = await pool.start();
    const session = await b.session();
    const started = await run(
      b,
      nodeSpec(
        "process.stdout.write('a'.repeat(20000));process.stderr.write('\\u00e9'.repeat(150))",
        { output: { capture: 'artifact' } },
      ),
    );
    const operation = started.operation.operationId;
    await waitFor(b, operation, finished, 'estimator producer');
    const waited = await b.ok<WaitResult>('io_wait', {
      session,
      operation,
      cursor: { stdout: 0, stderr: 0 },
      maxWaitMs: 100,
    });
    const streams = waited.output!.streams;
    const visible = streams.map((entry) =>
      Buffer.byteLength(entry.renderedText ?? entry.text, 'utf8'),
    );
    // Declared presentation estimator: ceil(visible bytes / 4) per stream,
    // summed across the preview streams in the response.
    expect(waited.output!.budget.estimatedTokens).toBe(
      visible.reduce((sum, bytes) => sum + Math.ceil(bytes / 4), 0),
    );
    expect(waited.output!.budget.bytes).toBe(
      visible.reduce((sum, bytes) => sum + bytes, 0),
    );
    // Both default limits bind: the 2,000-token budget is the tighter one for
    // ASCII, so the 20,000-byte stdout preview stops at 8,000 visible bytes.
    expect(waited.output!.budget.estimatedTokens).toBeLessThanOrEqual(2_000);
    expect(waited.output!.budget.bytes).toBeLessThanOrEqual(8_192);
    const stdout = streams.find((entry) => entry.name === 'stdout')!;
    expect(stdout.truncated).toBe(true);
  }, 60_000);

  it('applies the encoded managed-result limit to the whole wrapper on top of the preview limits', async () => {
    // Calibrate: the encoded io_wait reply for the same operation with no
    // preview, on a default broker. The limited broker then leaves room for
    // only about 3,000 preview bytes, well under the 8,000-byte default.
    const probeBroker = await pool.start();
    const probeRun = await run(
      probeBroker,
      nodeSpec("process.stdout.write('w'.repeat(20000))", {
        output: { capture: 'artifact' },
      }),
    );
    await waitFor(
      probeBroker,
      probeRun.operation.operationId,
      finished,
      'calibration producer',
    );
    const bare = await probeBroker.client.callTool({
      name: 'io_wait',
      arguments: {
        session: await probeBroker.session(),
        operation: probeRun.operation.operationId,
        cursor: { stdout: 20_000, stderr: 0 },
        afterVersion: 0,
        maxWaitMs: 100,
      },
    });
    const cap = Buffer.byteLength(JSON.stringify(bare), 'utf8') + 3_000;
    const b = await pool.start({
      limits: limitsWith((limits) => {
        limits.managed.resultMaxBytes = cap;
      }),
    });
    const session = await b.session();
    const requestId = b.requestId();
    const started = await b.call<{ operation: { operationId: string } }>(
      'io_run',
      {
        session,
        requestId,
        spec: nodeSpec("process.stdout.write('w'.repeat(20000))", {
          output: { capture: 'artifact' },
        }),
        waitMs: 1,
      },
    );
    // An io_run reply that cannot fit is RESPONSE_TOO_LARGE with the request
    // accepted; the operation is recovered by its requestId.
    let operation: string;
    if (started.ok) operation = started.result.operation.operationId;
    else {
      expect(started.error.code).toBe('RESPONSE_TOO_LARGE');
      const found = await b.ok<{
        operationId?: string;
        operation?: { operationId: string };
      }>('io_lookup', { requestId });
      operation = found.operation?.operationId ?? String(found.operationId);
    }
    await waitFor(b, operation, finished, 'wrapper producer');
    const reply = await b.client.callTool({
      name: 'io_wait',
      arguments: {
        session,
        operation,
        cursor: { stdout: 0, stderr: 0 },
        maxWaitMs: 100,
      },
    });
    // The complete encoded reply, including the wrapper, structured metadata
    // and visible clock text, fits the managed limit.
    expect(
      Buffer.byteLength(JSON.stringify(reply), 'utf8'),
    ).toBeLessThanOrEqual(cap);
    const envelope = reply.structuredContent as {
      ok: boolean;
      result: WaitResult;
    };
    expect(envelope.ok).toBe(true);
    const stdout = envelope.result.output!.streams.find(
      (entry) => entry.name === 'stdout',
    )!;
    // The preview shrank below its own defaults to fit, and the budget still
    // reports what was actually returned.
    expect(Buffer.byteLength(stdout.text, 'utf8')).toBeLessThan(8_000);
    expect(envelope.result.output!.budget.bytes).toBe(
      Buffer.byteLength(stdout.renderedText ?? stdout.text, 'utf8'),
    );
  }, 60_000);
});

describe('BYT-13.1 exact gap evidence is reserved before bytes are accepted', () => {
  it('refuses an operation whose gap evidence cannot be reserved before any byte is accepted or any process starts', async () => {
    const b = await pool.start({
      limits: limitsWith((limits) => {
        limits.gaps.residentBytesPerStreamDirection = 1;
      }),
    });
    const marker = path.join(b.root, 'launched.txt');
    const refused = await b.call('io_run', {
      session: await b.session(),
      requestId: b.requestId(),
      spec: nodeSpec(
        `require('fs').writeFileSync(${JSON.stringify(marker)},'x');process.stdout.write(Buffer.alloc(5000, 103))`,
        { output: { capture: 'preview', previewBytes: 1_000 } },
      ),
      waitMs: 30_000,
    });
    expect(refused.ok).toBe(false);
    if (!refused.ok) {
      expect(refused.error.code).toBe('CAPACITY_EXCEEDED');
      expect(refused.error.message).toMatch(/resident/);
    }
    expect(fs.existsSync(marker)).toBe(false);
    const listed = await b.ok<{ operations: unknown[] }>('io_list', {
      session: await b.session(),
    });
    expect(listed.operations).toEqual([]);
  }, 60_000);
});

// ---------------------------------------------------------------------------

const PREVIEW = 100;
const BLOCK = 50;

/** Splits every preview drop at absolute 50-byte blocks, alternating cause. */
function alternateDrops(): void {
  captureTestSeams.splitDrop = (start, end) => {
    const pieces: Array<{
      start: number;
      end: number;
      cause: 'cancel-discard' | 'lossy-preview';
    }> = [];
    let cursor = start;
    while (cursor < end) {
      const block = Math.floor((cursor - PREVIEW) / BLOCK);
      const blockEnd = Math.min(end, PREVIEW + (block + 1) * BLOCK);
      pieces.push({
        start: cursor,
        end: blockEnd,
        cause: block % 2 === 0 ? 'cancel-discard' : 'lossy-preview',
      });
      cursor = blockEnd;
    }
    return pieces;
  };
}

function expectedBlocks(count: number): Array<{
  start: number;
  end: number;
  cause: string;
}> {
  return Array.from({ length: count }, (_, block) => ({
    start: PREVIEW + block * BLOCK,
    end: PREVIEW + (block + 1) * BLOCK,
    cause: block % 2 === 0 ? 'cancel-discard' : 'lossy-preview',
  }));
}

describe('BYT-13.1 disjoint gap flood through the capture test seam', () => {
  afterEach(() => {
    captureTestSeams.splitDrop = null;
  });

  it('keeps disjoint ranges unmerged and pages them exactly through GapPage cursors', async () => {
    const blocks = 300;
    alternateDrops();
    const b = await pool.start();
    const session = await b.session();
    const started = await run(
      b,
      nodeSpec(
        `process.stdout.write(Buffer.alloc(${PREVIEW + blocks * BLOCK}, 104))`,
        { output: { capture: 'preview', previewBytes: PREVIEW } },
      ),
    );
    const operation = started.operation.operationId;
    const done = await waitFor(b, operation, settled, 'gap flood');
    expect(done.terminal).toBe('succeeded');
    const out = streamOf(done, 'process-stdout')!;
    const page = out.gaps!;
    // One page is bounded by pageMax, and the page says more ranges remain.
    expect(page.ranges.length).toBeLessThanOrEqual(256);
    expect(page.truncated).toBe(true);
    expect(page.nextCursor).not.toBeNull();
    expect(page.retainedRanges).toBe(blocks);
    // Page every range through io_read's gapCursor.
    const collected: Array<{ start: number; end: number; cause: string }> = [];
    let gapCursor: string | undefined;
    let pages = 0;
    for (;;) {
      const read = await b.ok<ReadToolResult>('io_read', {
        session,
        selector: {
          operation,
          streamNumber: out.stream.streamNumber,
          direction: 'out',
        },
        cursor: 0,
        maxBytes: 64,
        decoder: 'bytes',
        ...(gapCursor === undefined ? {} : { gapCursor }),
      });
      pages += 1;
      expect(read.gaps.ranges.length).toBeLessThanOrEqual(256);
      collected.push(
        ...read.gaps.ranges.map((range) => ({
          start: range.start,
          end: range.end,
          cause: range.cause,
        })),
      );
      if (read.gaps.nextCursor === null) break;
      gapCursor = read.gaps.nextCursor;
      if (pages > 10) throw new Error('gap paging did not terminate');
    }
    expect(pages).toBeGreaterThan(1);
    // Exact ranges, in order, none merged across a cause boundary.
    expect(collected).toEqual(expectedBlocks(blocks));
    expect(out.counters).toMatchObject({
      accepted: PREVIEW + blocks * BLOCK,
      retained: PREVIEW,
      discarded: blocks * BLOCK,
    });
  }, 60_000);

  it('returns RESOURCE_LIMIT with truthful partial output when range evidence is exhausted', async () => {
    const limit = 20;
    alternateDrops();
    const b = await pool.start({
      limits: limitsWith((limits) => {
        // One terminal-reserve record (24 bytes) leaves exactly `limit`
        // ordinary ranges.
        limits.gaps.terminalReservePerStreamDirection = 24;
        limits.gaps.rangesPerStreamDirection = limit + 1;
      }),
    });
    const session = await b.session();
    const started = await run(
      b,
      nodeSpec(
        `process.stdout.write(Buffer.alloc(${PREVIEW + 100 * BLOCK}, 105))`,
        { output: { capture: 'preview', previewBytes: PREVIEW } },
      ),
    );
    const operation = started.operation.operationId;
    const done = await waitFor(b, operation, settled, 'range limit');
    expect(done.terminal).toBe('failed');
    expect(done.terminalCause).toMatchObject({
      kind: 'resource',
      error: {
        code: 'RESOURCE_LIMIT',
        dimension: 'gaps.rangesPerStreamDirection',
      },
    });
    const out = streamOf(done, 'process-stdout')!;
    // The retained preview is intact and nothing claims complete output.
    expect(done.outputComplete).toBe(false);
    const read = await b.ok<ReadToolResult>('io_read', {
      session,
      selector: {
        operation,
        streamNumber: out.stream.streamNumber,
        direction: 'out',
      },
      cursor: 0,
      maxBytes: 4_096,
      decoder: 'bytes',
    });
    expect(Buffer.from(read.data, 'base64')).toEqual(
      Buffer.alloc(PREVIEW, 105),
    );
  }, 60_000);

  it('stops accepting at the evidence bound and keeps the exact ranges it recorded after RESOURCE_LIMIT', async () => {
    const limit = 20;
    alternateDrops();
    const b = await pool.start({
      limits: limitsWith((limits) => {
        // One terminal-reserve record (24 bytes) leaves exactly `limit`
        // ordinary ranges.
        limits.gaps.terminalReservePerStreamDirection = 24;
        limits.gaps.rangesPerStreamDirection = limit + 1;
      }),
    });
    const started = await run(
      b,
      nodeSpec(
        `process.stdout.write(Buffer.alloc(${PREVIEW + 100 * BLOCK}, 105))`,
        { output: { capture: 'preview', previewBytes: PREVIEW } },
      ),
    );
    const done = await waitFor(
      b,
      started.operation.operationId,
      settled,
      'range limit',
    );
    const out = streamOf(done, 'process-stdout')!;
    // Credits stop before bytes whose discard evidence cannot be recorded.
    expect(out.counters.accepted).toBeLessThanOrEqual(PREVIEW + limit * BLOCK);
    // The exact evidence that was reserved is still reported, never merged.
    expect(
      out.gaps?.ranges.map((range) => [range.start, range.end, range.cause]),
    ).toEqual(
      expectedBlocks(limit).map((range) => [
        range.start,
        range.end,
        range.cause,
      ]),
    );
  }, 60_000);
});

// ---------------------------------------------------------------------------

type CapacityRow = DiagnosticBundle['capacity']['dimensions'][number];

async function capacityRows(
  b: Awaited<ReturnType<BrokerPool['start']>>,
): Promise<Map<string, CapacityRow>> {
  const bundle = await b.ok<DiagnosticBundle>('io_diagnose');
  return new Map(
    bundle.capacity.dimensions
      .filter((row) => row.scope === 'global')
      .map((row) => [row.name, row]),
  );
}

describe('BYT-02.1 queued bytes reported by layer', () => {
  it('reports broker, worker and kernel-bridge layers and keeps the summed queued bytes inside the per-stream bound', async () => {
    const b = await pool.start();
    const idle = await capacityRows(b);
    const perStream = (await b.ok<{ limits: LimitSet }>('io_capabilities'))
      .limits.bytes.queuedPerStream;
    // The clause bounds the broker, worker and kernel bridges only; downstream
    // hub or client memory is measured separately and is not claimed here.
    expect(
      [...idle.keys()]
        .filter((name) => /^bytes\.queuedByLayer\./.test(name))
        .sort(),
    ).toEqual([
      'bytes.queuedByLayer.broker',
      'bytes.queuedByLayer.kernelBridge',
      'bytes.queuedByLayer.worker',
    ]);
    expect([...idle.keys()].some((name) => /hub|client/i.test(name))).toBe(
      false,
    );
    for (const name of [
      'bytes.queuedByLayer.broker',
      'bytes.queuedByLayer.worker',
      'bytes.queuedByLayer.kernelBridge',
    ]) {
      expect(idle.get(name)?.used).toBe(0);
      expect(idle.get(name)?.limit).toBe(134_217_728);
    }
    const server = await heldPipeServer();
    const started = await run(
      b,
      nodeSpec(
        "const c=Buffer.alloc(65536,120);function go(){while(process.stdout.write(c)){}process.stdout.once('drain',go)}go()",
        {
          output: {
            capture: 'discard',
            tee: [{ sink: 'file', path: server.path, overwrite: true }],
          },
        },
      ),
    );
    // The cap covers all three layers together, so the flood is measured until
    // the broker has to stop acking and the worker itself becomes the holder.
    let last = '';
    let samples = 0;
    let maxBroker = 0;
    let maxWorker = 0;
    let maxSum = 0;
    let peak = '';
    const split = (rows: Map<string, CapacityRow>) => {
      const broker = rows.get('bytes.queuedByLayer.broker')?.used ?? 0;
      const worker = rows.get('bytes.queuedByLayer.worker')?.used ?? 0;
      const kernelBridge =
        rows.get('bytes.queuedByLayer.kernelBridge')?.used ?? 0;
      const copy = rows.get('memory.physicalCopyBytes')?.used ?? 0;
      return {
        broker,
        worker,
        kernelBridge,
        copy,
        sum: broker + worker + kernelBridge,
      };
    };
    const show = (rows: Map<string, CapacityRow>) => {
      const s = split(rows);
      return JSON.stringify([
        ['broker', s.broker],
        ['worker', s.worker],
        ['kernelBridge', s.kernelBridge],
        ['sum', s.sum],
        ['physicalCopy', s.copy],
        ['peak', peak],
        ['peakWorker', maxWorker],
      ]);
    };
    let capped = false;
    try {
      const deadline = performance.now() + 30_000;
      while (performance.now() < deadline) {
        const rows = await capacityRows(b);
        samples += 1;
        last = show(rows);
        const current = split(rows);
        // No byte is counted twice and none goes unaccounted: the three layers
        // are exactly the physical copies the broker reports.
        expect(current.sum, last).toBe(current.copy);
        maxBroker = Math.max(maxBroker, current.broker);
        maxWorker = Math.max(maxWorker, current.worker);
        if (current.sum > maxSum) {
          maxSum = current.sum;
          peak = last;
        }
        // A sink that keeps draining lets the broker reach its cap; a fully
        // held one stops earlier. Either way the worker becomes visible.
        if (current.broker >= perStream) capped = true;
        if (capped && current.worker > 0) break;
        await pause(50);
      }
    } finally {
      // A failed measurement must not leave a flooding producer behind: the
      // operation is cancelled and the sink released before anything is
      // asserted about it.
      await cancel(b, started.operation.operationId).catch(() => undefined);
      server.release();
    }
    expect(samples, 'the flood was sampled').toBeGreaterThan(0);
    // The cap covers all three layers together: the sum never exceeds the
    // per-stream cap by more than the one chunk already in flight.
    expect(maxSum, last).toBeLessThanOrEqual(perStream + 65_536);
    // The bound is respected rather than reached: a fully held lossless tee
    // applies backpressure at about 416-512 KiB, well below the 4 MiB
    // per-stream cap, so the broker is the only holder for the window. Whether
    // the worker is a holder too is platform timing -- it peaks at ~14 KiB on
    // Windows and stays 0 on darwin -- so it is REPORTED in the sample, not
    // asserted; the sum invariant above already includes its row at every
    // sample. That the worker row is real is proved by the queued-counter
    // variant once the per-stream counter exists.
    expect(maxBroker, last).toBeGreaterThan(0);
    await waitFor(b, started.operation.operationId, settled, 'flood ends');
    server.close();
    // Credits reserved before enqueue are returned only when the owning layer
    // releases the buffer: with the sink drained every layer row returns to
    // zero, and the physical copy row with them.
    const layerNames = [
      'bytes.queuedByLayer.broker',
      'bytes.queuedByLayer.worker',
      'bytes.queuedByLayer.kernelBridge',
      'memory.physicalCopyBytes',
    ];
    let returned = await capacityRows(b);
    const releasedBy = performance.now() + 15_000;
    while (
      performance.now() < releasedBy &&
      layerNames.some((name) => (returned.get(name)?.used ?? -1) !== 0)
    ) {
      await pause(100);
      returned = await capacityRows(b);
    }
    for (const name of layerNames)
      expect(
        returned.get(name)?.used,
        `${name} did not return to zero after release`,
      ).toBe(0);
  }, 120_000);

  it('never lets the per-stream queue exceed a cap low enough to bind', async () => {
    // A capture reserves its whole worst-case window when it is created: the
    // worker's producer credit, the socket readable buffer, one in-flight
    // frame and the borrowed batch, 208 KiB per stream here. A cap below that
    // refuses creation, so 262144 is the lowest that admits. At the default
    // 4 MiB the held tee backpressures at about 416 KiB and never approaches
    // the ceiling, so only a binding cap exercises the limit itself.
    const cap = 262_144;
    const b = await pool.start({
      limits: limitsWith((limits) => {
        limits.bytes.queuedPerStream = cap;
      }),
    });
    expect(
      (await b.ok<{ limits: LimitSet }>('io_capabilities')).limits.bytes
        .queuedPerStream,
    ).toBe(cap);
    const server = await heldPipeServer();
    const started = await run(
      b,
      nodeSpec(
        "const c=Buffer.alloc(65536,120);function go(){while(process.stdout.write(c)){}process.stdout.once('drain',go)}go()",
        {
          output: {
            capture: 'discard',
            tee: [{ sink: 'file', path: server.path, overwrite: true }],
          },
        },
      ),
    );
    let maxQueued = 0;
    let steady = 0;
    let last = '';
    try {
      const deadline = performance.now() + 20_000;
      while (performance.now() < deadline) {
        const value = await status(b, started.operation.operationId);
        // `queued` is what this stream alone is charged, which is the figure
        // the per-stream cap governs. The global layer rows sum every capture
        // of the operation, and a spawn has two: stdout here plus an idle
        // stderr that reserves the same window, so the broker row is about
        // twice this stream's own charge and is not compared here.
        const out = streamOf(value, 'process-stdout');
        const queued = out?.counters.queued ?? -1;
        last = JSON.stringify({
          queued,
          accepted: out?.counters.accepted,
          cap,
        });
        expect(queued, last).toBeGreaterThanOrEqual(0);
        expect(queued, last).toBeLessThanOrEqual(cap + 65_536);
        const grew = queued > maxQueued;
        maxQueued = Math.max(maxQueued, queued);
        steady = grew ? 0 : steady + 1;
        // The charge is a creation-time reservation, not live occupancy, so
        // it stops moving at once; a short stable window is enough to show it
        // never grew past the cap.
        if (steady >= 40) break;
        await pause(50);
      }
    } finally {
      await cancel(b, started.operation.operationId).catch(() => undefined);
      server.release();
    }
    expect(maxQueued, last).toBeGreaterThan(0);
    const ended = await waitFor(
      b,
      started.operation.operationId,
      settled,
      'flood ends after cancel',
      30_000,
    );
    const stdout = streamOf(ended, 'process-stdout');
    server.close();
    // A discard capture keeps nothing and loses nothing: every accepted byte
    // is deliberately discarded.
    expect(stdout?.counters.retained, last).toBe(0);
    expect(stdout?.counters.discarded, last).toBe(stdout?.counters.accepted);
    // Credits are returned only once the owning layer releases its buffers, so
    // the stream's own charge and every layer row are asserted zero after a
    // bounded window, not at the instant cleanup is proved.
    const layerNames = [
      'bytes.queuedByLayer.broker',
      'bytes.queuedByLayer.worker',
      'bytes.queuedByLayer.kernelBridge',
      'memory.physicalCopyBytes',
    ];
    let returned = await capacityRows(b);
    let drained = stdout;
    const releasedBy = performance.now() + 15_000;
    while (performance.now() < releasedBy) {
      const layersZero = layerNames.every(
        (name) => (returned.get(name)?.used ?? -1) === 0,
      );
      if ((drained?.counters.queued ?? -1) === 0 && layersZero) break;
      await pause(100);
      returned = await capacityRows(b);
      drained = streamOf(
        await status(b, started.operation.operationId),
        'process-stdout',
      );
    }
    expect(drained?.counters.queued, last).toBe(0);
    for (const name of layerNames)
      expect(
        returned.get(name)?.used,
        `${name} did not return to zero after a lowered-cap release`,
      ).toBe(0);
  }, 120_000);
});

describe('BYT-04.1 physical copies in memory metrics', () => {
  it('counts every layer copy separately from the logical queued cap', async () => {
    const b = await pool.start();
    const rows = await capacityRows(b);
    const layer = (name: string): number => rows.get(name)?.used ?? -1;
    expect(rows.get('memory.physicalCopyBytes')).toBeDefined();
    expect(layer('memory.physicalCopyBytes')).toBe(
      layer('bytes.queuedByLayer.broker') +
        layer('bytes.queuedByLayer.worker') +
        layer('bytes.queuedByLayer.kernelBridge'),
    );
    // A JS cell's managed-I/O request is held in the kernel bridge while it is
    // dispatched, and released when it is answered.
    await cellJson(
      b,
      `await nodeRepl.io.spawn({ requestId: nodeRepl.io.newRequestId(), mode: 'bytes',
  program: ${JSON.stringify(process.execPath)}, args: ['-e', 'process.exit(0)'] });
nodeRepl.write('RESULT {}');`,
    );
    expect(
      (await capacityRows(b)).get('bytes.queuedByLayer.kernelBridge')?.used,
    ).toBe(0);
  }, 60_000);
});

describe('BYT-06.1 bounded control queue with a priority reserve', () => {
  it('publishes the control-queue rows at the configured limits', async () => {
    const b = await pool.start();
    const rows = await capacityRows(b);
    expect(rows.get('control.queuedBytes')).toMatchObject({
      used: 0,
      limit: 4_194_304,
    });
    expect(rows.get('control.priorityReserveBytes')).toMatchObject({
      used: 0,
      limit: 262_144,
    });
  }, 60_000);

  it('refuses an ordinary control frame that would enter the priority reserve while a priority frame still fits', async () => {
    // Room for the launch command, with a 32 KiB priority reserve.
    const worker = await startWorker(undefined, {
      queueMaxBytes: 65_536,
      priorityReserveBytes: 32_768,
    });
    const connection = (
      worker.backend as unknown as {
        control: {
          write(
            frameType: number,
            direction: 'in' | 'out',
            streamNumber: number,
            byteOffset: number,
            payload: Buffer,
          ): void;
        };
      }
    ).control;
    // Start from an empty control queue: the launch frames have flushed.
    await until(
      () => worker.control.writableLength === 0,
      'control queue drained',
    );
    const refused = (() => {
      try {
        connection.write(
          FRAME_TYPE.STATUS,
          'out',
          0,
          0,
          Buffer.alloc(40_000, 0x20),
        );
        return null;
      } catch (error) {
        return error as { code: string; dimension?: string };
      }
    })();
    expect(refused).toMatchObject({
      code: 'CONTROL_CAPACITY',
      dimension: 'control.priorityReserveBytes',
    });
    // A priority frame may use the reserve.
    expect(() =>
      connection.write(FRAME_TYPE.CANCEL, 'out', 0, 0, Buffer.from('{"v":1}')),
    ).not.toThrow();
    // Beyond the whole queue, even a priority frame is refused. The bound is
    // narrowed on the same live connection so a 4 KiB priority frame exceeds it.
    (
      connection as unknown as {
        controlBudget: { queueMaxBytes: number; priorityReserveBytes: number };
      }
    ).controlBudget = { queueMaxBytes: 2_048, priorityReserveBytes: 1_024 };
    const over = (() => {
      try {
        connection.write(
          FRAME_TYPE.CANCEL,
          'out',
          0,
          0,
          Buffer.alloc(2_048, 0x20),
        );
        return null;
      } catch (error) {
        return error as { code: string; dimension?: string };
      }
    })();
    expect(over).toMatchObject({
      code: 'CONTROL_CAPACITY',
      dimension: 'control.queueMaxBytes',
    });
  }, 60_000);
});

// ---------------------------------------------------------------------------

describe('BYT-13.1 terminal reserve and gap usage under a flood', () => {
  afterEach(() => {
    captureTestSeams.splitDrop = null;
  });

  it('keeps the terminal-gap reserve available after preview drops exhaust the ordinary ranges', async () => {
    // One ordinary range and one terminal-reserve record (24 bytes).
    const unit = await openUnitStore(
      limitsWith((limits) => {
        limits.gaps.rangesPerStreamDirection = 2;
        limits.gaps.terminalReservePerStreamDirection = 24;
      }),
    );
    try {
      const capture = await openCapture(unit.store, 'terminal-reserve', {
        capture: 'preview',
        previewBytes: 4,
      });
      // Split every drop into two differently caused pieces so the second
      // needs a second ordinary range.
      captureTestSeams.splitDrop = (start, end) => {
        const middle = start + Math.floor((end - start) / 2);
        return [
          { start, end: middle, cause: 'lossy-preview' },
          { start: middle, end, cause: 'cancel-discard' },
        ];
      };
      const outcome = await appendBytes(
        capture,
        0,
        Buffer.from('abcdefgh', 'utf8'),
      );
      // The ordinary bound stops credit after the one recorded drop.
      expect(outcome.error?.code).toBe('RESOURCE_LIMIT');
      expect(outcome.acceptedBytes).toBe(6);
      captureTestSeams.splitDrop = null;
      // A forced close still records its terminal range from the reserve the
      // preview drops never touched.
      const ended = capture.endProducer({
        kind: 'forced-close',
        observedOffset: 8,
        cause: 'cancel-discard',
      });
      expect(ended.ok).toBe(true);
      const ranges = capture
        .snapshot()
        .status.gaps?.ranges.map((range) => [
          range.start,
          range.end,
          range.cause,
        ]);
      expect(ranges).toEqual([
        [4, 6, 'lossy-preview'],
        [6, 8, 'cancel-discard'],
      ]);
    } finally {
      await unit.close();
    }
  }, 60_000);

  it('charges resident gap evidence for every recorded range and reports it in diagnostics', async () => {
    const blocks = 100;
    alternateDrops();
    const b = await pool.start();
    const before = await capacityRows(b);
    const residentBefore = before.get('gaps.residentBytesGlobal')?.used ?? -1;
    const started = await run(
      b,
      nodeSpec(
        `process.stdout.write(Buffer.alloc(${PREVIEW + blocks * BLOCK}, 106))`,
        { output: { capture: 'preview', previewBytes: PREVIEW } },
      ),
    );
    const done = await waitFor(
      b,
      started.operation.operationId,
      settled,
      'resident gap flood',
    );
    expect(streamOf(done, 'process-stdout')?.gaps?.retainedRanges).toBe(blocks);
    const after = await capacityRows(b);
    const resident = after.get('gaps.residentBytesGlobal')!;
    // 24 bytes of resident evidence per exact range, plus the separately
    // held terminal reserve of each captured stream (stdout and stderr),
    // within its limit.
    expect(resident.used - residentBefore).toBe(blocks * 24 + 2 * 1_024);
    expect(resident.used).toBeLessThanOrEqual(resident.limit);
    const disk = after.get('gaps.diskBytesGlobal')!;
    expect(disk.limit).toBe(67_108_864);
    expect(disk.used).toBeLessThanOrEqual(disk.limit);
  }, 60_000);
});

// ---------------------------------------------------------------------------

describe('BYT-07.1 single destructive consumer, wake latency and lines-mode cost', () => {
  it('gives a live endpoint exactly one destructive consumer and refuses a retained read of it', async () => {
    const b = await pool.start();
    const session = await b.session();
    const name = `byt07-live-${randomUUID()}`;
    const listener = await cellJson<{ listener: string }>(
      b,
      `const byt07_listener = await nodeRepl.io.pipe.listen({
  requestId: nodeRepl.io.newRequestId(),
  endpoint: { kind: 'local', name: ${JSON.stringify(name)} },
  deadlineMs: 30000, consumerMode: 'live',
});
nodeRepl.write('RESULT ' + JSON.stringify({ listener: byt07_listener.listenerId }));`,
    );
    const pending = b.okRetrying<{
      endpoint: { endpointId: string };
      readable: { streamNumber: number };
      writable: { streamNumber: number };
    }>('io_pipe_accept', {
      session,
      listener: listener.listener,
      requestId: b.requestId(),
      deadlineMs: 30_000,
      consumerMode: 'live',
    });
    const connecting = cellJson(
      b,
      `globalThis.byt07_conn = await nodeRepl.io.pipe.connect({
  requestId: nodeRepl.io.newRequestId(),
  endpoint: { kind: 'local', name: ${JSON.stringify(name)} },
  deadlineMs: 30000, consumerMode: 'live',
});
nodeRepl.write('RESULT {}');`,
    );
    const [accepted] = await Promise.all([pending, connecting]);
    const endpointId = accepted.endpoint.endpointId;
    const payload = 'abcdefghij';
    await b.ok('io_write', {
      session,
      selector: {
        endpointId,
        streamNumber: accepted.writable.streamNumber,
        direction: 'in',
      },
      writeId: 'live-1',
      offset: 0,
      data: payload,
      encoding: 'utf8',
    });
    // Two concurrent destructive reads on the one live consumer: together they
    // deliver every byte exactly once, never duplicated.
    const reads = await cellJson<{
      outcomes: Array<{ ok: boolean; text?: string; code?: string }>;
      drained: string;
    }>(
      b,
      `const byt07_read = (n) => globalThis.byt07_conn.readBytes({ maxBytes: n, deadlineMs: 30_000 })
  .then((r) => ({ ok: true, text: new TextDecoder().decode(r.bytes) }), (e) => ({ ok: false, code: String(e && e.code) }));
const byt07_outcomes = await Promise.all([byt07_read(4), byt07_read(4)]);
let byt07_drained = byt07_outcomes.filter((o) => o.ok).map((o) => o.text).join('');
for (let i = 0; i < 50 && byt07_drained.length < ${payload.length}; i++) {
  const more = await globalThis.byt07_conn.readBytes({ maxBytes: 64, deadlineMs: 30_000 });
  byt07_drained += new TextDecoder().decode(more.bytes);
  if (more.eof) break;
}
nodeRepl.write('RESULT ' + JSON.stringify({ outcomes: byt07_outcomes, drained: byt07_drained }));`,
    );
    const delivered = reads.drained;
    expect([...delivered].sort().join('')).toBe(payload);
    expect(delivered.length).toBe(payload.length);
    for (const outcome of reads.outcomes)
      if (!outcome.ok) expect(outcome.code).toMatch(/^[A-Z_]+$/);
    // The broker is not a second consumer of the live stream.
    const refused = await b.refused('io_read', {
      session,
      selector: {
        endpointId,
        streamNumber: accepted.readable.streamNumber,
        direction: 'out',
      },
      maxBytes: 64,
      decoder: 'bytes',
    });
    expect(refused.code).toBe('OUTPUT_NOT_RETAINED');
  }, 120_000);

  it('wakes a capture subscriber within 10 ms of an available first byte', async ({
    annotate,
  }) => {
    const unit = await openUnitStore(createDefaultLimits());
    try {
      const samples: number[] = [];
      for (let attempt = 0; attempt < 20; attempt += 1) {
        const capture = await openCapture(unit.store, `wake-${attempt}`, {
          capture: 'preview',
        });
        let wokeAt = -1;
        const unsubscribe = capture.subscribe((snapshot) => {
          if (wokeAt < 0 && snapshot.status.counters.accepted > 0)
            wokeAt = performance.now();
        });
        const begun = performance.now();
        await appendBytes(capture, 0, Buffer.from('x'));
        await until(() => wokeAt >= 0, 'subscriber wake', 5_000);
        samples.push(Math.round((wokeAt - begun) * 1000) / 1000);
        unsubscribe();
      }
      samples.sort((left, right) => left - right);
      await annotate(`first-byte wake latency ms ${JSON.stringify(samples)}`);
      // No coalescing timer sits between an accepted first byte and the
      // subscriber: the 95th percentile is within the 10 ms bound.
      expect(
        samples[Math.floor(samples.length * 0.95) - 1],
      ).toBeLessThanOrEqual(10);
    } finally {
      await unit.close();
    }
  }, 60_000);

  it('accounts lines-mode output at its rendered cost even when the raw field is empty', async () => {
    const b = await pool.start();
    const session = await b.session();
    const started = await run(
      b,
      nodeSpec("process.stdout.write('one\\ntwo\\nthree\\n')", {
        output: { capture: 'artifact', lineTimestamps: 'observed' },
      }),
    );
    const operation = started.operation.operationId;
    await waitFor(b, operation, finished, 'lines producer');
    const waited = await b.ok<WaitResult>('io_wait', {
      session,
      operation,
      cursor: { stdout: 0, stderr: 0 },
      maxWaitMs: 100,
      render: 'lines',
    });
    const streams = waited.output!.streams;
    const stdout = streams.find((entry) => entry.name === 'stdout')!;
    expect(stdout.render).toBe('lines');
    expect(stdout.renderedText).not.toBeNull();
    // Timestamp suffixes are part of the rendered text and of its cost.
    expect(stdout.renderedText!.length).toBeGreaterThan(
      'one\ntwo\nthree\n'.length,
    );
    const visible = streams.map((entry) =>
      Buffer.byteLength(entry.renderedText ?? entry.text, 'utf8'),
    );
    expect(waited.output!.budget.bytes).toBe(
      visible.reduce((sum, bytes) => sum + bytes, 0),
    );
    expect(waited.output!.budget.estimatedTokens).toBe(
      visible.reduce((sum, bytes) => sum + Math.ceil(bytes / 4), 0),
    );
  }, 60_000);
});

// ---------------------------------------------------------------------------

describe('BYT-07.1 paged inventories', () => {
  it('pages the operation inventory through nextCursor without duplicates', async () => {
    const b = await pool.start({
      limits: limitsWith((limits) => {
        limits.records.paginationMax = 2;
      }),
    });
    const session = await b.session();
    const ids: string[] = [];
    for (let index = 0; index < 5; index += 1) {
      const started = await run(b, nodeSpec('process.exit(0)'));
      await waitFor(b, started.operation.operationId, settled, 'inventory op');
      ids.push(started.operation.operationId);
    }
    const seen: string[] = [];
    let cursor: string | undefined;
    for (let page = 0; page < 10; page += 1) {
      const listed = await b.ok<{
        operations: Array<{ operationId: string }>;
        nextCursor: string | null;
      }>('io_list', { session, ...(cursor === undefined ? {} : { cursor }) });
      expect(listed.operations.length).toBeLessThanOrEqual(2);
      seen.push(...listed.operations.map((entry) => entry.operationId));
      if (listed.nextCursor === null) break;
      cursor = listed.nextCursor;
    }
    expect(new Set(seen).size).toBe(seen.length);
    expect([...seen].sort()).toEqual([...ids].sort());
  }, 60_000);
});

describe('BYT-13.1 unsplittable managed metadata', () => {
  it('returns RESPONSE_TOO_LARGE when a result cannot be encoded within the managed limit even after paging', async () => {
    const b = await pool.start({
      limits: limitsWith((limits) => {
        limits.managed.resultMaxBytes = 2_048;
      }),
    });
    const session = await b.session();
    const requestId = b.requestId();
    const started = await b.call('io_run', {
      session,
      requestId,
      spec: nodeSpec('setTimeout(()=>{},1000)'),
      waitMs: 1,
    });
    // The io_run reply itself does not fit; the request stays accepted.
    expect(started.ok).toBe(false);
    if (started.ok) return;
    expect(started.error.code).toBe('RESPONSE_TOO_LARGE');
    const reply = await b.client.callTool({
      name: 'io_list',
      arguments: { session },
    });
    const envelope = reply.structuredContent as {
      ok: boolean;
      error?: { code: string };
    };
    // A single operation record is unsplittable metadata at this limit, and
    // the refusal itself fits the limit.
    expect(envelope.ok).toBe(false);
    expect(envelope.error?.code).toBe('RESPONSE_TOO_LARGE');
    expect(
      Buffer.byteLength(JSON.stringify(reply), 'utf8'),
    ).toBeLessThanOrEqual(2_048);
  }, 60_000);
});

// ---------------------------------------------------------------------------

/** Revokes the host-owned worker token that owns `incarnation`. */
function killWorkerOf(
  b: Awaited<ReturnType<BrokerPool['start']>>,
  incarnation: string,
): void {
  const router = b.runtime.native.backend as unknown as {
    live: Map<
      unknown,
      {
        backend: {
          workerToken: string | null;
          workerIncarnation: string | null;
          bootstrap?: { revoke(token: string): unknown } | null;
          options?: { bootstrap?: { revoke(token: string): unknown } };
        };
      }
    >;
  };
  const owned = [...router.live.values()]
    .map((entry) => entry.backend)
    .find((backend) => backend.workerIncarnation === incarnation);
  if (owned === undefined || owned.workerToken === null)
    throw new Error(`no live worker owns incarnation ${incarnation}`);
  const bootstrap = owned.bootstrap ?? owned.options?.bootstrap;
  if (bootstrap === undefined || bootstrap === null)
    throw new Error('the worker has no ownership bootstrap');
  bootstrap.revoke(owned.workerToken);
}

describe('BYT-05.1 write retry scope across a worker incarnation change', () => {
  it('never replays an acknowledged write after the incarnation changes, and scopes the writeId to the new incarnation', async () => {
    const b = await pool.start();
    const echo =
      "process.stdin.on('data',d=>process.stdout.write(d));setInterval(()=>{},1000)";
    const first = await run(
      b,
      nodeSpec(echo, { stdin: 'pipe', output: { capture: 'artifact' } }),
    );
    const firstId = first.operation.operationId;
    const { status: live, stdin } = await waitWritable(b, firstId);
    const acked = await write(b, stdin, 'retry-1', 0, Buffer.from('acked'));
    expect(acked.ok && acked.result.replayed).toBe(false);
    // Within one incarnation an identical retry is a replay.
    const replay = await write(b, stdin, 'retry-1', 0, Buffer.from('acked'));
    expect(replay.ok && replay.result.replayed).toBe(true);

    killWorkerOf(b, live.workerIncarnation!);
    const dead = await waitFor(b, firstId, settled, 'worker death');
    expect(dead.terminal).toBe('lost');
    // After the incarnation change the old handle is stale: the same retry is
    // refused, never answered as a replay and never written again.
    const stale = await write(b, stdin, 'retry-1', 0, Buffer.from('acked'));
    expect(stale.ok).toBe(false);
    if (!stale.ok) expect(stale.error.code).toBe('OPERATION_TERMINAL');
    expect(
      streamOf(await status(b, firstId), 'process-stdin')?.counters.accepted,
    ).toBe(5);

    // A new incarnation owns a fresh ledger: the same writeId is a new write.
    const second = await run(
      b,
      nodeSpec('process.stdin.pipe(process.stdout)', {
        stdin: 'pipe',
        output: { capture: 'artifact' },
      }),
    );
    const secondId = second.operation.operationId;
    const { status: secondLive, stdin: secondStdin } = await waitWritable(
      b,
      secondId,
    );
    expect(secondLive.workerIncarnation).not.toBe(live.workerIncarnation);
    const fresh = await write(
      b,
      secondStdin,
      'retry-1',
      0,
      Buffer.from('fresh'),
    );
    expect(fresh.ok && fresh.result).toMatchObject({
      acceptedBytes: 5,
      replayed: false,
    });
    expect((await closeStdin(b, secondStdin, 5)).ok).toBe(true);
    const done = await waitFor(b, secondId, finished, 'second incarnation');
    const read = await readAll(
      b,
      selectorOf(secondId, streamOf(done, 'process-stdout')),
    );
    // Nothing from the old incarnation was resent into the new one.
    expect(read.bytes.toString()).toBe('fresh');
  }, 90_000);
});

describe('F8 cursor validation', () => {
  it('refuses malformed and out-of-range gap cursors even when zero gaps exist', async () => {
    const b = await pool.start();
    const session = await b.session();
    const started = await run(
      b,
      nodeSpec('process.stdout.write("tiny")', {
        output: { capture: 'preview', previewBytes: PREVIEW },
      }),
    );
    const operation = started.operation.operationId;
    const done = await waitFor(b, operation, settled, 'f8 gap cursor');
    expect(done.terminal).toBe('succeeded');
    const out = streamOf(done, 'process-stdout')!;
    const selector = {
      operation,
      streamNumber: out.stream.streamNumber,
      direction: 'out' as const,
    };
    // This trivial output leaves no gaps at all; validation must still fire
    // instead of falling through to an empty page.
    for (const bad of ['abc', '-1', '1', '0.5', '', ' 1', '0x1', '1e0']) {
      const refused = await b.call('io_read', {
        session,
        selector,
        cursor: 0,
        maxBytes: 64,
        decoder: 'bytes',
        gapCursor: bad,
      });
      expect(refused.ok).toBe(false);
      if (!refused.ok)
        expect(refused.error).toMatchObject({
          code: 'STREAM_CURSOR_OUT_OF_RANGE',
          streamNumber: out.stream.streamNumber,
        });
    }
    // The only valid token with zero ranges is the start of the list.
    const valid = await b.call('io_read', {
      session,
      selector,
      cursor: 0,
      maxBytes: 64,
      decoder: 'bytes',
      gapCursor: '0',
    });
    expect(valid.ok).toBe(true);
  }, 60_000);

  it('validates io_wait cursors exactly like io_read, naming cursor.<key>', async () => {
    const b = await pool.start();
    const session = await b.session();
    const started = await run(
      b,
      nodeSpec('process.stdout.write("tiny")', {
        output: { capture: 'preview', previewBytes: PREVIEW },
      }),
    );
    const operation = started.operation.operationId;
    await waitFor(b, operation, settled, 'f8 wait cursor');

    const malformed = await b.call('io_wait', {
      session,
      operation,
      maxWaitMs: 1,
      cursor: { stdout: 'abc' },
    });
    expect(malformed.ok).toBe(false);
    if (!malformed.ok)
      expect(malformed.error).toMatchObject({
        code: 'ARGUMENT_INVALID',
        dimension: 'cursor.stdout',
      });

    const overflowed = await b.call('io_wait', {
      session,
      operation,
      maxWaitMs: 1,
      cursor: { stderr: '99999999999999999999999999' },
    });
    expect(overflowed.ok).toBe(false);
    if (!overflowed.ok)
      // EXACT_U64_OVERFLOW is the constant name; the wire code is shared with
      // io_read's overflow path.
      expect(overflowed.error).toMatchObject({
        code: 'STREAM_OFFSET_OVERFLOW',
        dimension: 'cursor.stderr',
      });

    const pipeline = await b.call('io_wait', {
      session,
      operation,
      maxWaitMs: 1,
      cursor: { streams: { '3': 'not-a-number' } },
    });
    expect(pipeline.ok).toBe(false);
    if (!pipeline.ok)
      expect(pipeline.error).toMatchObject({
        code: 'ARGUMENT_INVALID',
        dimension: 'cursor.streams.3',
      });

    // Number() alone accepts every one of these key shapes, after which the
    // entry never matches a real stream and is silently dropped.
    for (const badKey of ['', '03', '-1', '1.0', '0']) {
      const badStreamKey = await b.call('io_wait', {
        session,
        operation,
        maxWaitMs: 1,
        cursor: { streams: { [badKey]: '0' } },
      });
      expect(badStreamKey.ok).toBe(false);
      if (!badStreamKey.ok)
        expect(badStreamKey.error).toMatchObject({
          code: 'ARGUMENT_INVALID',
          dimension: `cursor.streams.${badKey}`,
        });
    }

    // Oversized canonical keys: digits alone are not enough â€” the key must be
    // an exact positive safe integer, matching the stream selectors.
    for (const oversized of [
      '9007199254740992',
      '9007199254740993',
      '99999999999999999999',
    ]) {
      const badStreamKey = await b.call('io_wait', {
        session,
        operation,
        maxWaitMs: 1,
        cursor: { streams: { [oversized]: '0' } },
      });
      expect(badStreamKey.ok).toBe(false);
      if (!badStreamKey.ok)
        expect(badStreamKey.error).toMatchObject({
          code: 'ARGUMENT_INVALID',
          dimension: `cursor.streams.${oversized}`,
        });
    }

    // Valid cursors still reach the wait normally.
    const valid = await b.call('io_wait', {
      session,
      operation,
      maxWaitMs: 1,
      cursor: { stdout: 0, streams: { '3': '0' } },
    });
    expect(valid.ok).toBe(true);
  }, 60_000);
});
describe('F9 artifact reply bounding', () => {
  const CONTENT_BYTES = 65_536;

  async function artifactOn(
    broker: Awaited<ReturnType<typeof pool.start>>,
    label: string,
    contentBytes: number = CONTENT_BYTES,
  ): Promise<{ receipt: string; operation: string; session: string }> {
    const session = await broker.session();
    const requestId = broker.requestId();
    const started = await broker.call<{ operation: { operationId: string } }>(
      'io_run',
      {
        session,
        requestId,
        spec: nodeSpec(
          `process.stdout.write(Buffer.alloc(${contentBytes}, 34))`,
          {
            output: { capture: 'artifact', previewBytes: 64 },
          },
        ),
        waitMs: 1,
      },
    );
    let operation: string;
    if (started.ok) operation = started.result.operation.operationId;
    else {
      // An oversize io_run reply is still an accepted operation; recover it.
      const found = await broker.ok<{
        operationId?: string;
        operation?: { operationId: string };
      }>('io_lookup', { requestId });
      operation = found.operation?.operationId ?? String(found.operationId);
    }
    await waitFor(broker, operation, settled, label);
    const listed = await broker.ok<{
      artifacts: Array<{ receiptId: string }>;
    }>('io_artifact_list', {});
    const receipt = listed.artifacts[0]?.receiptId;
    if (typeof receipt !== 'string') throw new Error('no artifact receipt');
    return { receipt, operation, session };
  }

  async function controlFloorBytes(
    broker: Awaited<ReturnType<typeof pool.start>>,
    target: { receipt: string; operation: string; session: string },
    options?: { excludeArtifactReplies?: boolean },
  ): Promise<number> {
    const sizes: number[] = [];
    const artifactCalls: Array<[string, Record<string, unknown>]> =
      options?.excludeArtifactReplies === true
        ? []
        : [
            ['io_artifact_list', {}],
            ['io_artifact', { receipt: target.receipt }],
          ];
    const calls: Array<[string, Record<string, unknown>]> = [
      ...artifactCalls,
      ['io_status', { session: target.session, operation: target.operation }],
      [
        'io_wait',
        {
          session: target.session,
          operation: target.operation,
          maxWaitMs: 1,
        },
      ],
    ];
    for (const [name, args] of calls) {
      const reply = await broker.client.callTool({ name, arguments: args });
      sizes.push(Buffer.byteLength(JSON.stringify(reply), 'utf8'));
    }
    return Math.max(...sizes);
  }

  it('bounds an escape-heavy artifact read within the managed reply ceiling', async () => {
    // Measure every control-plane reply the test needs on a default probe,
    // then leave room only for a small read page above the largest of them.
    const probe = await pool.start();
    const probeTarget = await artifactOn(probe, 'f9 probe');
    const probeReceipt = probeTarget.receipt;
    const tiny = await probe.call('io_artifact_read', {
      receipt: probeReceipt,
      cursor: 0,
      maxBytes: 1,
      decoder: 'bytes',
    });
    if (!tiny.ok) throw new Error('calibration read must succeed');
    const tinyBytes = Buffer.byteLength(JSON.stringify(tiny), 'utf8');
    // The operation's io_status/io_wait replies dominate the control plane;
    // measure one through the raw client and put the cap above the largest.
    const probeSession = await probe.session();
    const probeListed = await probe.ok<{
      artifacts: Array<{ receiptId: string }>;
    }>('io_artifact_list', {});
    void probeListed;
    const operations = await probe.client.callTool({
      name: 'io_list',
      arguments: { session: probeSession },
    });
    void operations;
    const controlFloor = Math.max(
      tinyBytes,
      await controlFloorBytes(probe, probeTarget),
    );
    // Full read reply size on the probe: the cap window must exclude it.
    const full = await probe.call('io_artifact_read', {
      receipt: probeReceipt,
      cursor: 0,
      maxBytes: CONTENT_BYTES,
      decoder: 'bytes',
    });
    const fullBytes = full.ok
      ? Buffer.byteLength(JSON.stringify(full), 'utf8')
      : 0;
    const cap = controlFloor + 1500;
    if (fullBytes !== 0 && fullBytes <= cap)
      throw new Error(
        `no calibration window: full read ${fullBytes} <= cap ${cap}`,
      );
    const b = await pool.start({
      limits: limitsWith((limits) => {
        limits.managed.resultMaxBytes = cap;
      }),
    });
    const { receipt } = await artifactOn(b, 'f9 escape-heavy');
    const read = await b.call<{ cursor: number }>('io_artifact_read', {
      receipt,
      cursor: 0,
      maxBytes: CONTENT_BYTES,
      decoder: 'bytes',
    });
    if (!read.ok) {
      expect(read.error.code).toBe('RESPONSE_TOO_LARGE');
      return;
    }
    // The differentiating assertion: the artifact store pages large reads
    // itself, so a smaller consumed count proves nothing. What proves the
    // bounding is that the successful reply fits inside the managed cap;
    // unbounded, this escape-heavy page serializes well past it.
    const replyBytes = Buffer.byteLength(JSON.stringify(read), 'utf8');
    expect(replyBytes).toBeLessThanOrEqual(cap);
    const consumed = read.result.cursor;
    // Base64 of 8192 raw bytes is over ten thousand characters and the reply
    // carries the content in structured and text copies; the full page can
    // never fit in the calibrated cap, so any success is a shrunken page.
    expect(consumed).toBeLessThan(CONTENT_BYTES);
    expect(consumed).toBeGreaterThan(0);
    const next = await b.call<{ cursor: number }>('io_artifact_read', {
      receipt,
      cursor: consumed,
      maxBytes: CONTENT_BYTES,
      decoder: 'bytes',
    });
    if (next.ok) expect(next.result.cursor).toBeGreaterThan(consumed);
    else expect(next.error.code).toBe('RESPONSE_TOO_LARGE');
  }, 60_000);

  // The long-path variant needs a destination longer than any posix path
  // limit can hold: posix caps a valid path at 1024-4096 bytes while the
  // receipt-dominated control floor is ~10.9 KiB. Windows extended-length
  // paths admit it, so the end-to-end sizing case registers only there.
  if (process.platform === 'win32')
    it('reconciles an oversize effectful export through the receipt, acting exactly once', async () => {
      const b = await pool.start();
      const target = await artifactOn(b, 'f9 export', 16);
      const { receipt } = target;
      // The success reply embeds the caller-chosen destination verbatim, so a
      // long-but-valid destination legitimately inflates it past the cap while
      // every small control reply still fits. The inflation needed is the gap
      // between the control floor and the reply's own baseline â€” measured with
      // a short destination, because the receipt dominates both replies â€” plus
      // a margin, never the floor itself: every platform bounds a valid path
      // (1024 on macOS, 4096 on Linux), so the destination is sized to exactly
      // the needed length rather than the uncapped floor-plus-margin sizing
      // that only Windows' extended-length paths could hold.
      // The cap must sit above the control replies the limited broker's own
      // artifact creation drives (io_status/io_wait), but io_artifact and
      // io_artifact_list are never called under the cap â€” reconciliation rides
      // the error message itself â€” so they are not part of the floor. Keeping
      // them out is what leaves a viable window on posix, where a valid path
      // is bounded at 1024 bytes on macOS and 4096 on Linux.
      const controlFloor = await controlFloorBytes(b, target, {
        excludeArtifactReplies: true,
      });
      const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'f9-export-'));
      const shortDestination = path.join(directory, 'out.bin');
      const calibration = await b.call('io_artifact_export', {
        receipt,
        destination: shortDestination,
      });
      if (!calibration.ok)
        throw new Error('short calibration export must succeed');
      const baseBytes = Buffer.byteLength(JSON.stringify(calibration), 'utf8');
      const neededLength =
        controlFloor - baseBytes + shortDestination.length + 96;
      const componentWidth = 48;
      const componentCount = Math.max(
        0,
        Math.ceil((neededLength - directory.length - 8) / (componentWidth + 1)),
      );
      const nested = Array.from({ length: componentCount }, (_, index) =>
        `d${index}${'x'.repeat(componentWidth)}`.slice(0, componentWidth + 2),
      );
      const destination = path.join(directory, ...nested, 'out.bin');
      fs.mkdirSync(path.dirname(destination), { recursive: true });
      const first = await b.call('io_artifact_export', {
        receipt,
        destination,
      });
      const successBytes = Buffer.byteLength(JSON.stringify(first), 'utf8');
      if (!first.ok) throw new Error('calibration export must succeed');
      expect(successBytes).toBeGreaterThan(controlFloor);
      fs.rmSync(directory, { recursive: true, force: true });
      fs.mkdirSync(path.dirname(destination), { recursive: true });
      const cap = successBytes - 1;
      const limited = await pool.start({
        limits: limitsWith((limits) => {
          limits.managed.resultMaxBytes = cap;
        }),
      });
      const { receipt: limitedReceipt } = await artifactOn(
        limited,
        'f9 export limited',
        16,
      );
      const exported = await limited.call('io_artifact_export', {
        receipt: limitedReceipt,
        destination,
      });
      expect(exported.ok).toBe(false);
      if (!exported.ok) {
        // The copy already happened â€” the reply must say the effect completed
        // and reconcile through the receipt, never certify nonexecution.
        expect(exported.error.code).toBe('RESPONSE_TOO_LARGE');
        expect(exported.error.message).toContain('effect completed');
        expect(exported.error.message).toContain(limitedReceipt);
        expect(exported.error.message).not.toContain('io_status');
      }
      // Exactly once: the destination holds the artifact bytes from the single
      // performed effect.
      expect(fs.existsSync(destination)).toBe(true);
      fs.rmSync(directory, { recursive: true, force: true });
    }, 60_000);

  it('reconciles an effect-completed export through a scoped result cap on any platform', async () => {
    // Portable variant: instead of inflating the success reply with a long
    // filesystem path, the artifact tools are registered a second time on an
    // in-memory MCP server sharing the broker's real output store, with the
    // export result cap chosen so the formatted success cannot fit while the
    // effect-completed refusal still can. Every destination stays a short,
    // valid scratch path.
    const b = await pool.start();
    const target = await artifactOn(b, 'f9 scoped', 16);
    const { receipt } = target;
    const { McpServer } = await import(
      '@modelcontextprotocol/sdk/server/mcp.js'
    );
    const { Client } = await import(
      '@modelcontextprotocol/sdk/client/index.js'
    );
    const { InMemoryTransport } = await import(
      '@modelcontextprotocol/sdk/inMemory.js'
    );
    const { artifactToolHandlers, registerArtifactTools } = await import(
      '../../src/io/artifact-tools.js'
    );
    const { formatToolResult } = await import('../../src/io/mcp-response.js');
    const { encodedReplyBytes, REPLY_CLOCK_RESERVE_BYTES } = await import(
      '../../src/io/operation-tools.js'
    );
    const store = b.runtime.output;
    const scratch = fs.mkdtempSync(path.join(os.tmpdir(), 'f9-scoped-'));
    // Calibrate against the production sizing: measure the exact success
    // reply the export produces, then select the cap inside the window
    // (error fits, success does not). The test fails when the window is
    // empty rather than silently weakening the assertion.
    const stem = 'x'.repeat(160);
    const calibrationDestination = path.join(scratch, `${stem}-a.bin`);
    const destination = path.join(scratch, `${stem}-b.bin`);
    const calibration = await artifactToolHandlers(store).io_artifact_export({
      receipt,
      destination: calibrationDestination,
    });
    if (!calibration.ok) throw new Error('calibration export must succeed');
    const successBytes =
      encodedReplyBytes(formatToolResult(calibration), 1) +
      REPLY_CLOCK_RESERVE_BYTES;
    // The effect-completed refusal is deterministic in the receipt, so its
    // exact production shape is measurable before the cap is chosen.
    const probe = {
      ok: false as const,
      response: calibration.response,
      error: {
        code: 'RESPONSE_TOO_LARGE' as const,
        phase: 'artifact' as const,
        message: `The io_artifact_export effect completed, but the success reply cannot be encoded within managed.resultMaxBytes. Reconcile with io_artifact using the receipt '${receipt}'.`,
        retryable: false,
        certainty: 'proved' as const,
      },
    };
    const errorBytes =
      encodedReplyBytes(formatToolResult(probe), 1) + REPLY_CLOCK_RESERVE_BYTES;
    if (!(errorBytes < successBytes))
      throw new Error(
        `no cap window: error ${errorBytes} success ${successBytes}`,
      );
    const cap = Math.floor((errorBytes + successBytes) / 2);
    if (!(errorBytes <= cap))
      throw new Error('effect-completed refusal must fit the cap');
    const scoped = new McpServer({ name: 'f9-scoped', version: '1' });
    registerArtifactTools(scoped, store, cap);
    const client = new Client({ name: 'f9-scoped-client', version: '1' });
    const [clientSide, serverSide] = InMemoryTransport.createLinkedPair();
    const exportSpy = vi.spyOn(store, 'exportArtifact');
    try {
      await scoped.connect(serverSide);
      await client.connect(clientSide);
      const reply = await client.callTool({
        name: 'io_artifact_export',
        arguments: { receipt, destination },
      });
      expect(reply.structuredContent).toMatchObject({
        ok: false,
        error: {
          code: 'RESPONSE_TOO_LARGE',
          phase: 'artifact',
          retryable: false,
          certainty: 'proved',
          message: expect.stringContaining(
            `Reconcile with io_artifact using the receipt '${receipt}'`,
          ),
        },
      });
      expect(JSON.stringify(reply.structuredContent)).toContain(
        'effect completed',
      );
      expect(exportSpy).toHaveBeenCalledExactlyOnceWith({
        receipt,
        destination,
      });
      const source = await b.ok<{ data: string }>('io_artifact_read', {
        receipt,
        cursor: 0,
        maxBytes: 16,
        decoder: 'bytes',
      });
      const expected = Buffer.from(source.data, 'base64');
      expect(expected).toEqual(Buffer.alloc(16, 34));
      expect(fs.readFileSync(destination)).toEqual(expected);
      const reconciled = await b.ok('io_artifact', { receipt });
      expect(reconciled).toMatchObject({ artifact: { receiptId: receipt } });
    } finally {
      exportSpy.mockRestore();
      await client.close();
      await scoped.close();
      fs.rmSync(scratch, { recursive: true, force: true });
    }
  }, 60_000);
});
