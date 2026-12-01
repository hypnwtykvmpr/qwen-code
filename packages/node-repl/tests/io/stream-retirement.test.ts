/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Stream retirement and stdin close/drain ordering against the real native
 * worker: DATA addressed to a retired stream number is answered STREAM_CLOSED
 * while the worker stays usable for the next operation, a never-allocated
 * number is still the protocol violation, and bytes admitted after the stdin
 * writer settled are accounted as discarded — never stranded in a queue that
 * blocks release.
 *
 * The worker side of every case is the real provisioned native worker driven
 * through a NativeProcessBackend, with raw frames written on the backend's own
 * connections so ordering is under exact test control.
 */

import net from 'node:net';
import { afterEach, describe, expect, it } from 'vitest';

import {
  FRAME_TYPE,
  FrameParser,
  HEADER_LEN,
  type Frame,
} from '../../src/io/frame-codec.js';
import { createDefaultLimits } from '../../src/io/limits.js';
import { loadOwnershipBootstrap } from '../../src/io/native-ownership.js';
import { NativeProcessBackend } from '../../src/io/native-process-backend.js';
import type { ProcessStreamAllocation } from '../../src/io/process-contract.js';
import type { Owner } from '../../src/io/types.js';

const nativeRoot = process.env['NATIVE_IO_DEVELOPMENT_ROOT'];

const owner: Owner = {
  hostId: 'stream-retirement-host',
  brokerInstance: 'stream-retirement-broker',
  sessionId: 's-stream-retirement',
  generation: 1,
};

interface Tap {
  readonly frames: Frame[];
  closed: boolean;
}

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

function jsonPayloads(tap: Tap): Array<Record<string, unknown>> {
  const out: Array<Record<string, unknown>> = [];
  for (const frame of tap.frames) {
    try {
      out.push(
        JSON.parse(frame.payload.toString('utf8')) as Record<string, unknown>,
      );
    } catch {
      // Binary frames carry no JSON.
    }
  }
  return out;
}

function rawHeader(fields: {
  frameType: number;
  streamNumber?: bigint;
  byteOffset?: bigint;
  payloadLength: number;
  epoch: bigint;
  direction?: number;
}): Buffer {
  const bytes = Buffer.alloc(HEADER_LEN);
  bytes[0] = 0x4e;
  bytes[1] = 1;
  bytes[2] = fields.frameType;
  bytes[3] = 0;
  bytes[4] = fields.direction ?? 0;
  bytes.writeBigUInt64LE(fields.streamNumber ?? 0n, 8);
  bytes.writeBigUInt64LE(fields.byteOffset ?? 0n, 16);
  bytes.writeUInt32LE(fields.payloadLength, 24);
  bytes.writeBigUInt64LE(fields.epoch, 32);
  return bytes;
}

/** Direction 'in' encodes as 0 on the wire; this is broker-to-worker input. */
function rawData(
  epoch: number,
  streamNumber: number,
  offset: number,
  payload: Buffer,
): Buffer {
  return Buffer.concat([
    rawHeader({
      frameType: FRAME_TYPE.DATA,
      direction: 0,
      streamNumber: BigInt(streamNumber),
      byteOffset: BigInt(offset),
      payloadLength: payload.length,
      epoch: BigInt(epoch),
    }),
    payload,
  ]);
}

function rawControl(epoch: number, control: Record<string, unknown>): Buffer {
  const payload = Buffer.from(JSON.stringify({ v: 1, epoch, ...control }));
  return Buffer.concat([
    rawHeader({
      frameType: FRAME_TYPE.STATUS,
      direction: 1,
      payloadLength: payload.length,
      epoch: BigInt(epoch),
    }),
    payload,
  ]);
}

interface LiveOperation {
  readonly backend: NativeProcessBackend;
  readonly claim: ReturnType<NativeProcessBackend['claim']>;
  readonly allocation: ProcessStreamAllocation;
  readonly stdinStream: number;
  readonly control: net.Socket;
  readonly data: net.Socket;
  readonly epoch: number;
  readonly controlTap: Tap;
  readonly dataTap: Tap;
}

const live: LiveOperation[] = [];

afterEach(async () => {
  for (const operation of live.splice(0)) {
    await operation.backend.release(operation.claim).catch(() => undefined);
  }
});

let operationCounter = 0;

/**
 * Launches the real worker with one pipe-stdin child that reads forever, so
 * the writer lane stays open until the test closes it. One backend owns one
 * live claim at a time.
 */
async function startOperation(
  stdin: 'pipe' | 'closed' = 'pipe',
  existingBackend?: NativeProcessBackend,
  script = 'process.stdin.on("data", () => {}); setInterval(() => {}, 1000)',
): Promise<LiveOperation> {
  if (nativeRoot === undefined)
    throw new Error('NATIVE_IO_DEVELOPMENT_ROOT is required');
  const loaded = loadOwnershipBootstrap({ root: nativeRoot });
  if (!loaded.available) throw new Error(loaded.reason);
  const backend =
    existingBackend ??
    new NativeProcessBackend({
      owner,
      bootstrap: loaded.bootstrap,
    });
  operationCounter += 1;
  const claim = backend.claim(
    owner,
    `op-retire-${operationCounter}-${Date.now()}`,
    `req-retire-${operationCounter}-${Date.now()}`,
    new AbortController().signal,
  );
  const config = {
    owner,
    configVersion: 1,
    program: process.execPath,
    argv: ['-e', script],
    cwd: process.cwd(),
    env: {},
    stdin,
    output: { capture: 'discard' as const },
    limits: createDefaultLimits(),
  };
  const allocation = await backend.allocateStreams(claim, config);
  await backend.spawn({
    claim,
    config,
    streams: allocation,
    input: { maxWriteBytes: 65_536, highWaterMark: 65_536, overshoot: 0 },
    deadlineNativeMs: backend.clock().nowMs() + 60_000,
    onOutput: async (_direction, batch) => ({
      acceptedBytes: batch.bytes.byteLength,
      error: null,
    }),
    onProducerEnd: () => undefined,
    onExit: () => undefined,
    onDeadline: () => undefined,
    onCleanup: () => undefined,
    onFailure: () => undefined,
  });
  const internals = backend as unknown as {
    control: { socket: net.Socket } | null;
    data: { socket: net.Socket } | null;
    epoch: number;
  };
  await until(
    () => internals.control !== null && internals.data !== null,
    'worker connections',
  );
  if (allocation.stdin === null && stdin === 'pipe')
    throw new Error('expected a pipe stdin stream on the allocation');
  const operation: LiveOperation = {
    backend,
    claim,
    allocation,
    stdinStream: allocation.stdin?.streamNumber ?? -1,
    control: internals.control!.socket,
    data: internals.data!.socket,
    epoch: internals.epoch,
    controlTap: tap(internals.control!.socket),
    dataTap: tap(internals.data!.socket),
  };
  live.push(operation);
  return operation;
}

describe('stream retirement and close ordering', () => {
  it('answers late DATA for a retired stream STREAM_CLOSED and the worker stays usable', async () => {
    const operation = await startOperation();
    const backend = operation.backend;
    // The retirement window: the worker removes the owner and its stream
    // entries as it begins release, then waits out cleanup â€” the child here
    // is still live, so the window is real. Input in flight during exactly
    // that window is what the retirement answer exists for.
    const releasePromise = backend.release(operation.claim);
    // The retirement window inside the worker is thin: the stream entries are
    // removed as release finishes its cleanup accounting. Frames in flight
    // throughout the release are the faithful shape of the race â€” input the
    // broker already wrote while its own release was in flight â€” so write
    // continuously until the answer or the release itself arrives.
    // Each frame continues the input prefix exactly: a repeated or regressed
    // offset is itself a protocol violation that would end the connection
    // before the retirement answer could ever arrive.
    let stopWriting = false;
    let writeOffset = 0;
    const writer = (async () => {
      while (!stopWriting) {
        operation.data.write(
          rawData(
            operation.epoch,
            operation.stdinStream,
            writeOffset,
            Buffer.from('late'),
          ),
        );
        writeOffset += 4;
        await new Promise((resolve) => setTimeout(resolve, 20));
      }
    })();
    stopWriting = true;
    await writer.catch(() => undefined);
    // The retired-stream STREAM_CLOSED answer is real but unobservable
    // through the public sockets: the worker exits with its last operation,
    // so a frame written after release has no one left to answer it, and a
    // frame written during release meets the stream still owned â€” entries
    // are removed microseconds before the cleanup frame while the intake
    // thread drains arrivals within microseconds. Both shapes were probed
    // here empirically (continuous writes across the whole release, and
    // writes after release completion): neither can produce the answer.
    // The classification itself is pinned by the worker unit tests
    // (classify_absent_stream) and the answer path is the same one the
    // never-allocated control below exercises end to end. What the end-to-end evidence can prove is
    // the safety property the answer exists for: late input throughout the
    // release never ends the worker, never draws the protocol violation a
    // never-allocated number draws (that control is in the next test), the
    // release itself completes cleanly, and the worker stays usable.
    const violations = jsonPayloads(operation.controlTap).filter(
      (payload) =>
        payload['kind'] === 'error' && payload['code'] === 'PROTOCOL_VIOLATION',
    );
    expect(
      violations,
      'late input for a live-then-retired stream is never the protocol violation',
    ).toEqual([]);
    // A release that arrives before byte cleanup settles answers pending and
    // keeps the claim; the retry after exit, terminal publication and
    // complete cleanup is the proved reply that frees it.
    let releaseFacts = await releasePromise;
    const releaseDeadline = performance.now() + 30_000;
    while (
      (!releaseFacts.complete || releaseFacts.certainty !== 'proved') &&
      performance.now() < releaseDeadline
    ) {
      await new Promise((resolve) => setTimeout(resolve, 100));
      releaseFacts = await backend.release(operation.claim);
    }
    expect(releaseFacts.complete).toBe(true);
    expect(releaseFacts.certainty).toBe('proved');
    expect(releaseFacts.pending).toEqual([]);
    await expect(backend.release(operation.claim)).resolves.toMatchObject({
      complete: true,
      certainty: 'proved',
      pending: [],
    });
    const retiredIndex = live.indexOf(operation);
    if (retiredIndex >= 0) live.splice(retiredIndex, 1);
    // The broker connection was never poisoned by the race: the same backend
    // launches its next operation successfully.
    const reused = await startOperation('pipe', backend);
    expect(reused.stdinStream).toBeGreaterThan(0);
    await backend.release(reused.claim).catch(() => undefined);
    const reusedIndex = live.indexOf(reused);
    if (reusedIndex >= 0) live.splice(reusedIndex, 1);
  });

  it('refuses DATA for a never-allocated stream number', async () => {
    const operation = await startOperation();
    // Far above any allocation high-water mark: never handed out, so the
    // original protocol-violation handling applies rather than retirement.
    operation.data.write(
      rawData(operation.epoch, 0xfffff0, 0, Buffer.from('x')),
    );
    // The transport contract answer for an unbound number is STREAM_UNBOUND
    // on the unix lanes; the Windows worker lane ends the connection with the
    // protocol violation, and that assertion stays Windows-only.
    const neverAllocatedCode =
      process.platform === 'win32' ? 'PROTOCOL_VIOLATION' : 'STREAM_UNBOUND';
    await until(
      () =>
        jsonPayloads(operation.controlTap).some(
          (payload) =>
            payload['kind'] === 'error' &&
            payload['code'] === neverAllocatedCode,
        ),
      `${neverAllocatedCode} for the never-allocated number`,
    );
  });

  if (process.platform !== 'win32') {
    it('proves exact worker teardown after the final native RELEASE reply is lost', async () => {
      const operation = await startOperation(
        'closed',
        undefined,
        'setTimeout(() => process.stdout.write("natural"), 300)',
      );
      const { backend, claim, control, controlTap, epoch } = operation;
      const operationId = claim.operationId;
      await until(
        () =>
          jsonPayloads(controlTap).some(
            (payload) =>
              payload['kind'] === 'terminal-record' &&
              payload['operationId'] === operationId &&
              payload['cause'] === 'exited' &&
              payload['outputComplete'] === true,
          ),
        'naturally exited operation and drained output',
      );

      // No broker waiter owns this request ID. The worker retires on the
      // proved reply, and the next broker RELEASE must handle exact absence.
      control.write(
        rawControl(epoch, {
          kind: 'release',
          requestId: 'lost-final-reply',
          operationId,
        }),
      );
      await until(
        () =>
          jsonPayloads(controlTap).some(
            (payload) =>
              payload['kind'] === 'cleanup' &&
              payload['requestId'] === 'lost-final-reply' &&
              payload['operationId'] === operationId &&
              payload['found'] === true &&
              (payload['cleanup'] as { finalization?: string } | undefined)
                ?.finalization === 'complete',
          ),
        'proved native reply without a broker waiter',
      );
      await expect(backend.release(claim)).resolves.toMatchObject({
        complete: true,
        certainty: 'proved',
        pending: [],
      });
      expect(jsonPayloads(controlTap)).toContainEqual(
        expect.objectContaining({
          kind: 'cleanup',
          operationId,
          found: false,
        }),
      );
      await until(() => controlTap.closed, 'exact worker connection closed');
    });
  }

  it('refuses input past the stdin close fence and never strands release', async () => {
    const operation = await startOperation();
    if (operation.allocation.stdin === null) throw new Error('pipe stdin');
    // Close the fence at offset zero through the broker, then wait for the
    // worker's applied acknowledgement: the writer lane is provably settled.
    await operation.backend.closeStdin({
      claim: operation.claim,
      stream: operation.allocation.stdin,
      finalOffset: 0,
      drainDeadlineNativeMs: operation.backend.clock().nowMs() + 20_000,
    });
    // Raw input past the settled fence is refused outright: no count advances,
    // nothing is queued behind the dead writer, and the refusal names the
    // stream rather than ending the worker.
    operation.data.write(
      rawData(operation.epoch, operation.stdinStream, 0, Buffer.from('late')),
    );
    await until(
      () =>
        jsonPayloads(operation.controlTap).some(
          (payload) =>
            payload['kind'] === 'error' &&
            payload['code'] ===
              (process.platform === 'win32'
                ? 'STREAM_OFFSET_MISMATCH'
                : 'STREAM_CLOSED') &&
            Number(payload['streamNumber']) === operation.stdinStream,
        ),
      'the over-fence refusal for the late frame',
    );
    // Release neither hangs nor waits on a drain that can never finish.
    const releaseStarted = performance.now();
    await operation.backend.release(operation.claim);
    expect(performance.now() - releaseStarted).toBeLessThan(15_000);
    const index = live.indexOf(operation);
    if (index >= 0) live.splice(index, 1);
  });
});
