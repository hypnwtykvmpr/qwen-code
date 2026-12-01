/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * ACCEPTANCE BYT-01 .. BYT-13 (exact bytes, backpressure and fences).
 *
 * Every assertion drives the real experimental broker with the provisioned
 * native bundle over its MCP tool surface, or the real kernel bridge through a
 * `js` cell. Payloads are seeded and position dependent, so a moved, dropped,
 * duplicated or translated byte changes a digest.
 *
 * A test whose name carries a defect id such as `[D20-BYT]` asserts the
 * contract and is declared `it.fails` while that product defect stands. It
 * turns red when the fix lands; then remove `.fails` and the id.
 */

import { randomUUID } from 'node:crypto';
import fs from 'node:fs';
import net from 'node:net';
import { heldSink, type HeldSink } from './fixtures/held-sink.js';
import path from 'node:path';
import { afterEach, describe, expect, it } from 'vitest';

import { cellJson, type CapBroker } from './fixtures/cap/harness.js';
import {
  BrokerPool,
  cancel,
  closeStdin,
  finished,
  fixturePattern,
  nodeSpec,
  pause,
  readAll,
  run,
  seededPayload,
  seededPayloadScript,
  selectorOf,
  settled,
  sha256,
  status,
  streamOf,
  waitFor,
  waitWritable,
  write,
  writeAll,
  type ReadToolResult,
  type RunResult,
  type WaitResult,
} from './fixtures/byt/harness.js';
import { createDefaultLimits } from '../../src/io/limits.js';
import { workerFixturePath } from '../../src/test-support/native-fixtures.js';
import type {
  DiagnosticBundle,
  IoSpec,
  LimitSet,
  OperationStatus,
} from '../../src/io/types.js';

const pool = new BrokerPool();
const servers: net.Server[] = [];

afterEach(async () => {
  for (const server of servers.splice(0)) server.close();
  await pool.closeAll();
});

function limitsWith(edit: (limits: LimitSet) => void): LimitSet {
  const limits = createDefaultLimits();
  edit(limits);
  return limits;
}

const ECHO = 'process.stdin.pipe(process.stdout)';

// ---------------------------------------------------------------------------

describe('BYT-01.1 byte-exact movement and digests', () => {
  it('moves seeded binary payloads across the size grid through stdin and stdout unchanged', async () => {
    const b = await pool.start();
    for (const size of [1, 65_535, 65_536, 262_144, 1_048_576]) {
      const source = seededPayload(size, size * 31 + 7);
      const tee = path.join(b.root, `tee-${size}.bin`);
      const started = await run(
        b,
        nodeSpec(ECHO, {
          stdin: 'pipe',
          output: {
            capture: 'artifact',
            digest: 'sha-256',
            tee: [{ sink: 'file', path: tee, overwrite: true }],
          },
        }),
      );
      const operation = started.operation.operationId;
      const { stdin } = await waitWritable(b, operation);
      const accepted = await writeAll(b, stdin, source, `grid-${size}`);
      expect(accepted).toBe(size);
      const fence = await closeStdin(b, stdin, size);
      expect(fence.ok).toBe(true);
      const done = await waitFor(b, operation, finished, `grid ${size}`);
      expect(done.terminal).toBe('succeeded');
      const input = streamOf(done, 'process-stdin');
      expect(input?.counters).toMatchObject({
        accepted: size,
        written: size,
        discarded: 0,
      });
      const out = streamOf(done, 'process-stdout');
      expect(out?.counters.retained).toBe(size);
      expect(out?.finalOffset).toBe(size);
      const read = await readAll(b, selectorOf(operation, out));
      // Source and sink digest pairs, the declared operation digest, the raw
      // artifact and the tee file all equal the source bytes.
      expect(read.bytes.length).toBe(size);
      expect(sha256(read.bytes)).toBe(sha256(source));
      expect(done.artifacts[0]?.digest).toEqual({
        algorithm: 'sha-256',
        hex: sha256(source),
      });
      expect(sha256(fs.readFileSync(tee))).toBe(sha256(source));
    }
  }, 120_000);

  it('keeps a producer-generated payload byte-exact in the raw artifact, with no newline translation', async () => {
    const b = await pool.start();
    const size = 1_048_576;
    const source = seededPayload(size, 424_242);
    const started = await run(
      b,
      nodeSpec(
        `${seededPayloadScript(size, 424_242)}process.stdout.write(out)`,
        {
          output: { capture: 'artifact', digest: 'sha-256' },
        },
      ),
    );
    const operation = started.operation.operationId;
    const done = await waitFor(b, operation, finished, 'producer payload');
    expect(done.terminal).toBe('succeeded');
    const receipt = done.artifacts[0];
    expect(receipt?.digest?.hex).toBe(sha256(source));
    expect(receipt?.byteRange).toEqual({ start: 0, end: size });
    // The artifact file on disk is the source, including its leading
    // NUL CR LF LF prefix and the split four-byte sequences.
    const artifact = fs.readFileSync(receipt!.localPath);
    expect(artifact.subarray(0, 4)).toEqual(Buffer.from([0, 13, 10, 10]));
    expect(sha256(artifact)).toBe(sha256(source));
  }, 120_000);

  it('moves a native producer pattern and a file stdin unchanged', async () => {
    const b = await pool.start();
    const size = 262_144 + 17;
    const expected = fixturePattern(size, 1_234_567n);
    const native = await run(b, {
      kind: 'spawn',
      program: workerFixturePath(),
      mode: 'bytes',
      args: ['pattern', '--bytes', String(size), '--seed', '1234567'],
      output: { capture: 'artifact', digest: 'sha-256' },
    });
    const nativeDone = await waitFor(
      b,
      native.operation.operationId,
      finished,
      'native pattern',
    );
    expect(nativeDone.terminal).toBe('succeeded');
    expect(nativeDone.artifacts[0]?.digest?.hex).toBe(sha256(expected));
    const nativeRead = await readAll(
      b,
      selectorOf(
        native.operation.operationId,
        streamOf(nativeDone, 'process-stdout'),
      ),
    );
    expect(sha256(nativeRead.bytes)).toBe(sha256(expected));

    const fileSource = seededPayload(65_536 + 3, 99);
    fs.writeFileSync(path.join(b.root, 'source.bin'), fileSource);
    const fromFile = await run(
      b,
      nodeSpec(ECHO, {
        stdin: { file: 'source.bin' },
        output: { capture: 'artifact', digest: 'sha-256' },
      }),
    );
    const fileDone = await waitFor(
      b,
      fromFile.operation.operationId,
      finished,
      'file stdin',
    );
    expect(fileDone.terminal).toBe('succeeded');
    expect(fileDone.artifacts[0]?.digest?.hex).toBe(sha256(fileSource));
  }, 120_000);

  it('performs no encoding conversion on non-ASCII text in bytes mode', async () => {
    const b = await pool.start();
    const started = await run(
      b,
      nodeSpec(ECHO, { stdin: 'pipe', output: { capture: 'artifact' } }),
    );
    const operation = started.operation.operationId;
    const { stdin } = await waitWritable(b, operation);
    const text = 'grüße   中文 \u{1F600}\r\n\0end';
    const reply = await b.call<{ acceptedBytes: number; nextOffset: number }>(
      'io_write',
      {
        session: await b.session(),
        selector: stdin,
        writeId: 'utf8-1',
        offset: 0,
        data: text,
        encoding: 'utf8',
      },
    );
    if (!reply.ok) throw new Error(reply.error.message);
    const bytes = Buffer.from(text, 'utf8');
    expect(reply.result.acceptedBytes).toBe(bytes.length);
    expect((await closeStdin(b, stdin, bytes.length)).ok).toBe(true);
    const done = await waitFor(b, operation, finished, 'utf8 echo');
    const read = await readAll(
      b,
      selectorOf(operation, streamOf(done, 'process-stdout')),
    );
    expect(read.bytes).toEqual(bytes);
  }, 60_000);
});

// ---------------------------------------------------------------------------

describe('BYT-05.1 input fencing and write idempotence', () => {
  it('publishes the reviewed write-ledger defaults', async () => {
    const b = await pool.start();
    const caps = await b.ok<{ limits: LimitSet }>('io_capabilities');
    expect(caps.limits.writes).toEqual({
      writeIdMaxBytes: 128,
      retainedPerDirection: 1_024,
      bytesPerDirection: 262_144,
      bytesPerSession: 2_097_152,
      bytesGlobal: 8_388_608,
    });
    expect(caps.limits.bytes.ioWriteMaxBytes).toBe(262_144);
  }, 60_000);

  it('accepts utf8 and base64 with exact counts, bounds the chunk and refuses an empty write', async () => {
    const b = await pool.start();
    const started = await run(
      b,
      nodeSpec(ECHO, { stdin: 'pipe', output: { capture: 'artifact' } }),
    );
    const operation = started.operation.operationId;
    const { stdin } = await waitWritable(b, operation);
    const session = await b.session();
    const first = await b.ok<{ acceptedBytes: number; nextOffset: number }>(
      'io_write',
      {
        session,
        selector: stdin,
        writeId: 'u-1',
        offset: 0,
        data: 'héllo',
        encoding: 'utf8',
      },
    );
    expect(first).toMatchObject({ acceptedBytes: 6, nextOffset: 6 });
    const second = await write(b, stdin, 'b-1', 6, Buffer.from([0, 255, 10]));
    expect(second.ok && second.result).toMatchObject({
      acceptedBytes: 3,
      nextOffset: 9,
      replayed: false,
    });
    // One byte over the 256 KiB chunk bound is refused before any effect.
    const oversize = await write(b, stdin, 'big', 9, Buffer.alloc(262_145, 1));
    expect(oversize.ok).toBe(false);
    if (!oversize.ok)
      expect(oversize.error).toMatchObject({
        code: 'ARGUMENT_INVALID',
        dimension: 'bytes.ioWriteMaxBytes',
      });
    const atBound = await write(b, stdin, 'bound', 9, Buffer.alloc(262_144, 2));
    expect(atBound.ok && atBound.result.acceptedBytes).toBe(262_144);
    const empty = await write(b, stdin, 'empty', 262_153, Buffer.alloc(0));
    expect(empty.ok).toBe(false);
    if (!empty.ok) expect(empty.error.code).toBe('ARGUMENT_INVALID');
    const snapshot = await status(b, operation);
    expect(streamOf(snapshot, 'process-stdin')?.counters.accepted).toBe(
      262_153,
    );
    expect((await closeStdin(b, stdin, 262_153)).ok).toBe(true);
    await waitFor(b, operation, finished, 'chunk-bound echo');
  }, 60_000);

  it('bounds writeId at 128 UTF-8 bytes, not characters', async () => {
    const b = await pool.start();
    const started = await run(
      b,
      nodeSpec(ECHO, { stdin: 'pipe', output: { capture: 'artifact' } }),
    );
    const operation = started.operation.operationId;
    const { stdin } = await waitWritable(b, operation);
    const ascii128 = 'a'.repeat(128);
    const twoByte64 = 'é'.repeat(64); // 128 UTF-8 bytes
    const twoByte65 = 'é'.repeat(65); // 65 characters, 130 UTF-8 bytes
    expect((await write(b, stdin, ascii128, 0, Buffer.from('a'))).ok).toBe(
      true,
    );
    expect((await write(b, stdin, twoByte64, 1, Buffer.from('b'))).ok).toBe(
      true,
    );
    const over = await write(b, stdin, twoByte65, 2, Buffer.from('c'));
    expect(over.ok).toBe(false);
    if (!over.ok)
      expect(over.error).toMatchObject({
        code: 'ARGUMENT_INVALID',
        dimension: 'writes.writeIdMaxBytes',
      });
    const tooLong = await write(b, stdin, 'a'.repeat(129), 2, Buffer.from('c'));
    expect(tooLong.ok).toBe(false);
    expect(
      streamOf(await status(b, operation), 'process-stdin')?.counters,
    ).toMatchObject({ accepted: 2 });
    expect((await closeStdin(b, stdin, 2)).ok).toBe(true);
    await waitFor(b, operation, finished, 'writeId echo');
  }, 60_000);

  it('replays an identical retry, conflicts on changed content and never duplicates bytes', async () => {
    const b = await pool.start();
    const started = await run(
      b,
      nodeSpec(ECHO, { stdin: 'pipe', output: { capture: 'artifact' } }),
    );
    const operation = started.operation.operationId;
    const { stdin } = await waitWritable(b, operation);
    const one = Buffer.from('first-chunk|');
    const two = Buffer.from('second-chunk');
    const original = await write(b, stdin, 'w-1', 0, one);
    if (!original.ok) throw new Error(original.error.message);
    const retry = await write(b, stdin, 'w-1', 0, one);
    expect(retry.ok && retry.result).toMatchObject({
      acceptedBytes: original.result.acceptedBytes,
      nextOffset: original.result.nextOffset,
      replayed: true,
    });
    const conflict = await write(
      b,
      stdin,
      'w-1',
      0,
      Buffer.from('FIRST-chunk|'),
    );
    expect(conflict.ok).toBe(false);
    if (!conflict.ok) expect(conflict.error.code).toBe('REQUEST_CONFLICT');
    const mismatched = await write(b, stdin, 'w-2', 0, two);
    expect(mismatched.ok).toBe(false);
    if (!mismatched.ok)
      expect(mismatched.error.code).toBe('STREAM_OFFSET_MISMATCH');
    const next = await write(b, stdin, 'w-2', one.length, two);
    expect(next.ok).toBe(true);
    const total = one.length + two.length;
    expect((await closeStdin(b, stdin, total)).ok).toBe(true);
    const done = await waitFor(b, operation, finished, 'replay echo');
    expect(streamOf(done, 'process-stdin')?.counters).toMatchObject({
      accepted: total,
      written: total,
    });
    const read = await readAll(
      b,
      selectorOf(operation, streamOf(done, 'process-stdout')),
    );
    // Duplicate-byte count = 0: the echo is exactly the two chunks once.
    expect(read.bytes.toString()).toBe('first-chunk|second-chunk');
  }, 60_000);

  it('evicts the oldest acknowledgement under the per-direction cap and expires its retry', async () => {
    const b = await pool.start({
      limits: limitsWith((limits) => {
        limits.writes.retainedPerDirection = 4;
      }),
    });
    const started = await run(
      b,
      nodeSpec(ECHO, { stdin: 'pipe', output: { capture: 'artifact' } }),
    );
    const operation = started.operation.operationId;
    const { stdin } = await waitWritable(b, operation);
    for (let index = 0; index < 6; index += 1) {
      const reply = await write(
        b,
        stdin,
        `e-${index}`,
        index,
        Buffer.from('x'),
      );
      expect(reply.ok).toBe(true);
    }
    const snapshot = streamOf(await status(b, operation), 'process-stdin');
    // Six one-byte writes with four retained: the floor is the third write.
    expect(snapshot?.oldestReplayableOffset).toBe(2);
    const expired = await write(b, stdin, 'e-0', 0, Buffer.from('x'));
    expect(expired.ok).toBe(false);
    if (!expired.ok)
      expect(expired.error).toMatchObject({
        code: 'WRITE_RETRY_EXPIRED',
        phase: 'write',
      });
    const replay = await write(b, stdin, 'e-5', 5, Buffer.from('x'));
    expect(replay.ok && replay.result.replayed).toBe(true);
    expect(
      streamOf(await status(b, operation), 'process-stdin')?.counters,
    ).toMatchObject({ accepted: 6 });
    expect((await closeStdin(b, stdin, 6)).ok).toBe(true);
    const done = await waitFor(b, operation, finished, 'eviction echo');
    const read = await readAll(
      b,
      selectorOf(operation, streamOf(done, 'process-stdout')),
    );
    expect(read.bytes.toString()).toBe('xxxxxx');
  }, 60_000);

  it('refuses with a retryable CAPACITY_EXCEEDED before admission when no ledger capacity exists', async () => {
    const b = await pool.start({
      limits: limitsWith((limits) => {
        limits.writes.retainedPerDirection = 0;
      }),
    });
    const started = await run(
      b,
      nodeSpec(ECHO, { stdin: 'pipe', output: { capture: 'artifact' } }),
    );
    const operation = started.operation.operationId;
    const { stdin } = await waitWritable(b, operation);
    const refused = await write(b, stdin, 'z-1', 0, Buffer.from('payload'));
    expect(refused.ok).toBe(false);
    if (!refused.ok)
      expect(refused.error).toMatchObject({
        code: 'CAPACITY_EXCEEDED',
        retryable: true,
      });
    // Never a stored zero-byte success: nothing was admitted or written.
    expect(
      streamOf(await status(b, operation), 'process-stdin')?.counters,
    ).toMatchObject({ accepted: 0, written: 0 });
    expect((await closeStdin(b, stdin, 0)).ok).toBe(true);
    const done = await waitFor(b, operation, finished, 'zero-capacity echo');
    expect(streamOf(done, 'process-stdout')?.counters.retained).toBe(0);
  }, 60_000);

  it('fences stdin at the accepted frontier, repeats the fence state and keeps the opposite direction flowing', async () => {
    const b = await pool.start();
    // The child keeps writing stdout after its stdin ends.
    const started = await run(
      b,
      nodeSpec(
        "let n=0;process.stdin.on('data',d=>{n+=d.length});process.stdin.on('end',()=>{let i=0;const t=setInterval(()=>{process.stdout.write('after-eof-'+i+'|');if(++i===5){clearInterval(t);process.stdout.write('total='+n)}},20)})",
        { stdin: 'pipe', output: { capture: 'artifact' } },
      ),
    );
    const operation = started.operation.operationId;
    const { stdin } = await waitWritable(b, operation);
    expect((await write(b, stdin, 'f-1', 0, Buffer.alloc(10, 7))).ok).toBe(
      true,
    );
    // A final offset below the accepted frontier is rejected before a fence.
    const stale = await closeStdin(b, stdin, 5);
    expect(stale.ok).toBe(false);
    if (!stale.ok) expect(stale.error.code).toBe('STREAM_OFFSET_MISMATCH');
    const beyond = await closeStdin(b, stdin, 11);
    expect(beyond.ok).toBe(false);
    const fenced = await closeStdin(b, stdin, 10);
    if (!fenced.ok) throw new Error(fenced.error.message);
    expect(['queued', 'applied']).toContain(fenced.result.fence);
    // An equal-offset repeat returns the current fence state.
    const repeat = await closeStdin(b, stdin, 10);
    expect(repeat.ok && repeat.result.fence).toBe('applied');
    const conflicting = await closeStdin(b, stdin, 9);
    expect(conflicting.ok).toBe(false);
    const afterFence = await write(b, stdin, 'f-2', 10, Buffer.from('late'));
    expect(afterFence.ok).toBe(false);
    if (!afterFence.ok) expect(afterFence.error.code).toBe('STREAM_CLOSED');
    const done = await waitFor(b, operation, finished, 'fenced child');
    expect(done.terminal).toBe('succeeded');
    const read = await readAll(
      b,
      selectorOf(operation, streamOf(done, 'process-stdout')),
    );
    // The applied writer fence did not stop the opposite direction, and every
    // accepted byte through the final offset reached the child.
    expect(read.bytes.toString()).toBe(
      'after-eof-0|after-eof-1|after-eof-2|after-eof-3|after-eof-4|total=10',
    );
  }, 60_000);

  it('accepts a Uint8Array write from JavaScript with the same acknowledgement', async () => {
    const b = await pool.start();
    const result = await cellJson<{
      ack: { acceptedBytes: number; nextOffset: number; replayed: boolean };
      replay: { replayed: boolean };
      fence: { fence: string };
      operationId: string;
    }>(
      b,
      `const h_u8 = await nodeRepl.io.spawn({
  requestId: nodeRepl.io.newRequestId(), mode: 'bytes',
  program: ${JSON.stringify(process.execPath)},
  args: ['-e', ${JSON.stringify(ECHO)}], stdin: 'pipe',
  output: { capture: 'artifact' },
});
for (;;) { const r = await h_u8.ready(); if (r.launched) break; if (r.status.terminal !== null) throw new Error('ended'); }
const bytes_u8 = Uint8Array.from([0, 1, 2, 254, 255, 10]);
const ack_u8 = await h_u8.write({ stream: h_u8.streams.stdin, writeId: 'js-1', offset: 0, bytes: bytes_u8 });
const replay_u8 = await h_u8.write({ stream: h_u8.streams.stdin, writeId: 'js-1', offset: 0, bytes: bytes_u8 });
const fence_u8 = await h_u8.closeStdin({ stream: h_u8.streams.stdin, finalOffset: 6 });
nodeRepl.write('RESULT ' + JSON.stringify({ ack: ack_u8, replay: replay_u8, fence: fence_u8, operationId: h_u8.operationId }));`,
    );
    expect(result.ack).toMatchObject({
      acceptedBytes: 6,
      nextOffset: 6,
      replayed: false,
    });
    expect(result.replay.replayed).toBe(true);
    const done = await waitFor(b, result.operationId, finished, 'js echo');
    const read = await readAll(
      b,
      selectorOf(result.operationId, streamOf(done, 'process-stdout')),
    );
    expect([...read.bytes]).toEqual([0, 1, 2, 254, 255, 10]);
  }, 60_000);

  it('evicts acknowledgements under the per-session write-ledger byte cap', async () => {
    // Two 256-byte acknowledgement records fit the session cap; the third
    // evicts the oldest completed one, so its retry is expired.
    const b = await pool.start({
      limits: limitsWith((limits) => {
        limits.writes.bytesPerSession = 512;
      }),
    });
    const started = await run(
      b,
      nodeSpec(ECHO, { stdin: 'pipe', output: { capture: 'artifact' } }),
    );
    const operation = started.operation.operationId;
    const { stdin } = await waitWritable(b, operation);
    for (let index = 0; index < 3; index += 1)
      expect(
        (await write(b, stdin, `s-${index}`, index, Buffer.from('y'))).ok,
      ).toBe(true);
    try {
      expect(
        streamOf(await status(b, operation), 'process-stdin')
          ?.oldestReplayableOffset,
      ).toBe(1);
      const expired = await write(b, stdin, 's-0', 0, Buffer.from('y'));
      expect(expired.ok).toBe(false);
    } finally {
      await closeStdin(b, stdin, 3);
      await waitFor(b, operation, settled, 'session-cap echo');
    }
  }, 60_000);

  it('evicts acknowledgements under the global write-ledger byte cap', async () => {
    const b = await pool.start({
      limits: limitsWith((limits) => {
        limits.writes.bytesGlobal = 512;
      }),
    });
    const started = await run(
      b,
      nodeSpec(ECHO, { stdin: 'pipe', output: { capture: 'artifact' } }),
    );
    const operation = started.operation.operationId;
    const { stdin } = await waitWritable(b, operation);
    for (let index = 0; index < 3; index += 1)
      expect(
        (await write(b, stdin, `g-${index}`, index, Buffer.from('y'))).ok,
      ).toBe(true);
    try {
      expect(
        streamOf(await status(b, operation), 'process-stdin')
          ?.oldestReplayableOffset,
      ).toBe(1);
    } finally {
      await closeStdin(b, stdin, 3);
      await waitFor(b, operation, settled, 'global-cap echo');
    }
  }, 60_000);
});

// ---------------------------------------------------------------------------

/** The global queued-byte reservation the broker reports through io_diagnose. */
async function queuedGlobal(b: CapBroker): Promise<number> {
  const bundle = await b.ok<DiagnosticBundle>('io_diagnose');
  const row = bundle.capacity.dimensions.find(
    (dimension) => dimension.name === 'bytes.queuedGlobal',
  );
  if (row === undefined) throw new Error('bytes.queuedGlobal is not reported');
  return row.used;
}

/** A tee sink the test drains only when told to: a named pipe or a FIFO. */
async function heldPipe(): Promise<HeldSink> {
  return heldSink(servers);
}

describe('BYT-02.1 configured caps under a slow consumer', () => {
  it('publishes the exact byte, frame-class and queue defaults', async () => {
    const b = await pool.start();
    const caps = await b.ok<{ limits: LimitSet }>('io_capabilities');
    expect(caps.limits.bytes).toMatchObject({
      dataChunk: 65_536,
      dataFrameMax: 262_144,
      ioControlFrameMax: 1_048_576,
      rawChunkMax: 262_144,
      queuedPerStream: 4_194_304,
      queuedPerSession: 33_554_432,
      queuedGlobal: 134_217_728,
    });
    expect(caps.limits.control.priorityFrameMax).toBe(4_096);
  }, 60_000);

  it('keeps queued bytes within the per-stream cap plus one chunk while a slow consumer holds output', async () => {
    const b = await pool.start();
    const sink = await heldPipe();
    const total = 16 * 1_048_576;
    const started = await run(
      b,
      nodeSpec(
        `const c=Buffer.alloc(65536,120);let left=${total};function go(){while(left>0){left-=65536;if(!process.stdout.write(c)){process.stdout.once('drain',go);return}}}go()`,
        {
          output: {
            capture: 'discard',
            tee: [{ sink: 'file', path: sink.path, overwrite: true }],
          },
        },
      ),
    );
    const operation = started.operation.operationId;
    const limits = createDefaultLimits();
    const bound = limits.bytes.queuedPerStream + limits.bytes.dataChunk;
    // A high-water time series while the consumer reads nothing.
    const series: number[] = [];
    const sampleUntil = performance.now() + 3_000;
    while (performance.now() < sampleUntil) {
      series.push(await queuedGlobal(b));
      await pause(50);
    }
    const held = await status(b, operation);
    expect(held.terminal).toBeNull();
    expect(Math.max(...series)).toBeLessThanOrEqual(bound);
    // The producer is held back, not dropped: far less than the total moved.
    const accepted = streamOf(held, 'process-stdout')?.counters.accepted ?? 0;
    expect(accepted).toBeLessThan(total);
    sink.release();
    const done = await waitFor(b, operation, settled, 'slow consumer drained');
    expect(done.terminal).toBe('succeeded');
    await sink.ended;
    expect(sink.received().length).toBe(total);
    expect(streamOf(done, 'process-stdout')?.counters.discarded).toBe(total);
    sink.close();
  }, 120_000);

  it('refuses work whose queued-byte reservation would exceed a configured cap', async () => {
    const b = await pool.start({
      limits: limitsWith((limits) => {
        limits.bytes.queuedGlobal = 1_024;
      }),
    });
    const session = await b.session();
    const reply = await b.call<RunResult>('io_run', {
      session,
      requestId: b.requestId(),
      spec: nodeSpec("require('fs').writeFileSync('launched','x')", {
        output: { capture: 'artifact' },
      }),
      waitMs: 30_000,
    });
    let error: { code: string; dimension?: string } | null = null;
    if (!reply.ok) error = reply.error;
    else {
      const done = await waitFor(
        b,
        reply.result.operation.operationId,
        settled,
        'refused admission',
      );
      expect(done.terminal).toBe('failed');
      const cause = done.terminalCause;
      error =
        cause !== null && 'error' in cause
          ? (cause.error as { code: string; dimension?: string })
          : null;
    }
    expect(error?.code).toBe('CAPACITY_EXCEEDED');
    expect(String(error?.dimension)).toMatch(/^bytes\.queued/);
    expect(fs.existsSync(path.join(b.root, 'launched'))).toBe(false);
  }, 60_000);
});

// ---------------------------------------------------------------------------

const FLOOD =
  'const c=Buffer.alloc(65536,120);function f(){for(let i=0;i<8;i++){process.stdout.write(c);process.stderr.write(c)}setImmediate(f)}f()';
const TICKER =
  "let i=0;setInterval(()=>process.stdout.write('tick-'+(i++)+'|'),10)";

async function waitJsRunning(
  b: CapBroker,
  session: string,
  requestId: string,
): Promise<void> {
  const deadline = performance.now() + 20_000;
  while (performance.now() < deadline) {
    const reply = await b.call<{ phase: string }>('js_status', {
      session,
      requestId,
    });
    if (reply.ok && reply.result.phase === 'running') return;
    await pause(20);
  }
  throw new Error('the busy cell never reached running');
}

function floodStatusFacts(value: OperationStatus | null) {
  if (value === null) return null;
  return {
    state: value.state,
    terminal: value.terminal,
    terminalCause: value.terminalCause,
    secondaryErrors: value.secondaryErrors,
    cleanup: value.cleanupPredicates,
    milestones: value.milestones,
    streams: value.streams.map(
      ({ stream, counters, disposition, finalOffset }) => ({
        kind: stream.kind,
        counters,
        disposition,
        finalOffset,
      }),
    ),
  };
}

describe('BYT-06.1 cancellation service under flood', () => {
  it('acknowledges cancellation within 250 ms under data and control floods with a stuck kernel', async () => {
    const b = await pool.start();
    const session = await b.session();
    const ticker = await run(
      b,
      nodeSpec(TICKER, { output: { capture: 'preview' } }),
    );
    const flood = await run(
      b,
      nodeSpec(FLOOD, { output: { capture: 'preview' } }),
    );
    const floodId = flood.operation.operationId;
    const tickerId = ticker.operation.operationId;
    await waitFor(
      b,
      floodId,
      (value) =>
        (streamOf(value, 'process-stdout')?.counters.accepted ?? 0) >
          1_048_576 &&
        (streamOf(value, 'process-stderr')?.counters.accepted ?? 0) > 1_048_576,
      'both data floods running',
    );
    // A stuck JS kernel.
    const busyId = b.requestId();
    const busy = b.client
      .callTool({
        name: 'js',
        arguments: {
          session,
          requestId: busyId,
          code: 'while (true) {}',
          timeout_ms: 20_000,
        },
      })
      .then(
        () => undefined,
        () => undefined,
      );
    await waitJsRunning(b, session, busyId);
    // A control flood: status and wait requests in flight continuously.
    let flooding = true;
    const controlLatencies: number[] = [];
    let lastFloodPoll: OperationStatus | null = null;
    const control = (async () => {
      while (flooding) {
        const begun = performance.now();
        const [floodStatus] = await Promise.all([
          b.ok<OperationStatus>('io_status', { session, operation: floodId }),
          b.ok('io_wait', { session, operation: floodId, maxWaitMs: 20 }),
          b.ok('io_status', { session, operation: tickerId }),
        ]);
        lastFloodPoll = floodStatus;
        controlLatencies.push(performance.now() - begun);
        // The in-memory transport settles on microtasks; yield one timer turn
        // so this client loop cannot starve the timers it shares the process
        // with. The broker sees a request stream at least every millisecond.
        await pause(1);
      }
    })();
    const tickerBefore =
      streamOf(await status(b, tickerId), 'process-stdout')?.counters
        .accepted ?? 0;
    await pause(300);
    const beforeCancel = lastFloodPoll;
    const { result, elapsedMs } = await cancel(b, floodId);
    expect(result.requested).toBe(true);
    expect(elapsedMs).toBeLessThanOrEqual(250);
    // io_status and io_wait stayed serviceable and the unrelated stream moved.
    await pause(300);
    flooding = false;
    await control;
    expect(controlLatencies.length).toBeGreaterThan(0);
    expect(Math.max(...controlLatencies)).toBeLessThan(2_000);
    const tickerAfter =
      streamOf(await status(b, tickerId), 'process-stdout')?.counters
        .accepted ?? 0;
    expect(tickerAfter).toBeGreaterThan(tickerBefore);
    const cancelled = await waitFor(b, floodId, settled, 'flood cancelled');
    expect(
      cancelled.terminal,
      cancelled.terminal === 'cancelled'
        ? undefined
        : JSON.stringify({
            cancel: result,
            elapsedMs,
            lastPreCancelPoll: floodStatusFacts(beforeCancel),
            settled: floodStatusFacts(cancelled),
          }),
    ).toBe('cancelled');
    await cancel(b, tickerId);
    await waitFor(b, tickerId, settled, 'ticker cancelled');
    // Cancelling the stuck cell replaces the kernel, so it goes last.
    await b.ok('js_cancel', { session, requestId: busyId });
    await busy;
  }, 120_000);
});

// ---------------------------------------------------------------------------

describe('BYT-07.1 interactive first byte and honest rendering', () => {
  it('publishes the preview, token and raw-read defaults', async () => {
    const b = await pool.start();
    const caps = await b.ok<{ limits: LimitSet }>('io_capabilities');
    expect(caps.limits.bytes).toMatchObject({
      modelPreviewDefault: 8_192,
      modelPreviewTokenBudget: 2_000,
      ioReadMaxBytes: 262_144,
    });
    expect(caps.limits.managed.resultMaxBytes).toBe(1_048_576);
  }, 60_000);

  it('bounds the default preview with an explicit cursor and reports actual budget consumption', async () => {
    const b = await pool.start();
    const session = await b.session();
    const started = await run(
      b,
      nodeSpec(
        "process.stdout.write('o'.repeat(20000));process.stderr.write('\\u00e9'.repeat(3000))",
        { output: { capture: 'artifact' } },
      ),
    );
    const operation = started.operation.operationId;
    await waitFor(b, operation, finished, 'preview producer');
    const waited = await b.ok<WaitResult>('io_wait', {
      session,
      operation,
      cursor: { stdout: 0, stderr: 0 },
      maxWaitMs: 100,
    });
    const output = waited.output;
    expect(output).toBeDefined();
    const streams = output!.streams;
    const stdout = streams.find((entry) => entry.name === 'stdout');
    const stderr = streams.find((entry) => entry.name === 'stderr');
    expect(stdout?.truncated).toBe(true);
    expect(Buffer.byteLength(stdout!.text, 'utf8')).toBeLessThanOrEqual(8_192);
    expect(stdout!.cursor).toBe(Buffer.byteLength(stdout!.text, 'utf8'));
    expect(stderr).toBeDefined();
    // budget.bytes is the actual visible consumption summed across streams.
    const visible = streams.reduce(
      (sum, entry) =>
        sum + Buffer.byteLength(entry.renderedText ?? entry.text, 'utf8'),
      0,
    );
    expect(output!.budget.bytes).toBe(visible);
    expect(output!.budget.estimatedTokens).toBeGreaterThan(0);
    expect(output!.budget.estimatedTokens).toBeLessThanOrEqual(2_000);
  }, 60_000);

  it('decodes split UTF-8 without consuming a partial sequence and marks invalid bytes, while raw bytes stay authoritative', async () => {
    const b = await pool.start();
    const session = await b.session();
    // "a" + U+1F600 (4 bytes) + invalid 0xFF + "z"
    const raw = Buffer.concat([
      Buffer.from('a'),
      Buffer.from('\u{1F600}', 'utf8'),
      Buffer.from([0xff]),
      Buffer.from('z'),
    ]);
    const started = await run(
      b,
      nodeSpec(
        `process.stdout.write(Buffer.from(${JSON.stringify([...raw])}))`,
        { output: { capture: 'artifact' } },
      ),
    );
    const operation = started.operation.operationId;
    const done = await waitFor(b, operation, finished, 'split producer');
    const selector = selectorOf(operation, streamOf(done, 'process-stdout'));
    // A three-byte window ends inside the four-byte sequence.
    const first = await b.ok<ReadToolResult>('io_read', {
      session,
      selector,
      cursor: 0,
      maxBytes: 3,
      decoder: 'utf-8-lossy',
    });
    expect(first.data).toBe('a');
    expect(first.cursor).toBe(1);
    const second = await b.ok<ReadToolResult>('io_read', {
      session,
      selector,
      cursor: first.cursor,
      maxBytes: 16,
      decoder: 'utf-8-lossy',
    });
    expect(second.data).toBe('\u{1F600}\u{FFFD}z');
    expect(second.cursor).toBe(raw.length);
    const strict = await b.call<ReadToolResult>('io_read', {
      session,
      selector,
      cursor: 5,
      maxBytes: 16,
      decoder: 'utf-8',
    });
    // Strict decoding never silently replaces the invalid byte.
    if (strict.ok) expect(strict.result.data).not.toBe('\u{FFFD}z');
    else expect(strict.error.code).toMatch(/^[A-Z_]+$/);
    const bytes = await readAll(b, selector);
    expect(bytes.bytes).toEqual(raw);
    expect(sha256(fs.readFileSync(done.artifacts[0]!.localPath))).toBe(
      sha256(raw),
    );
  }, 60_000);

  it('serves independent retained cursors to two readers with a monotonic byte cursor', async () => {
    const b = await pool.start();
    const session = await b.session();
    const source = seededPayload(100_000, 5);
    const started = await run(
      b,
      nodeSpec(`${seededPayloadScript(100_000, 5)}process.stdout.write(out)`, {
        output: { capture: 'artifact' },
      }),
    );
    const operation = started.operation.operationId;
    const done = await waitFor(b, operation, finished, 'two readers');
    const selector = selectorOf(operation, streamOf(done, 'process-stdout'));
    const readers = [
      { size: 7_000, cursor: 0, chunks: [] as Buffer[] },
      { size: 30_001, cursor: 0, chunks: [] as Buffer[] },
    ];
    while (readers.some((reader) => reader.cursor < source.length)) {
      for (const reader of readers) {
        if (reader.cursor >= source.length) continue;
        const page = await b.ok<ReadToolResult>('io_read', {
          session,
          selector,
          cursor: reader.cursor,
          maxBytes: reader.size,
          decoder: 'bytes',
        });
        expect(page.cursor).toBeGreaterThan(reader.cursor);
        reader.chunks.push(Buffer.from(page.data, 'base64'));
        reader.cursor = page.cursor;
      }
    }
    for (const reader of readers)
      expect(Buffer.concat(reader.chunks)).toEqual(source);
  }, 60_000);

  it('delivers an available first byte to a waiting reader without coalescing delay', async () => {
    const b = await pool.start();
    const session = await b.session();
    const samples: number[] = [];
    for (let attempt = 0; attempt < 3; attempt += 1) {
      const started = await run(
        b,
        nodeSpec(
          "setTimeout(()=>{process.stdout.write('T'+Date.now()+'|');setTimeout(()=>{},300)},400)",
          { output: { capture: 'preview' } },
        ),
      );
      const operation = started.operation.operationId;
      for (;;) {
        const waited = await b.ok<WaitResult>('io_wait', {
          session,
          operation,
          cursor: { stdout: 0 },
          maxWaitMs: 2_000,
        });
        const text =
          waited.output?.streams.find((entry) => entry.name === 'stdout')
            ?.text ?? '';
        const match = /T(\d+)\|/.exec(text);
        if (match !== null) {
          samples.push(Date.now() - Number(match[1]));
          break;
        }
        if (waited.status.terminal !== null)
          throw new Error('the first byte was never observed');
      }
      await waitFor(b, operation, settled, 'first-byte child');
    }
    // End to end from the child's write to the waiting MCP reader; the clause
    // bounds coalescing at 10 ms, the remainder is pipe and IPC transit.
    expect(Math.min(...samples)).toBeLessThanOrEqual(50);
  }, 60_000);
});

// ---------------------------------------------------------------------------

/** Lines a child printed for one stream, in order. */
function linesOf(bytes: Buffer): string[] {
  return bytes
    .toString('utf8')
    .split('\n')
    .filter((line) => line !== '');
}

describe('BYT-08.1 no global output attribution', () => {
  it('never reassigns stdout or stderr between concurrent operations', async () => {
    const b = await pool.start();
    const count = 300;
    const tags = ['alpha', 'beta', 'gamma'];
    // One session for all three: open it before the concurrent starts.
    await b.session();
    const started = await Promise.all(
      tags.map((tag) =>
        run(
          b,
          nodeSpec(
            `let i=0;const t=setInterval(()=>{for(let k=0;k<10&&i<${count};k++,i++){process.stdout.write('${tag}-out-'+i+'\\n');process.stderr.write('${tag}-err-'+i+'\\n')}if(i>=${count})clearInterval(t)},1)`,
            { output: { capture: 'artifact' } },
          ),
        ),
      ),
    );
    const identities = new Set<string>();
    for (const [index, entry] of started.entries()) {
      const tag = tags[index]!;
      const operation = entry.operation.operationId;
      const done = await waitFor(b, operation, finished, `${tag} output`);
      expect(done.terminal).toBe('succeeded');
      const out = streamOf(done, 'process-stdout');
      const err = streamOf(done, 'process-stderr');
      expect(out).toBeDefined();
      expect(err).toBeDefined();
      for (const stream of [out!, err!]) {
        // The stream identity matrix: one unique live identity per stream.
        const identity = JSON.stringify([
          stream.stream.owner,
          stream.stream.workerIncarnation,
          stream.stream.operationId,
          stream.stream.streamNumber,
          stream.stream.direction,
        ]);
        expect(identities.has(identity)).toBe(false);
        identities.add(identity);
        expect(stream.stream.operationId).toBe(operation);
      }
      expect(out!.stream.streamNumber).not.toBe(err!.stream.streamNumber);
      const stdout = linesOf(
        (await readAll(b, selectorOf(operation, out))).bytes,
      );
      const stderr = linesOf(
        (await readAll(b, selectorOf(operation, err))).bytes,
      );
      expect(stdout).toEqual(
        Array.from({ length: count }, (_, i) => `${tag}-out-${i}`),
      );
      expect(stderr).toEqual(
        Array.from({ length: count }, (_, i) => `${tag}-err-${i}`),
      );
    }
    expect(identities.size).toBe(tags.length * 2);
  }, 120_000);

  it('keeps a stderr flood from reordering or reassigning stdout, with no invented combined order', async () => {
    const b = await pool.start();
    const session = await b.session();
    const started = await run(
      b,
      nodeSpec(
        "const big=Buffer.alloc(65536,101);for(let i=0;i<500;i++){process.stdout.write('m'+i+'\\n');if(i%5===0)process.stderr.write(big)}",
        { output: { capture: 'artifact' } },
      ),
    );
    const operation = started.operation.operationId;
    const done = await waitFor(b, operation, finished, 'stderr flood');
    const out = streamOf(done, 'process-stdout');
    const err = streamOf(done, 'process-stderr');
    expect(
      linesOf((await readAll(b, selectorOf(operation, out))).bytes),
    ).toEqual(Array.from({ length: 500 }, (_, i) => `m${i}`));
    const stderrBytes = (await readAll(b, selectorOf(operation, err))).bytes;
    expect(stderrBytes.length).toBe(100 * 65_536);
    expect(stderrBytes.every((byte) => byte === 101)).toBe(true);
    // The preview reports each stream on its own cursor; nothing merges them.
    const waited = await b.ok<WaitResult>('io_wait', {
      session,
      operation,
      cursor: { stdout: 0, stderr: 0 },
      maxWaitMs: 100,
    });
    const names = (waited.output?.streams ?? []).map((entry) => entry.name);
    expect(names.sort()).toEqual(['stderr', 'stdout']);
    expect(waited.cursor.stdout).not.toBeUndefined();
    expect(waited.cursor.stderr).not.toBeUndefined();
  }, 120_000);

  it('keeps output addressable through io_list after its JS variable is lost', async () => {
    const b = await pool.start();
    const session = await b.session();
    const cell = await b.cell(
      `let lost_out = await nodeRepl.io.spawn({
  requestId: nodeRepl.io.newRequestId(), mode: 'bytes',
  program: ${JSON.stringify(process.execPath)},
  args: ['-e', "process.stdout.write('orphan-output')"],
  output: { capture: 'artifact' },
});
nodeRepl.write(lost_out.operationId);
lost_out = null;`,
    );
    expect(cell.terminal).toBe('succeeded');
    const operation = cell.operations[0]?.operationId;
    expect(operation).toBeDefined();
    await b.cell('if (lost_out !== null) throw new Error("still bound");');
    const done = await waitFor(b, operation!, finished, 'orphaned output');
    const listed = await b.ok<{ operations: Array<{ operationId: string }> }>(
      'io_list',
      { session },
    );
    expect(listed.operations.map((entry) => entry.operationId)).toContain(
      operation,
    );
    const read = await readAll(
      b,
      selectorOf(operation!, streamOf(done, 'process-stdout')),
    );
    expect(read.bytes.toString()).toBe('orphan-output');
  }, 60_000);
});

// ---------------------------------------------------------------------------

describe('BYT-09.1 tee and lossy preview semantics', () => {
  it('attaches lossless tee branches before the producer starts and gives each identical bytes and hashes', async () => {
    const b = await pool.start();
    const size = 1_048_576 + 333;
    const source = seededPayload(size, 77);
    const branches = [1, 2, 3].map((index) =>
      path.join(b.root, `branch-${index}.bin`),
    );
    const started = await run(
      b,
      nodeSpec(`${seededPayloadScript(size, 77)}process.stdout.write(out)`, {
        output: {
          capture: 'artifact',
          digest: 'sha-256',
          tee: branches.map((file) => ({
            sink: 'file',
            path: file,
            overwrite: true,
          })),
        },
      }),
    );
    const done = await waitFor(
      b,
      started.operation.operationId,
      finished,
      'three tee branches',
    );
    expect(done.terminal).toBe('succeeded');
    // Byte zero is present in every branch: the tee existed before the
    // producer's first write.
    const hashes = branches.map((file) => sha256(fs.readFileSync(file)));
    expect(new Set(hashes)).toEqual(new Set([sha256(source)]));
    expect(done.artifacts[0]?.digest?.hex).toBe(sha256(source));
    expect(streamOf(done, 'process-stdout')?.counters.discarded).toBe(0);
  }, 120_000);

  it('applies backpressure from a slow lossless branch instead of dropping bytes', async () => {
    const b = await pool.start();
    const sink = await heldPipe();
    const fileBranch = path.join(b.root, 'fast-branch.bin');
    const size = 8 * 1_048_576;
    const started = await run(
      b,
      nodeSpec(`${seededPayloadScript(size, 3)}process.stdout.write(out)`, {
        output: {
          capture: 'artifact',
          digest: 'sha-256',
          tee: [
            { sink: 'file', path: fileBranch, overwrite: true },
            { sink: 'file', path: sink.path, overwrite: true },
          ],
        },
      }),
    );
    const operation = started.operation.operationId;
    // Backpressure observation: with the slow branch unread, intake stops
    // short of the payload and stays put.
    await waitFor(
      b,
      operation,
      (value) =>
        (streamOf(value, 'process-stdout')?.counters.accepted ?? 0) > 0,
      'the slow branch connected',
    );
    // Intake fills the OS pipe buffer, then plateaus: two readings 500 ms
    // apart that agree, well short of the payload.
    let previous = -1;
    let plateau = -1;
    const plateauDeadline = performance.now() + 20_000;
    while (performance.now() < plateauDeadline) {
      const accepted =
        streamOf(await status(b, operation), 'process-stdout')?.counters
          .accepted ?? 0;
      if (accepted > 0 && accepted === previous) {
        plateau = accepted;
        break;
      }
      previous = accepted;
      await pause(500);
    }
    expect(plateau).toBeGreaterThan(0);
    expect(plateau).toBeLessThan(size);
    const held = await status(b, operation);
    expect(held.terminal).toBeNull();
    expect(held.outputComplete).toBe(false);
    sink.release();
    const done = await waitFor(b, operation, finished, 'slow branch drained');
    await sink.ended;
    const source = seededPayload(size, 3);
    expect(sha256(sink.received())).toBe(sha256(source));
    expect(sha256(fs.readFileSync(fileBranch))).toBe(sha256(source));
    expect(done.artifacts[0]?.digest?.hex).toBe(sha256(source));
    expect(streamOf(done, 'process-stdout')?.counters.discarded).toBe(0);
    sink.close();
  }, 120_000);

  it('reports exact dropped ranges for a lossy preview while a lossless tee keeps every byte', async () => {
    const b = await pool.start();
    const tee = path.join(b.root, 'lossless.bin');
    const started = await run(
      b,
      nodeSpec('process.stdout.write(Buffer.alloc(5000, 112))', {
        output: {
          capture: 'preview',
          previewBytes: 1_000,
          tee: [{ sink: 'file', path: tee, overwrite: true }],
        },
      }),
    );
    const operation = started.operation.operationId;
    const done = await waitFor(b, operation, settled, 'lossy preview');
    const out = streamOf(done, 'process-stdout');
    expect(out?.counters).toMatchObject({
      accepted: 5_000,
      retained: 1_000,
      discarded: 4_000,
    });
    expect(out?.disposition).toBe('preview-truncated');
    expect(out?.gaps?.ranges).toEqual([
      {
        streamNumber: out!.stream.streamNumber,
        direction: 'out',
        start: 1_000,
        end: 5_000,
        cause: 'lossy-preview',
      },
    ]);
    expect(fs.readFileSync(tee)).toEqual(Buffer.alloc(5_000, 112));
  }, 60_000);
});

// ---------------------------------------------------------------------------

describe('BYT-13.1 bounded exact gap evidence and managed result envelopes', () => {
  it('publishes the gap and managed-envelope defaults', async () => {
    const b = await pool.start();
    const caps = await b.ok<{ limits: LimitSet }>('io_capabilities');
    expect(caps.limits.gaps).toEqual({
      pageMax: 256,
      rangesPerStreamDirection: 65_536,
      terminalReservePerStreamDirection: 1_024,
      diskBytesPerStreamDirection: 8_388_608,
      diskBytesPerSession: 16_777_216,
      diskBytesGlobal: 67_108_864,
      residentBytesPerStreamDirection: 262_144,
      residentBytesPerSession: 2_097_152,
      residentBytesGlobal: 8_388_608,
    });
    expect(caps.limits.managed.resultMaxBytes).toBe(1_048_576);
  }, 60_000);

  it('uses the GapRecord vocabulary with no artifact-disposition fields and pages through io_read', async () => {
    const b = await pool.start();
    const session = await b.session();
    const started = await run(
      b,
      nodeSpec('process.stdout.write(Buffer.alloc(3000, 113))', {
        output: { capture: 'preview', previewBytes: 512 },
      }),
    );
    const operation = started.operation.operationId;
    const done = await waitFor(b, operation, settled, 'gap producer');
    const out = streamOf(done, 'process-stdout');
    const page = out?.gaps;
    expect(page).not.toBeNull();
    expect(Object.keys(page!).sort()).toEqual(
      [
        'direction',
        'nextCursor',
        'ranges',
        'retainedRanges',
        'streamNumber',
        'truncated',
      ].sort(),
    );
    expect(page!.ranges.length).toBeLessThanOrEqual(256);
    for (const record of page!.ranges)
      expect(Object.keys(record).sort()).toEqual(
        ['cause', 'direction', 'end', 'start', 'streamNumber'].sort(),
      );
    const read = await b.ok<ReadToolResult>('io_read', {
      session,
      selector: selectorOf(operation, out),
      cursor: 0,
      maxBytes: 4_096,
      decoder: 'bytes',
    });
    expect(read.gaps.ranges).toEqual(page!.ranges);
    expect(read.gaps.nextCursor).toBeNull();
    expect(read.gaps.truncated).toBe(false);
    expect(Buffer.from(read.data, 'base64')).toEqual(Buffer.alloc(512, 113));
  }, 60_000);

  it('fits a large read inside the encoded managed-result limit and pages the rest exactly', async () => {
    const cap = 65_536;
    const b = await pool.start({
      limits: limitsWith((limits) => {
        limits.managed.resultMaxBytes = cap;
      }),
    });
    const size = 300_000;
    const source = seededPayload(size, 13);
    const started = await run(
      b,
      nodeSpec(`${seededPayloadScript(size, 13)}process.stdout.write(out)`, {
        output: { capture: 'artifact' },
      }),
    );
    const operation = started.operation.operationId;
    const done = await waitFor(b, operation, finished, 'enveloped producer');
    const selector = selectorOf(operation, streamOf(done, 'process-stdout'));
    const session = await b.session();
    const chunks: Buffer[] = [];
    let cursor = 0;
    let pages = 0;
    while (cursor < size) {
      const reply = await b.client.callTool({
        name: 'io_read',
        arguments: {
          session,
          selector,
          cursor,
          maxBytes: 262_144,
          decoder: 'bytes',
        },
      });
      // The encoded size is counted after base64 and JSON escaping.
      expect(
        Buffer.byteLength(JSON.stringify(reply), 'utf8'),
      ).toBeLessThanOrEqual(cap);
      const envelope = reply.structuredContent as {
        ok: boolean;
        result: ReadToolResult;
      };
      expect(envelope.ok).toBe(true);
      expect(envelope.result.cursor).toBeGreaterThan(cursor);
      chunks.push(Buffer.from(envelope.result.data, 'base64'));
      cursor = envelope.result.cursor;
      pages += 1;
    }
    expect(pages).toBeGreaterThan(Math.ceil((size * 4) / 3 / cap) - 1);
    expect(Buffer.concat(chunks)).toEqual(source);
  }, 60_000);
});

// ---------------------------------------------------------------------------

describe('BYT-03.1 control frames overtake held data with final-offset fences', () => {
  it('never claims outputComplete before the final offset reconciles with every accepted byte', async () => {
    const b = await pool.start();
    const size = 4 * 1_048_576;
    const started = await run(
      b,
      nodeSpec(`process.stdout.write(Buffer.alloc(${size}, 97))`, {
        output: { capture: 'artifact' },
      }),
    );
    const operation = started.operation.operationId;
    let observedComplete = 0;
    const deadline = performance.now() + 60_000;
    for (;;) {
      const value = await status(b, operation);
      for (const stream of value.streams) {
        if (stream.outputComplete) {
          expect(stream.finalOffset).not.toBeNull();
          expect(stream.counters.accepted).toBe(stream.finalOffset);
        }
      }
      if (value.outputComplete) {
        observedComplete += 1;
        for (const stream of value.streams)
          expect(stream.finalOffset).toBe(stream.counters.accepted);
        expect(streamOf(value, 'process-stdout')?.finalOffset).toBe(size);
      }
      if (finished(value)) break;
      if (performance.now() > deadline) throw new Error('never finished');
      await pause(5);
    }
    expect(observedComplete).toBeGreaterThan(0);
  }, 120_000);

  it('keeps an applied writer fence distinct from producer EOF on the opposite direction', async () => {
    const b = await pool.start();
    // The child never reads its stdin, so the writer fence has accepted bytes
    // still queued, and it keeps writing stdout well past the fence.
    const started = await run(
      b,
      // Paused stdout writes keep the child alive; stdin resumes after 1.2 s so
      // the fence can be observed both queued and applied. The producer writes
      // for 15 s so a loaded host cannot finish it before the fence is read.
      nodeSpec(
        "process.stdin.pause();setTimeout(()=>process.stdin.resume(),1200);let i=0;const t=setInterval(()=>{process.stdout.write('after'+i+'|');if(++i===600)clearInterval(t)},25)",
        { stdin: 'pipe', output: { capture: 'artifact' } },
      ),
    );
    const operation = started.operation.operationId;
    const { stdin } = await waitWritable(b, operation);
    // Accepted bytes the child has not read: the fence can only be queued.
    const accepted = await write(
      b,
      stdin,
      'eof-1',
      0,
      Buffer.alloc(150_000, 3),
    );
    expect(accepted.ok).toBe(true);
    if (!accepted.ok) return;
    const fenced = await closeStdin(b, stdin, accepted.result.nextOffset);
    if (!fenced.ok) throw new Error(fenced.error.message);
    // The response names the fence state. A queued fence must become applied
    // once the accepted bytes reach the operating system, and an applied fence
    // never claims anything about the read side.
    expect(['queued', 'applied']).toContain(fenced.result.fence);
    if (fenced.result.fence === 'queued') {
      const appliedBy = performance.now() + 30_000;
      let state: 'queued' | 'applied' = 'queued';
      while (performance.now() < appliedBy && state === 'queued') {
        await pause(50);
        const repeat = await closeStdin(b, stdin, accepted.result.nextOffset);
        if (!repeat.ok) throw new Error(repeat.error.message);
        state = repeat.result.fence;
        expect((await status(b, operation)).terminal).toBeNull();
      }
      expect(state).toBe('applied');
    }
    const progressed = await waitFor(
      b,
      operation,
      (value) =>
        (streamOf(value, 'process-stdout')?.counters.accepted ?? 0) > 0,
      'stdout after the writer fence',
    );
    const out = streamOf(progressed, 'process-stdout');
    // The applied writer fence proves only the local writer action: the read
    // side is still open, so there is no producer EOF and no completion claim.
    expect(progressed.terminal).toBeNull();
    expect(progressed.outputComplete).toBe(false);
    expect(out?.finalOffset).toBeNull();
    const done = await waitFor(b, operation, finished, 'producer eof');
    const eof = streamOf(done, 'process-stdout');
    // Producer EOF alone is the clean read-data completion fence.
    expect(eof?.finalOffset).toBe(eof?.counters.accepted);
    expect(done.outputComplete).toBe(true);
  }, 60_000);

  it('keeps an interrupted capture honest partial output after cancellation', async () => {
    const b = await pool.start();
    const started = await run(
      b,
      nodeSpec(
        'const c=Buffer.alloc(65536,98);setInterval(()=>process.stdout.write(c),5)',
        { output: { capture: 'artifact' } },
      ),
    );
    const operation = started.operation.operationId;
    await waitFor(
      b,
      operation,
      (value) =>
        (streamOf(value, 'process-stdout')?.counters.accepted ?? 0) > 262_144,
      'partial producer running',
    );
    const { result } = await cancel(b, operation);
    expect(result.requested).toBe(true);
    const done = await waitFor(b, operation, settled, 'cancelled producer');
    expect(done.terminal).toBe('cancelled');
    const out = streamOf(done, 'process-stdout');
    // The operation never claims complete output; what the stream holds is
    // exactly what it accepted, an exact prefix of the producer's bytes.
    expect(done.outputComplete).toBe(false);
    expect(out?.counters.retained).toBe(out?.counters.accepted);
    const read = await readAll(b, selectorOf(operation, out));
    expect(read.bytes.length).toBe(out?.counters.retained);
    expect(read.bytes.every((byte) => byte === 98)).toBe(true);
  }, 60_000);
});

// ---------------------------------------------------------------------------

describe('BYT-04.1 credit ownership and incarnation validation', () => {
  it('reports a full live stream identity and four distinct counter classes', async () => {
    const b = await pool.start();
    const started = await run(
      b,
      nodeSpec(
        "process.stdin.once('data',()=>{});process.stdout.write('ready');setTimeout(()=>{},60000)",
        { stdin: 'pipe', output: { capture: 'artifact' } },
      ),
    );
    const operation = started.operation.operationId;
    const { status: live, stdin } = await waitWritable(b, operation);
    const caps = await b.ok<{ hostId: string; brokerInstance: string }>(
      'io_capabilities',
    );
    for (const entry of live.streams) {
      const ref = entry.stream;
      expect(ref.owner.hostId).toBe(caps.hostId);
      expect(ref.owner.brokerInstance).toBe(caps.brokerInstance);
      expect(ref.owner.sessionId).toBe(live.owner.sessionId);
      expect(ref.owner.generation).toBe(live.owner.generation);
      expect(typeof ref.workerIncarnation).toBe('string');
      expect(ref.workerIncarnation).toBe(live.workerIncarnation);
      expect(ref.operationId).toBe(operation);
      expect(Number.isSafeInteger(ref.streamNumber)).toBe(true);
      expect(['in', 'out']).toContain(ref.direction);
      // `queued` is the per-stream charge against `bytes.queuedPerStream`, so a
      // read/data direction ('out') carries it and a write direction ('in',
      // charged against `writes.*`) omits it.
      const expectedCounters =
        ref.direction === 'out'
          ? [
              'accepted',
              'discarded',
              'peerRead',
              'queued',
              'retained',
              'written',
            ]
          : ['accepted', 'discarded', 'peerRead', 'retained', 'written'];
      expect(Object.keys(entry.counters).sort()).toEqual(
        expectedCounters.sort(),
      );
      if (ref.direction === 'in') expect(entry.counters.queued).toBeUndefined();
    }
    // The child reads one chunk and stops; the pipe fills and accepted bytes
    // run ahead of bytes the OS took, which never exceed accepted.
    const payload = Buffer.alloc(200_000, 1);
    const ack = await write(b, stdin, 'credit-1', 0, payload);
    if (!ack.ok) throw new Error(ack.error.message);
    const counters = ack.result.counters;
    expect(counters.accepted).toBe(ack.result.nextOffset);
    expect(counters.written).toBeLessThanOrEqual(counters.accepted);
    expect(counters.retained).toBeLessThanOrEqual(counters.accepted);
    expect(
      counters.peerRead === null || counters.peerRead <= counters.written,
    ).toBe(true);
    await cancel(b, operation);
    await waitFor(b, operation, settled, 'credit child cancelled');
  }, 60_000);

  it('gives a new worker incarnation to new work and never attaches an old stream to it', async () => {
    const b = await pool.start();
    const first = await run(
      b,
      nodeSpec(ECHO, { stdin: 'pipe', output: { capture: 'artifact' } }),
    );
    const firstId = first.operation.operationId;
    const { status: firstLive, stdin: oldStdin } = await waitWritable(
      b,
      firstId,
    );
    expect((await write(b, oldStdin, 'old-1', 0, Buffer.from('one'))).ok).toBe(
      true,
    );
    expect((await closeStdin(b, oldStdin, 3)).ok).toBe(true);
    await waitFor(b, firstId, finished, 'first incarnation finished');
    const second = await run(
      b,
      nodeSpec(ECHO, { stdin: 'pipe', output: { capture: 'artifact' } }),
    );
    const secondId = second.operation.operationId;
    const { status: secondLive, stdin: newStdin } = await waitWritable(
      b,
      secondId,
    );
    expect(secondLive.workerIncarnation).not.toBe(firstLive.workerIncarnation);
    // A selector carrying the old operation and stream never reaches the new
    // operation's stdin, even when the numbers coincide.
    const stale = await write(
      b,
      { ...newStdin, operation: firstId },
      'stale-1',
      3,
      Buffer.from('x'),
    );
    expect(stale.ok).toBe(false);
    const crossed = await write(
      b,
      {
        ...oldStdin,
        operation: secondId,
        streamNumber: oldStdin.streamNumber + 1_000,
      },
      'stale-2',
      0,
      Buffer.from('x'),
    );
    expect(crossed.ok).toBe(false);
    expect(
      streamOf(await status(b, secondId), 'process-stdin')?.counters.accepted,
    ).toBe(0);
    expect((await closeStdin(b, newStdin, 0)).ok).toBe(true);
    await waitFor(b, secondId, finished, 'second incarnation finished');
  }, 60_000);
});

// ---------------------------------------------------------------------------

interface Accepted {
  readonly endpoint: { readonly endpointId: string };
  readonly streamNumber: number;
  readonly readable: {
    readonly streamNumber: number;
    readonly direction: 'out';
    readonly halfClose: string;
    readonly finalOffset: number | null;
  };
  readonly writable: {
    readonly streamNumber: number;
    readonly direction: 'in';
    readonly halfClose: string;
  };
}

interface CloseReply {
  readonly closed: boolean;
  readonly closedDirections: Array<'in' | 'out'>;
}

let pipeTag = 0;

/** A retained duplex pipe connection: the broker holds the accepted side. */
async function duplexPair(b: CapBroker): Promise<{
  accepted: Accepted;
  tag: string;
}> {
  const session = await b.session();
  const tag = `byt12_${(pipeTag += 1)}`;
  const name = `byt12-${randomUUID()}`;
  const listener = await cellJson<{ listener: string }>(
    b,
    `const listener_${tag} = await nodeRepl.io.pipe.listen({
  requestId: nodeRepl.io.newRequestId(),
  endpoint: { kind: 'local', name: ${JSON.stringify(name)} },
  deadlineMs: 30000, consumerMode: 'retained',
});
nodeRepl.write('RESULT ' + JSON.stringify({ listener: listener_${tag}.listenerId }));`,
  );
  const pending = b.okRetrying<Accepted>('io_pipe_accept', {
    session,
    listener: listener.listener,
    requestId: b.requestId(),
    deadlineMs: 30_000,
    consumerMode: 'retained',
  });
  const connecting = cellJson(
    b,
    `globalThis.conn_${tag} = await nodeRepl.io.pipe.connect({
  requestId: nodeRepl.io.newRequestId(),
  endpoint: { kind: 'local', name: ${JSON.stringify(name)} },
  deadlineMs: 30000, consumerMode: 'retained',
});
nodeRepl.write('RESULT {}');`,
  );
  const [accepted] = await Promise.all([pending, connecting]);
  return { accepted, tag };
}

/** Polls the broker's readable side until `expected` bytes are retained. */
async function readEndpoint(
  b: CapBroker,
  endpointId: string,
  streamNumber: number,
  expected: number,
): Promise<Buffer> {
  const session = await b.session();
  const deadline = performance.now() + 20_000;
  let received = Buffer.alloc(0);
  while (received.length < expected && performance.now() < deadline) {
    const page = await b.ok<ReadToolResult>('io_read', {
      session,
      selector: { endpointId, streamNumber, direction: 'out' },
      cursor: received.length,
      maxBytes: 65_536,
      decoder: 'bytes',
    });
    received = Buffer.concat([received, Buffer.from(page.data, 'base64')]);
    if (page.data.length === 0) await pause(20);
  }
  return received;
}

describe('BYT-12.1 directional duplex close and reserved flags', () => {
  it('reports unsupported native half-close with no simulated shutdown and both directions unchanged', async () => {
    const b = await pool.start();
    const session = await b.session();
    const { accepted, tag } = await duplexPair(b);
    const endpointId = accepted.endpoint.endpointId;
    expect(accepted.writable.halfClose).toBe('unsupported');
    const shutdown = await b.call('io_stream_shutdown', {
      session,
      selector: {
        endpointId,
        streamNumber: accepted.writable.streamNumber,
        direction: 'in',
      },
      finalOffset: 0,
    });
    expect(shutdown.ok).toBe(false);
    if (!shutdown.ok)
      expect(shutdown.error).toMatchObject({
        code: 'CAPABILITY_UNAVAILABLE',
        capability: 'io.pipe.half-close',
      });
    // Both directions still move bytes.
    const out = await b.ok<{ acceptedBytes: number }>('io_write', {
      session,
      selector: {
        endpointId,
        streamNumber: accepted.writable.streamNumber,
        direction: 'in',
      },
      writeId: 'after-shutdown',
      offset: 0,
      data: 'pong',
      encoding: 'utf8',
    });
    expect(out.acceptedBytes).toBe(4);
    await cellJson(
      b,
      `await globalThis.conn_${tag}.writeBytes({ writeId: 'c-1', offset: 0, bytes: new TextEncoder().encode('ping') });
nodeRepl.write('RESULT {}');`,
    );
    const received = await readEndpoint(
      b,
      endpointId,
      accepted.readable.streamNumber,
      4,
    );
    expect(received.toString()).toBe('ping');
    const peer = await cellJson<{ text: string }>(
      b,
      `let text_${tag} = '';
for (let i = 0; i < 200 && text_${tag}.length < 4; i++) {
  const page = await globalThis.conn_${tag}.readRetained({ cursor: text_${tag}.length, maxBytes: 64, decoder: 'utf-8' });
  text_${tag} += page.data;
  if (page.data.length === 0) await new Promise((r) => setTimeout(r, 25));
}
nodeRepl.write('RESULT ' + JSON.stringify({ text: text_${tag} }));`,
    );
    expect(peer.text).toBe('pong');
  }, 120_000);

  it('closes one supplied direction on the connecting side and keeps the binding, then fences both when the direction is omitted', async () => {
    const b = await pool.start();
    const session = await b.session();
    const { accepted, tag } = await duplexPair(b);
    const endpointId = accepted.endpoint.endpointId;
    // The connecting side closes only its writer through the JS bridge.
    const partial = await cellJson<CloseReply>(
      b,
      `await globalThis.conn_${tag}.writeBytes({ writeId: 'c-1', offset: 0, bytes: new TextEncoder().encode('before-close') });
const partial_${tag} = await globalThis.conn_${tag}.close({ direction: 'in' });
nodeRepl.write('RESULT ' + JSON.stringify(partial_${tag}));`,
    );
    expect(partial.closedDirections).toEqual(['in']);
    const received = await readEndpoint(
      b,
      endpointId,
      accepted.readable.streamNumber,
      12,
    );
    expect(received.toString()).toBe('before-close');
    // The opposite direction keeps flowing on the same shared binding.
    const reply = await b.ok<{ acceptedBytes: number }>('io_write', {
      session,
      selector: {
        endpointId,
        streamNumber: accepted.writable.streamNumber,
        direction: 'in',
      },
      writeId: 'still-open',
      offset: 0,
      data: 'still-open',
      encoding: 'utf8',
    });
    expect(reply.acceptedBytes).toBe(10);
    const peer = await cellJson<{ text: string }>(
      b,
      `let text_${tag} = '';
for (let i = 0; i < 200 && text_${tag}.length < 10; i++) {
  const page = await globalThis.conn_${tag}.readRetained({ cursor: text_${tag}.length, maxBytes: 64, decoder: 'utf-8' });
  text_${tag} += page.data;
  if (page.data.length === 0) await new Promise((r) => setTimeout(r, 25));
}
nodeRepl.write('RESULT ' + JSON.stringify({ text: text_${tag} }));`,
    );
    expect(peer.text).toBe('still-open');
    // An omitted direction fences every open direction and releases the
    // shared binding.
    const full = await b.ok<CloseReply>('io_stream_close', {
      session,
      target: { kind: 'endpoint', endpointId },
    });
    expect(full.closed).toBe(true);
    expect([...full.closedDirections].sort()).toEqual(['in', 'out']);
    const closedWrite = await b.call('io_write', {
      session,
      selector: {
        endpointId,
        streamNumber: accepted.writable.streamNumber,
        direction: 'in',
      },
      writeId: 'after-close',
      offset: 10,
      data: 'x',
      encoding: 'utf8',
    });
    expect(closedWrite.ok).toBe(false);
  }, 120_000);

  it('closes one supplied direction of an accepted connection through io_stream_close', async () => {
    const b = await pool.start();
    const session = await b.session();
    const { accepted } = await duplexPair(b);
    const endpointId = accepted.endpoint.endpointId;
    const reply = await b.call<CloseReply>('io_stream_close', {
      session,
      target: { kind: 'endpoint', endpointId },
      direction: 'in',
    });
    try {
      expect(reply.ok).toBe(true);
      if (reply.ok) expect(reply.result.closedDirections).toEqual(['in']);
    } finally {
      await b.call('io_stream_close', {
        session,
        target: { kind: 'endpoint', endpointId },
      });
    }
  }, 120_000);

  it('leaves an owner-closed connection closed, not failed with a reset cause', async () => {
    const b = await pool.start();
    const session = await b.session();
    const { accepted } = await duplexPair(b);
    const endpointId = accepted.endpoint.endpointId;
    const full = await b.ok<CloseReply>('io_stream_close', {
      session,
      target: { kind: 'endpoint', endpointId },
    });
    expect(full.closed).toBe(true);
    let entry: { state: string; error: { code: string } | null } | null = null;
    const deadline = performance.now() + 10_000;
    while (performance.now() < deadline) {
      const listed = await b.ok<{
        endpoints: Array<{
          endpointId: string;
          state: string;
          error: { code: string } | null;
        }>;
      }>('io_list', { session });
      entry =
        listed.endpoints.find((item) => item.endpointId === endpointId) ?? null;
      if (entry === null || entry.state === 'closed') break;
      await pause(50);
    }
    // Released from the inventory, or closed with no invented error.
    if (entry !== null) {
      expect(entry.state).toBe('closed');
      expect(entry.error).toBeNull();
    }
  }, 120_000);

  it('keeps process exit distinct from output EOF and EOF the only clean completion fence', async () => {
    const b = await pool.start();
    // The fixture writes, closes its stdout handle (EOF) and stays alive.
    const started = await run(b, {
      kind: 'spawn',
      program: workerFixturePath(),
      mode: 'bytes',
      args: ['consumer-eof-idle', '1', '4096'],
      output: { capture: 'artifact' },
    });
    const operation = started.operation.operationId;
    const eof = await waitFor(
      b,
      operation,
      (value) => streamOf(value, 'process-stdout')?.finalOffset === 4_096,
      'stdout EOF while the process lives',
    );
    expect(eof.terminal).toBeNull();
    expect(eof.state).not.toBe('queued');
    // Cancelling the live process after EOF: the stream stays complete at its
    // EOF fence while the operation is cancelled, never succeeded.
    await cancel(b, operation);
    const done = await waitFor(b, operation, settled, 'idle fixture cancelled');
    expect(done.terminal).toBe('cancelled');
    expect(streamOf(done, 'process-stdout')?.finalOffset).toBe(4_096);
  }, 60_000);
});

// ---------------------------------------------------------------------------

const CEILING = '9007199254740991';
const ABOVE = '9007199254740992';

describe('BYT-11.1 exact large offset and stream-number roundtrips', () => {
  it('parses decimal-string offsets exactly at the ceiling and refuses one above it with STREAM_OFFSET_OVERFLOW', async () => {
    const b = await pool.start();
    const session = await b.session();
    const started = await run(
      b,
      nodeSpec(ECHO, { stdin: 'pipe', output: { capture: 'artifact' } }),
    );
    const operation = started.operation.operationId;
    const { stdin } = await waitWritable(b, operation);
    // The ceiling parses exactly: it is a valid offset that simply does not
    // continue the accepted prefix, never a rounded neighbour.
    const atCeiling = await write(b, stdin, 'c-1', CEILING, Buffer.from('x'));
    expect(atCeiling.ok).toBe(false);
    if (!atCeiling.ok)
      expect(atCeiling.error.code).toBe('STREAM_OFFSET_MISMATCH');
    for (const above of [
      ABOVE,
      '18446744073709551616',
      9_007_199_254_740_992,
    ]) {
      const refused = await write(b, stdin, 'c-2', above, Buffer.from('x'));
      expect(refused.ok).toBe(false);
      if (!refused.ok)
        expect(refused.error).toMatchObject({
          code: 'STREAM_OFFSET_OVERFLOW',
          dimension: 'offset',
        });
    }
    const fenceAbove = await closeStdin(b, stdin, ABOVE);
    expect(fenceAbove.ok).toBe(false);
    if (!fenceAbove.ok)
      expect(fenceAbove.error.code).toBe('STREAM_OFFSET_OVERFLOW');
    const fenceCeiling = await closeStdin(b, stdin, CEILING);
    expect(fenceCeiling.ok).toBe(false);
    if (!fenceCeiling.ok)
      expect(fenceCeiling.error.code).toBe('STREAM_OFFSET_MISMATCH');
    // Nothing wrapped into an accepted byte; a decimal-string offset at the
    // real frontier is accepted and compares exactly with the numeric form.
    expect(
      streamOf(await status(b, operation), 'process-stdin')?.counters.accepted,
    ).toBe(0);
    const ok = await write(b, stdin, 'c-3', '0', Buffer.from('exact'));
    expect(ok.ok && ok.result.nextOffset).toBe(5);
    expect((await closeStdin(b, stdin, '5')).ok).toBe(true);
    const done = await waitFor(b, operation, finished, 'exact echo');
    const selector = selectorOf(operation, streamOf(done, 'process-stdout'));
    expect(Number.isSafeInteger(selector.streamNumber)).toBe(true);
    const byString = await b.ok<ReadToolResult>('io_read', {
      session,
      selector,
      cursor: '2',
      maxBytes: 16,
      decoder: 'utf-8',
    });
    const byNumber = await b.ok<ReadToolResult>('io_read', {
      session,
      selector,
      cursor: 2,
      maxBytes: 16,
      decoder: 'utf-8',
    });
    expect(byString).toMatchObject({ data: 'act', cursor: 5 });
    expect(byNumber.data).toBe(byString.data);
    const cursorAbove = await b.call<ReadToolResult>('io_read', {
      session,
      selector,
      cursor: ABOVE,
      maxBytes: 16,
      decoder: 'bytes',
    });
    expect(cursorAbove.ok).toBe(false);
    if (!cursorAbove.ok)
      expect(cursorAbove.error.code).toBe('STREAM_OFFSET_OVERFLOW');
  }, 60_000);

  it('keeps the JavaScript StreamRef a separate opaque type with exact numeric offsets', async () => {
    const b = await pool.start();
    const result = await cellJson<{
      streamKeys: string[];
      ack: { nextOffset: number };
      fence: { fence: string };
    }>(
      b,
      `const h_b11 = await nodeRepl.io.spawn({
  requestId: nodeRepl.io.newRequestId(), mode: 'bytes',
  program: ${JSON.stringify(process.execPath)},
  args: ['-e', ${JSON.stringify(ECHO)}], stdin: 'pipe', output: { capture: 'artifact' },
});
for (;;) { const r = await h_b11.ready(); if (r.launched) break; if (r.status.terminal !== null) throw new Error('ended'); }
const ack_b11 = await h_b11.write({ stream: h_b11.streams.stdin, writeId: 'b11-1', offset: 0, bytes: new Uint8Array([1, 2, 3]) });
const fence_b11 = await h_b11.closeStdin({ stream: h_b11.streams.stdin, finalOffset: 3 });
nodeRepl.write('RESULT ' + JSON.stringify({ streamKeys: Object.keys(h_b11.streams.stdin).sort(), ack: ack_b11, fence: fence_b11 }));`,
    );
    expect(result.ack.nextOffset).toBe(3);
    expect(['queued', 'applied']).toContain(result.fence.fence);
    // The JavaScript stream argument is the full StreamRef, not an MCP selector.
    expect(result.streamKeys).toEqual(
      expect.arrayContaining([
        'direction',
        'owner',
        'streamNumber',
        'workerIncarnation',
      ]),
    );
  }, 60_000);

  it('accepts decimal-string input offsets from JavaScript and refuses one above the ceiling with STREAM_OFFSET_OVERFLOW', async () => {
    const b = await pool.start();
    const result = await cellJson<{
      ack: { nextOffset: number } | string;
      overflow: string | null;
      fence: { fence: string } | string;
    }>(
      b,
      `const h_d23 = await nodeRepl.io.spawn({
  requestId: nodeRepl.io.newRequestId(), mode: 'bytes',
  program: ${JSON.stringify(process.execPath)},
  args: ['-e', ${JSON.stringify(ECHO)}], stdin: 'pipe', output: { capture: 'artifact' },
});
for (;;) { const r = await h_d23.ready(); if (r.launched) break; if (r.status.terminal !== null) throw new Error('ended'); }
let ack_d23, fence_d23, overflow_d23 = null;
try { ack_d23 = await h_d23.write({ stream: h_d23.streams.stdin, writeId: 'd23-1', offset: '0', bytes: new Uint8Array([1, 2, 3]) }); }
catch (error) { ack_d23 = String(error && error.code); }
try { await h_d23.write({ stream: h_d23.streams.stdin, writeId: 'd23-2', offset: ${JSON.stringify(ABOVE)}, bytes: new Uint8Array([4]) }); }
catch (error) { overflow_d23 = String(error && error.code); }
try { fence_d23 = await h_d23.closeStdin({ stream: h_d23.streams.stdin, finalOffset: '3' }); }
catch (error) { fence_d23 = String(error && error.code); }
await h_d23.cancel();
nodeRepl.write('RESULT ' + JSON.stringify({ ack: ack_d23, overflow: overflow_d23, fence: fence_d23 }));`,
    );
    expect(result.ack).toMatchObject({ nextOffset: 3 });
    expect(result.overflow).toBe('STREAM_OFFSET_OVERFLOW');
    expect(result.fence).toMatchObject({ fence: expect.any(String) });
  }, 60_000);
});

describe('CL-TS managed wait and run regressions', () => {
  it('previews io_wait output from the caller cursor instead of byte zero', async () => {
    const b = await pool.start();
    const session = await b.session();
    const started = await run(
      b,
      nodeSpec(
        "process.stdout.write('A'.repeat(9000));process.stdin.once('data',()=>{process.stdout.write('TAIL');process.exit(0)});process.stdin.resume()",
        { stdin: 'pipe' },
      ),
    );
    const operation = started.operation.operationId;
    const first = await b.ok<WaitResult>('io_wait', {
      session,
      operation,
      cursor: { stdout: 0 },
      maxWaitMs: 1_000,
    });
    expect(first.cursor.stdout).toBe(9_000);
    const { stdin } = await waitWritable(b, operation);
    await writeAll(b, stdin, Buffer.from('x'), 'trigger-tail');
    const done = await waitFor(b, operation, finished, 'cursor preview child');
    expect(done.terminal).toBe('succeeded');
    const second = await b.ok<WaitResult>('io_wait', {
      session,
      operation,
      cursor: { stdout: first.cursor.stdout },
      maxWaitMs: 1_000,
    });
    expect(second.changed).toBe(true);
    const stdout = second.output?.streams.find(
      (entry) => entry.name === 'stdout',
    );
    expect(stdout?.text).toBe('TAIL');
    expect(stdout?.cursor).toBe(9_004);
  }, 60_000);

  it('previews pipeline output from the numeric caller cursor with a bounded page', async () => {
    const b = await pool.start();
    const session = await b.session();
    const spec = {
      kind: 'pipeline',
      stdin: 'pipe',
      completion: 'strict',
      stages: [
        {
          program: process.execPath,
          mode: 'bytes',
          args: [
            '-e',
            "process.stdout.write('PREFIX');process.stdin.pipe(process.stdout)",
          ],
        },
      ],
      output: { capture: 'artifact' },
    } as IoSpec;
    const started = await run(b, spec, { waitMs: 1 });
    const operation = started.operation.operationId;
    await waitFor(
      b,
      operation,
      (value) =>
        (streamOf(value, 'process-stdout')?.counters.accepted ?? 0) >= 6,
      'pipeline prefix retained',
    );
    const first = await b.ok<WaitResult>('io_wait', {
      session,
      operation,
      afterVersion: started.status.version,
      maxWaitMs: 1_000,
    });
    const firstOut = first.output?.streams.find(
      (entry) => entry.name === 'stdout',
    );
    expect(firstOut?.text).toBe('PREFIX');
    expect(firstOut?.streamNumber).toEqual(expect.any(Number));
    const streamNumber = firstOut?.streamNumber;
    if (streamNumber === undefined) throw new Error('pipeline stream missing');
    const key = String(streamNumber);
    const prefixEnd = first.cursor.streams?.[key];
    expect(prefixEnd).toBe(6);

    const { stdin } = await waitWritable(b, operation);
    const tail = Buffer.concat([Buffer.from('TAIL'), Buffer.alloc(9_000, 'x')]);
    await writeAll(b, stdin, tail, 'pipeline-tail');
    await waitFor(
      b,
      operation,
      (value) =>
        (streamOf(value, 'process-stdout')?.counters.accepted ?? 0) >=
        6 + tail.length,
      'pipeline tail retained',
    );
    const second = await b.ok<WaitResult>('io_wait', {
      session,
      operation,
      afterVersion: first.status.version,
      cursor: { streams: { [key]: prefixEnd } },
      maxWaitMs: 1_000,
    });
    const secondOut = second.output?.streams.find(
      (entry) => entry.streamNumber === streamNumber,
    );
    expect(secondOut?.text.startsWith('TAIL')).toBe(true);
    expect(secondOut?.text.includes('PREFIX')).toBe(false);
    expect(secondOut?.truncated).toBe(true);
    expect(secondOut?.cursor).toBeGreaterThan(prefixEnd ?? 0);

    await closeStdin(b, stdin, tail.length);
    const done = await waitFor(b, operation, finished, 'pipeline finished');
    expect(done.terminal).toBe('succeeded');
    const unchanged = await b.ok<WaitResult>('io_wait', {
      session,
      operation,
      cursor: { streams: { [key]: second.cursor.streams?.[key] ?? 0 } },
      maxWaitMs: 20,
    });
    expect(unchanged.changed).toBe(false);
    expect(unchanged.output).toBeUndefined();
  }, 60_000);

  it('io_run waits up to waitMs for a finished short job', async () => {
    const b = await pool.start();
    const started = await run(b, nodeSpec("process.stdout.write('hi')"), {
      waitMs: 1_000,
    });
    expect(started.status.terminal).toBe('succeeded');
    expect(started.status.outputComplete).toBe(true);
    const stdout = started.output?.streams.find(
      (entry) => entry.name === 'stdout',
    );
    expect(stdout?.text).toBe('hi');
  }, 60_000);

  it('io_run returns a controlled long child nonterminal by the wait deadline', async () => {
    const b = await pool.start();
    const began = performance.now();
    const started = await run(b, nodeSpec('setTimeout(()=>{}, 5000)'), {
      waitMs: 100,
    });
    expect(performance.now() - began).toBeLessThan(2_000);
    expect(started.status.terminal).toBeNull();
    const operation = started.operation.operationId;
    await cancel(b, operation);
    const done = await waitFor(b, operation, settled, 'long child cancelled');
    expect(done.terminal).toBe('cancelled');
  }, 60_000);
});
