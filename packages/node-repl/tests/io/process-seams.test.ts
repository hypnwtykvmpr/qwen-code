/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Test-only process seams (BYT-10.1, BYT-11.1, PRC-07.1).
 *
 * Every case runs the staged `test-seams` worker and addon, built by
 * `provision-test-seams-worker.mjs` from the same sources as the product
 * artifacts. The product build passes no feature, so none of these switches
 * exists there, and no MCP tool or production configuration can reach them.
 *
 * BYT-10.1 pins the stream allocator's starting value: the clause requires
 * monotonic, never-reused numbers from 1 and `STREAM_NUMBER_EXHAUSTED` at the
 * exact ceiling, which no ordinary run can reach in reasonable time.
 *
 * PRC-07.1 pins that the worker clock and the backend `clock()` are one clock:
 * with a staged offset of ten minutes, a declared 1.2 s deadline must still
 * fire after 1.2 s of real time. A worker-only offset would fire at once, and
 * no offset at all would prove nothing about the shared frame.
 *
 * BYT-11.1's native half seeds the accepted stdin prefix; its host half is the
 * seeded `WriteLedger`. The end-to-end write path additionally needs the
 * capturing broker to pass the seed into the ledger it builds, which is a
 * one-line change in `operations.ts` owned by another agent (see the receipt).
 */

import { execFileSync } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { afterAll, beforeAll, expect, it } from 'vitest';
import { createExperimentalNodeReplMcpServer } from '../../src/experimental-server.js';
import { sessionHandle } from '../../src/sessions/registry.js';
import { WriteLedger } from '../../src/io/writes.js';
import { createDefaultLimits } from '../../src/io/limits.js';
import { EXACT_U64_MAX } from '../../src/io/validation.js';
import type { OperationStatus, SessionDescriptor } from '../../src/io/types.js';
import type { RunResult } from '../../src/io/operations.js';

const STREAM_ALLOCATOR_START = 'NODE_REPL_TEST_STREAM_ALLOCATOR_START';
const MONOTONIC_OFFSET = 'NODE_REPL_TEST_MONOTONIC_OFFSET_MS';

/** Ten minutes: far longer than any case waits, so a split clock stands out. */
const MONOTONIC_OFFSET_MS = 600_000;
// Read once, when the staged addon first samples the clock, so it must be set
// before any runtime in this file exists.
process.env[MONOTONIC_OFFSET] = String(MONOTONIC_OFFSET_MS);

const packageRoot = path.resolve(
  path.dirname(fileURLToPath(import.meta.url)),
  '..',
  '..',
);
const productRoot = process.env['NATIVE_IO_DEVELOPMENT_ROOT'];
if (productRoot === undefined) {
  throw new Error(
    'NATIVE_IO_DEVELOPMENT_ROOT is required; the io vitest globalSetup must provision it.',
  );
}

let seamsParent: string;
let seamsNative: string;
const roots: string[] = [];

beforeAll(async () => {
  seamsParent = await mkdtemp(path.join(os.tmpdir(), 'process-seams-'));
  seamsNative = path.join(seamsParent, 'native');
  execFileSync(
    process.execPath,
    [
      path.join(packageRoot, 'scripts', 'provision-test-seams-worker.mjs'),
      '--parent',
      seamsNative,
    ],
    { cwd: packageRoot, stdio: 'inherit' },
  );
}, 900_000);

afterAll(async () => {
  await rm(seamsParent, { recursive: true, force: true }).catch(
    () => undefined,
  );
  for (const root of roots.splice(0))
    await rm(root, { recursive: true, force: true }).catch(() => undefined);
});

interface Envelope<T> {
  readonly ok: boolean;
  readonly result?: T;
  readonly error?: { code?: string; message?: string };
}

interface SeamBroker {
  readonly call: <T>(
    name: string,
    args?: Record<string, unknown>,
  ) => Promise<T>;
  readonly raw: <T>(
    name: string,
    args?: Record<string, unknown>,
  ) => Promise<Envelope<T>>;
  readonly session: string;
  readonly close: () => Promise<void>;
}

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/**
 * Starts one broker on the staged bundle with exactly the requested switches.
 * The worker is a fresh process per broker, so each case owns its own values.
 */
async function startSeams(
  switches: Readonly<Record<string, string>>,
): Promise<SeamBroker> {
  const root = await mkdtemp(path.join(os.tmpdir(), 'process-seams-run-'));
  roots.push(root);
  // The staged bundle is this broker's development root: the Unix loader admits
  // an unqualified target only when the explicit root names it.
  const previousDevelopmentRoot = process.env['NATIVE_IO_DEVELOPMENT_ROOT'];
  process.env['NATIVE_IO_DEVELOPMENT_ROOT'] = seamsNative;
  for (const [key, value] of Object.entries(switches)) process.env[key] = value;
  const runtime = await createExperimentalNodeReplMcpServer(
    {
      cwd: root,
      homeDir: root,
      tmpRootDir: path.join(root, 'kernels'),
      readableRoots: [root],
    },
    {
      stateDirectory: path.join(root, 'state'),
      nativeRoot: seamsNative,
      preloadCua: false,
    },
  );
  const client = new Client({ name: 'process-seams', version: '1' });
  const [a, b] = InMemoryTransport.createLinkedPair();
  const raw = async <T>(
    name: string,
    args: Record<string, unknown> = {},
  ): Promise<Envelope<T>> => {
    const reply = await client.callTool({ name, arguments: args });
    return reply.structuredContent as unknown as Envelope<T>;
  };
  const call = async <T>(
    name: string,
    args: Record<string, unknown> = {},
  ): Promise<T> => {
    const envelope = await raw<T>(name, args);
    if (!envelope.ok) throw new Error(`${name}: ${JSON.stringify(envelope)}`);
    return envelope.result as T;
  };
  await runtime.server.connect(b);
  await client.connect(a);
  const descriptor = await call<SessionDescriptor>('session_open', {
    requestId: `r1.${runtime.admission.retryTimestamp()}.${randomBytes(16).toString('hex')}`,
    cwd: root,
  });
  const session = sessionHandle(
    descriptor.sessionId,
    descriptor.generation,
    descriptor,
  );
  return {
    call,
    raw,
    session,
    close: async () => {
      await client.close().catch(() => undefined);
      await runtime.dispose().catch(() => undefined);
      await runtime.server.close().catch(() => undefined);
      for (const key of Object.keys(switches)) delete process.env[key];
      if (previousDevelopmentRoot === undefined)
        delete process.env['NATIVE_IO_DEVELOPMENT_ROOT'];
      else process.env['NATIVE_IO_DEVELOPMENT_ROOT'] = previousDevelopmentRoot;
    },
  };
}

async function waitTerminal(
  broker: SeamBroker,
  operation: string,
  timeoutMs = 60_000,
): Promise<OperationStatus> {
  const deadline = performance.now() + timeoutMs;
  for (;;) {
    const status = await broker.call<OperationStatus>('io_status', {
      session: broker.session,
      operation,
    });
    if (status.terminal !== null) return status;
    if (performance.now() > deadline)
      throw new Error(`no terminal: ${JSON.stringify(status)}`);
    await sleep(20);
  }
}

/**
 * A stream number is published once its allocation is prepared, which the
 * io_run reply only bounds by waitMs. The clause is about the numbers, so wait
 * for the allocation to be listed rather than sampling a reply that may still
 * predate it.
 */
async function waitStreams(
  broker: SeamBroker,
  operation: string,
  count: number,
  timeoutMs = 60_000,
): Promise<OperationStatus> {
  const deadline = performance.now() + timeoutMs;
  let last: OperationStatus | null = null;
  for (;;) {
    last = await broker.call<OperationStatus>('io_status', {
      session: broker.session,
      operation,
    });
    if (last.streams.length >= count) return last;
    if (performance.now() > deadline)
      throw new Error(`streams were never listed: ${JSON.stringify(last)}`);
    await sleep(20);
  }
}

// ---------------------------------------------------------------------------

it('BYT-10.1 allocates from the staged start instead of one', async () => {
  const start = 65_535;
  const broker = await startSeams({ [STREAM_ALLOCATOR_START]: String(start) });
  try {
    const reply = await broker.call<RunResult>('io_run', {
      session: broker.session,
      requestId: `r1.${Date.now()}.${randomBytes(16).toString('hex')}`,
      spec: {
        kind: 'spawn',
        mode: 'bytes',
        program: process.execPath,
        args: ['-e', 'setInterval(() => {}, 1000)'],
        stdin: 'closed',
        output: { capture: 'artifact' },
      },
      waitMs: 200,
    });
    expect(reply.status.terminal).toBeNull();
    // A closed stdin opens no stream, so stdout then stderr take the two
    // consecutive numbers from where the seam starts rather than from one.
    const listed = await waitStreams(broker, reply.operation.operationId, 2);
    const numbers = listed.streams.map((entry) => entry.stream.streamNumber);
    expect(numbers).toEqual([start, start + 1]);
    expect(numbers.every((number) => number >= start)).toBe(true);
    expect(new Set(numbers).size).toBe(numbers.length);
  } finally {
    await broker.close();
  }
}, 120_000);

it('BYT-10.1 crosses the 65,535 boundary without reuse or wrap (calibration start)', async () => {
  // The clause's headline opens more than 65,535 sequential streams, which is a
  // qualification size. The seam stages the allocator at the boundary and this
  // case allocates across it inside one worker incarnation.
  const start = 65_535;
  const broker = await startSeams({ [STREAM_ALLOCATOR_START]: String(start) });
  try {
    const reply = await broker.call<RunResult>('io_run', {
      session: broker.session,
      requestId: `r1.${Date.now()}.${randomBytes(16).toString('hex')}`,
      spec: {
        kind: 'spawn',
        mode: 'bytes',
        program: process.execPath,
        args: ['-e', 'setInterval(() => {}, 1000)'],
        stdin: 'pipe',
        output: { capture: 'artifact' },
      },
      waitMs: 200,
    });
    const listed = await waitStreams(broker, reply.operation.operationId, 3);
    const numbers = listed.streams.map((entry) => entry.stream.streamNumber);
    // stdin, stdout and stderr are allocated in that order even though the
    // status lists the stdout pair first, so the allocation is proved consecutive
    // across the boundary rather than in listing order.
    expect([...numbers].sort((left, right) => left - right)).toEqual([
      start,
      start + 1,
      start + 2,
    ]);
    expect(Math.max(...numbers)).toBeGreaterThanOrEqual(65_536);
    expect(new Set(numbers).size).toBe(numbers.length);
  } finally {
    await broker.close();
  }
}, 120_000);

it('BYT-10.1 refuses at the exact stream-number ceiling without wrapping', async () => {
  const broker = await startSeams({
    [STREAM_ALLOCATOR_START]: String(EXACT_U64_MAX),
  });
  try {
    // stdout takes the last number; stderr has none left.
    const envelope = await broker.raw<RunResult>('io_run', {
      session: broker.session,
      requestId: `r1.${Date.now()}.${randomBytes(16).toString('hex')}`,
      spec: {
        kind: 'spawn',
        mode: 'bytes',
        program: process.execPath,
        args: ['-e', 'process.exit(0)'],
        stdin: 'closed',
        output: { capture: 'artifact' },
      },
      waitMs: 200,
    });
    // The refusal may land in the reply or after it: with only the last number
    // left, stdout takes it and stderr has none, so the run can never succeed.
    const ended =
      envelope.ok && envelope.result !== undefined
        ? await waitTerminal(broker, envelope.result.operation.operationId)
        : null;
    if (ended !== null) expect(ended.terminal).toBe('failed');
    const message = JSON.stringify([envelope, ended]);
    expect(message).toContain('STREAM_NUMBER_EXHAUSTED');
    expect(message).not.toContain('"streamNumber":1');
  } finally {
    await broker.close();
  }
}, 120_000);

it('BYT-11.1 fences a seeded accepted prefix at the exact ceiling', () => {
  const limits = createDefaultLimits();
  const seed = EXACT_U64_MAX - 1;
  const ledger = new WriteLedger(limits, null, seed);
  // Only the seeded offset continues the accepted prefix.
  expect(
    ledger.begin({ writeId: 'w0', offset: 0, bytes: Buffer.from('a') }),
  ).toMatchObject({
    kind: 'rejected',
    error: { code: 'STREAM_OFFSET_MISMATCH' },
  });
  expect(
    ledger.begin({ writeId: 'w1', offset: seed, bytes: Buffer.from('a') }),
  ).toEqual({ kind: 'fresh', writeId: 'w1' });
  ledger.settle('w1', {
    acceptedBytes: 1,
    nextOffset: EXACT_U64_MAX,
    writtenBytes: 1,
    peerRead: null,
  });
  // The fence applies at the exact ceiling, and a different offset is refused.
  expect(ledger.requestFence(EXACT_U64_MAX)).toEqual({
    kind: 'queued',
    finalOffset: EXACT_U64_MAX,
  });
  expect(ledger.requestFence(seed)).toMatchObject({
    kind: 'rejected',
    error: { code: 'REQUEST_CONFLICT' },
  });
});

it('BYT-11.1 starts a pipe stdin when the staged worker reports no seed', async () => {
  // A seam-enabled worker answers every pipe reserve with its seed. With no
  // switch set that seed is zero, which is the ordinary prefix and must not be
  // refused as an invalid acknowledgement.
  const broker = await startSeams({});
  try {
    const reply = await broker.call<RunResult>('io_run', {
      session: broker.session,
      requestId: `r1.${Date.now()}.${randomBytes(16).toString('hex')}`,
      spec: {
        kind: 'spawn',
        mode: 'bytes',
        program: process.execPath,
        args: ['-e', 'setInterval(() => {}, 1000)'],
        stdin: 'pipe',
        output: { capture: 'artifact' },
      },
      waitMs: 200,
    });
    const operation = reply.operation.operationId;
    const running = await broker.call<OperationStatus>('io_status', {
      session: broker.session,
      operation,
    });
    expect(running.terminal).toBeNull();
    expect(running.nativeError).toBeNull();
    expect(
      running.streams.some((entry) => entry.stream.kind === 'process-stdin'),
    ).toBe(true);
    await broker.call('io_cancel', { session: broker.session, operation });
    await waitTerminal(broker, operation);
  } finally {
    await broker.close();
  }
}, 120_000);

it('PRC-07.1 keeps one shared monotonic frame, so a declared deadline still elapses once', async () => {
  const broker = await startSeams({});
  try {
    const began = performance.now();
    const reply = await broker.call<RunResult>('io_run', {
      session: broker.session,
      requestId: `r1.${Date.now()}.${randomBytes(16).toString('hex')}`,
      spec: {
        kind: 'spawn',
        mode: 'bytes',
        program: process.execPath,
        args: ['-e', 'setInterval(() => {}, 1000)'],
        deadlineMs: 1_200,
        output: { capture: 'artifact' },
      },
      waitMs: 1,
    });
    const operation = reply.operation.operationId;
    const done = await waitTerminal(broker, operation);
    const elapsed = performance.now() - began;
    expect(done.terminal).toBe('timed_out');
    // A worker-only ten-minute offset would fire the deadline at once.
    expect(elapsed).toBeGreaterThanOrEqual(1_200);
    expect(elapsed).toBeLessThan(30_000);
    // The host deadline stays a wall-clock projection; the offset is the native
    // frame both ends share, not a wall-clock rewrite.
    expect(Date.parse(done.deadlineAt) - Date.now()).toBeLessThan(
      MONOTONIC_OFFSET_MS,
    );
  } finally {
    await broker.close();
  }
}, 120_000);
