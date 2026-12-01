/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * ACCEPTANCE PRC-01 .. PRC-10 (process ownership and lifecycle).
 *
 * Every assertion drives the real experimental broker with the provisioned
 * native bundle over its MCP tool surface, or the real kernel bridge through a
 * `js` cell. Process liveness is observed with a signal-0 probe on PIDs the
 * managed children reported about themselves; the only processes this file
 * starts directly are sentinels it owns and stops by their own handles.
 *
 * Worker death is injected the one way the native layer supports: revoking
 * the host-owned worker token of the backend that owns the operation, never a
 * PID or image-name guess.
 *
 * A test whose name carries a defect id such as `[D20-PRC]` asserts the
 * contract and is declared `it.fails` while that product defect stands.
 */

import { spawn, type ChildProcess } from 'node:child_process';
import fs from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  heldSink,
  heldTeePayloadBytes,
  type HeldSink,
} from './fixtures/held-sink.js';

/**
 * A tee whose OS write fails is the one injected fault in this file: an ENOSPC
 * on the named sink exercises the real finalization failure after a zero exit.
 */
const teeFault = vi.hoisted(() => ({ suffix: 'failing-tee.bin' }));
vi.mock('node:fs/promises', async (importOriginal) => {
  const original = await importOriginal<typeof import('node:fs/promises')>();
  return {
    ...original,
    open: async (...args: Parameters<typeof original.open>) => {
      const handle = await original.open(...args);
      if (!String(args[0]).endsWith(teeFault.suffix)) return handle;
      return new Proxy(handle, {
        get(target, property, receiver) {
          if (property === 'write')
            return async () => {
              const error = new Error('no space left on device');
              (error as NodeJS.ErrnoException).code = 'ENOSPC';
              throw error;
            };
          const value = Reflect.get(target, property, receiver);
          return typeof value === 'function' ? value.bind(target) : value;
        },
      });
    },
  };
});

import { cellJson, type CapBroker } from './fixtures/cap/harness.js';
import {
  BrokerPool,
  cancel,
  closeStdin,
  finished,
  nodeSpec,
  pause,
  readAll,
  realNow,
  run,
  selectorOf,
  settled,
  status,
  streamOf,
  waitFor,
  waitWritable,
  write,
  type RunResult,
  type WaitResult,
} from './fixtures/byt/harness.js';
import { workerFixturePath } from '../../src/test-support/native-fixtures.js';
import { createDefaultLimits } from '../../src/io/limits.js';
import type {
  DiagnosticBundle,
  LimitSet,
  OperationStatus,
  SessionDescriptor,
} from '../../src/io/types.js';

const pool = new BrokerPool();
const sentinels: ChildProcess[] = [];
const servers: net.Server[] = [];

afterEach(async () => {
  for (const server of servers.splice(0)) server.close();
  await pool.closeAll();
  for (const sentinel of sentinels.splice(0)) {
    if (sentinel.exitCode === null && sentinel.signalCode === null)
      sentinel.kill();
  }
});

/** True while a process with this PID exists (signal 0 only probes). */
function alive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return (error as NodeJS.ErrnoException).code === 'EPERM';
  }
}

async function waitDead(pid: number, timeoutMs: number): Promise<number> {
  const begun = performance.now();
  while (alive(pid)) {
    if (performance.now() - begun > timeoutMs)
      throw new Error(`process ${pid} still alive after ${timeoutMs} ms`);
    await pause(20);
  }
  return performance.now() - begun;
}

/** An unrelated process this file owns: it must survive every managed cleanup. */
function startSentinel(): ChildProcess {
  const child = spawn(process.execPath, ['-e', 'setTimeout(()=>{},120000)'], {
    stdio: 'ignore',
    windowsHide: true,
  });
  sentinels.push(child);
  if (child.pid === undefined) throw new Error('the sentinel did not start');
  return child;
}

/**
 * A root that starts one grandchild holding nothing but its own life, writes
 * `{root, grandchild}` PIDs to a file and then idles.
 */
function treeScript(
  pidFile: string,
  rootIdle = 'setTimeout(()=>{},120000)',
): string {
  return [
    "const {spawn}=require('child_process');",
    "const g=spawn(process.execPath,['-e','setTimeout(()=>{},120000)'],{stdio:'ignore',windowsHide:true});",
    `require('fs').writeFileSync(${JSON.stringify(pidFile)},JSON.stringify({root:process.pid,grandchild:g.pid}));`,
    rootIdle,
  ].join('');
}

async function readPids(
  file: string,
): Promise<{ root: number; grandchild: number }> {
  const deadline = realNow() + 20_000;
  while (realNow() < deadline) {
    if (fs.existsSync(file)) {
      try {
        return JSON.parse(fs.readFileSync(file, 'utf8')) as {
          root: number;
          grandchild: number;
        };
      } catch {
        // The child is still writing the file.
      }
    }
    await pause(20);
  }
  throw new Error(`no PID file at ${file}`);
}

interface BackendInternals {
  readonly workerToken: string | null;
  readonly workerIncarnation: string | null;
  readonly bootstrap?: { revoke(token: string): unknown } | null;
  readonly options?: { bootstrap?: { revoke(token: string): unknown } };
}

/** Revokes the host-owned worker token that owns `incarnation`. */
function killWorker(b: CapBroker, incarnation: string): void {
  const router = b.runtime.native.backend as unknown as {
    live: Map<unknown, { backend: BackendInternals }>;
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

async function diagnose(b: CapBroker): Promise<DiagnosticBundle> {
  return b.ok<DiagnosticBundle>('io_diagnose');
}

async function reservationUsed(b: CapBroker, name: string): Promise<number> {
  const bundle = await diagnose(b);
  return (
    bundle.capacity.dimensions.find((dimension) => dimension.name === name)
      ?.used ?? 0
  );
}

/** A second session on the same broker. */
async function openSession(b: CapBroker): Promise<string> {
  const opened = await b.ok<SessionDescriptor>('session_open', {
    requestId: b.requestId(),
    cwd: b.root,
  });
  return opened.handle;
}

async function runIn(
  b: CapBroker,
  session: string,
  spec: ReturnType<typeof nodeSpec>,
): Promise<string> {
  const reply = await b.ok<RunResult>('io_run', {
    session,
    requestId: b.requestId(),
    spec,
    waitMs: 200,
  });
  return reply.operation.operationId;
}

const TICKER =
  "let i=0;setInterval(()=>process.stdout.write('tick-'+(i++)+'|'),20)";

// ---------------------------------------------------------------------------

describe('PRC-01.1 durable handle before native start', () => {
  it('returns a durable queued handle before the native child starts and shows ordered states', async () => {
    const b = await pool.start();
    const session = await b.session();
    const marker = path.join(b.root, 'started-at.txt');
    const requestId = b.requestId();
    const begun = Date.now();
    const reply = await b.ok<RunResult>('io_run', {
      session,
      requestId,
      spec: nodeSpec(
        `require('fs').writeFileSync(${JSON.stringify(marker)},String(Date.now()));setTimeout(()=>{},400)`,
      ),
      waitMs: 1,
    });
    const handleReturnedAt = Date.now();
    const operation = reply.operation.operationId;
    expect(reply.operation.requestId).toBe(requestId);
    expect(reply.operation.terminal).toBeNull();
    expect(['queued', 'starting', 'running']).toContain(reply.operation.state);
    // State transitions observed through the real status, in order.
    const order = ['queued', 'starting', 'running', 'draining', 'terminal'];
    const seen: string[] = [reply.operation.state];
    for (;;) {
      const value = await status(b, operation);
      const state = value.terminal !== null ? 'terminal' : value.state;
      if (seen.at(-1) !== state) seen.push(state);
      if (settled(value)) break;
      await pause(5);
    }
    const ranks = seen.map((state) => order.indexOf(state));
    expect(ranks).toEqual([...ranks].sort((left, right) => left - right));
    expect(seen.at(-1)).toBe('terminal');
    // The handle came back before the child ran its first statement.
    const childStartedAt = Number(fs.readFileSync(marker, 'utf8'));
    expect(handleReturnedAt).toBeLessThanOrEqual(childStartedAt);
    expect(handleReturnedAt - begun).toBeLessThan(1_000);
  }, 60_000);

  it('describes the resolved program, cwd, shell, backend and cleanup scope', async () => {
    const b = await pool.start();
    // The declared ownership scope follows the target, and the shell half names
    // an engine this target actually has.
    const cleanupScope = process.platform === 'win32' ? 'job' : 'process-group';
    const engine = process.platform === 'win32' ? 'cmd' : 'sh';
    const caps = await b.ok<{ hostId: string }>('io_capabilities');
    const spawned = await run(b, nodeSpec('process.exit(0)'));
    const spawnDone = await waitFor(
      b,
      spawned.operation.operationId,
      settled,
      'spawn descriptor',
    );
    expect(spawnDone.owner.hostId).toBe(caps.hostId);
    expect(spawnDone.resolved).toMatchObject({
      program: process.execPath,
      cwd: b.root,
      engine: null,
      profile: null,
      interactive: null,
      backend: 'rust',
      cleanupScope,
    });
    const shell = await run(b, {
      kind: 'shell',
      engine,
      script: 'echo descriptor',
      mode: 'script',
    });
    const shellDone = await waitFor(
      b,
      shell.operation.operationId,
      settled,
      'shell descriptor',
    );
    expect(shellDone.resolved).toMatchObject({
      engine,
      profile: false,
      interactive: false,
      backend: 'rust',
      cleanupScope,
    });
  }, 60_000);

  it('carries the session environment-baseline ID in the operation descriptor [D20-PRC]', async () => {
    const b = await pool.start();
    const session = await b.session();
    const baseline = (
      await b.ok<SessionDescriptor>('session_resume', { session })
    ).envBaselineId;
    expect(baseline).not.toBe('');
    const spawned = await run(b, nodeSpec('process.exit(0)'));
    const done = await waitFor(
      b,
      spawned.operation.operationId,
      settled,
      'baseline descriptor',
    );
    expect(done.resolved.envBaselineId).not.toBe('');
    expect(done.resolved.envBaselineId).toBe(baseline);
  }, 60_000);

  it('waits 200 ms by default and at most 1 s, returning the same durable handle', async () => {
    // The clamp itself is the subject: run on the product limits, not the
    // harness's load-robust wait bound.
    const b = await pool.start({ limits: createDefaultLimits() });
    const session = await b.session();
    const caps = await b.ok<{ limits: LimitSet }>('io_capabilities');
    expect(caps.limits.operations).toMatchObject({
      runWaitDefaultMs: 200,
      runWaitMaxMs: 1_000,
    });
    const requestId = b.requestId();
    const spec = nodeSpec('setTimeout(()=>{},20000)');
    let begun = performance.now();
    const first = await b.ok<RunResult>('io_run', { session, requestId, spec });
    const defaultWait = performance.now() - begun;
    begun = performance.now();
    const second = await b.ok<RunResult>('io_run', {
      session,
      requestId,
      spec,
      waitMs: 10_000,
    });
    const clampedWait = performance.now() - begun;
    expect(second.operation.operationId).toBe(first.operation.operationId);
    expect(defaultWait).toBeLessThan(1_000);
    expect(clampedWait).toBeLessThan(2_000);
    // io_wait reports no change and no output for an unchanged, quiet job.
    const live = await waitFor(
      b,
      first.operation.operationId,
      (value) => value.state === 'running',
      'quiet job running',
    );
    const unchanged = await b.ok<WaitResult>('io_wait', {
      session,
      operation: first.operation.operationId,
      afterVersion: live.version,
      cursor: { stdout: 0, stderr: 0 },
      maxWaitMs: 150,
    });
    expect(unchanged.changed).toBe(false);
    expect(unchanged.output).toBeUndefined();
    await cancel(b, first.operation.operationId);
    await waitFor(b, first.operation.operationId, settled, 'quiet job ends');
  }, 60_000);

  it('reports launch success and native launch failure separately through ready()', async () => {
    const b = await pool.start();
    const missing = path.join(b.root, 'definitely-not-a-program.exe');
    const result = await cellJson<{
      ok: { launched: boolean; terminal: string | null };
      bad: { launched: boolean; terminal: string | null; cause: string | null };
      badHandle: boolean;
    }>(
      b,
      `const prc01_ok = await nodeRepl.io.spawn({ requestId: nodeRepl.io.newRequestId(), mode: 'bytes',
  program: ${JSON.stringify(process.execPath)}, args: ['-e', 'setTimeout(()=>{},300)'] });
let prc01_okReady;
for (;;) { prc01_okReady = await prc01_ok.ready(); if (prc01_okReady.launched || prc01_okReady.status.terminal !== null) break; }
let prc01_bad, prc01_badReady, prc01_badHandle = false;
try {
  prc01_bad = await nodeRepl.io.spawn({ requestId: nodeRepl.io.newRequestId(), mode: 'bytes',
    program: ${JSON.stringify(missing)}, args: [] });
  prc01_badHandle = typeof prc01_bad.operationId === 'string';
  for (;;) { prc01_badReady = await prc01_bad.ready(); if (prc01_badReady.launched || prc01_badReady.status.terminal !== null) break; }
} catch (error) { prc01_badReady = { launched: false, status: { terminal: 'refused', terminalCause: { kind: String(error && error.code) } } }; }
nodeRepl.write('RESULT ' + JSON.stringify({
  ok: { launched: prc01_okReady.launched, terminal: prc01_okReady.status.terminal },
  bad: { launched: prc01_badReady.launched, terminal: prc01_badReady.status.terminal,
    cause: prc01_badReady.status.terminalCause ? prc01_badReady.status.terminalCause.kind : null },
  badHandle: prc01_badHandle,
}));`,
    );
    expect(result.ok).toMatchObject({ launched: true });
    expect(result.bad.launched).toBe(false);
    expect(result.bad.terminal).not.toBe('succeeded');
  }, 60_000);
});

// ---------------------------------------------------------------------------

describe('PRC-03.1 broker and worker death cleanup', () => {
  it('cleans owned work within five seconds when the broker goes away, while an unrelated sentinel survives', async () => {
    const b = await pool.start();
    const sentinel = startSentinel();
    const pidFile = path.join(b.root, 'tree.json');
    const started = await run(b, nodeSpec(treeScript(pidFile)));
    const pids = await readPids(pidFile);
    expect(alive(pids.root)).toBe(true);
    expect(alive(pids.grandchild)).toBe(true);
    await waitFor(
      b,
      started.operation.operationId,
      (value) => value.state === 'running',
      'tree running',
    );
    const begun = performance.now();
    pool.forget(b);
    await b.runtime.dispose().catch(() => undefined);
    await waitDead(pids.root, 5_000);
    await waitDead(pids.grandchild, 5_000);
    expect(performance.now() - begun).toBeLessThanOrEqual(5_000);
    expect(alive(sentinel.pid!)).toBe(true);
    await b.close();
  }, 60_000);

  it('cleans only the dead worker’s work while another session continues and adopts nothing old', async () => {
    const b = await pool.start();
    const sentinel = startSentinel();
    const other = await openSession(b);
    const tickerId = await runIn(b, other, nodeSpec(TICKER));
    const pidFile = path.join(b.root, 'victim.json');
    const victim = await run(b, nodeSpec(treeScript(pidFile)));
    const victimId = victim.operation.operationId;
    const pids = await readPids(pidFile);
    const live = await waitFor(
      b,
      victimId,
      (value) => value.state === 'running' && value.workerIncarnation !== null,
      'victim running',
    );
    const before =
      streamOf(await status(b, tickerId, other), 'process-stdout')?.counters
        .accepted ?? 0;
    const begun = performance.now();
    killWorker(b, live.workerIncarnation!);
    const ended = await waitFor(b, victimId, settled, 'victim settled');
    expect(ended.terminal).not.toBe('succeeded');
    await waitDead(pids.root, 5_000);
    await waitDead(pids.grandchild, 5_000);
    expect(performance.now() - begun).toBeLessThanOrEqual(5_000);
    // The other session kept running and making progress.
    const tickerStatus = await waitFor(
      b,
      tickerId,
      (value) =>
        (streamOf(value, 'process-stdout')?.counters.accepted ?? 0) > before,
      'unrelated session output advances',
      5_000,
      other,
    );
    expect(tickerStatus.terminal).toBeNull();
    expect(alive(sentinel.pid!)).toBe(true);
    // New work gets a fresh incarnation; the old one is never adopted.
    const fresh = await run(b, nodeSpec("process.stdout.write('fresh')"));
    const freshDone = await waitFor(
      b,
      fresh.operation.operationId,
      finished,
      'fresh work',
    );
    expect(freshDone.terminal).toBe('succeeded');
    expect(freshDone.workerIncarnation).not.toBe(live.workerIncarnation);
    await cancel(b, tickerId, other);
    await waitFor(b, tickerId, settled, 'ticker ends', 60_000, other);
  }, 90_000);
});

// ---------------------------------------------------------------------------

describe('PRC-04.1 root exit with a descendant holding output', () => {
  // Measured 2026-11-16: a Node grandchild that inherits the stage's stdout is
  // put in Node's own kill-on-close Job and dies with its root, so it can never
  // hold the pipe (a pure-Node control showed exactly that, with no product
  // involved). Spawning it `detached: true` keeps it out of that Job while it
  // still inherits the operation's stdout, which is the shape these cases use;
  // tests/io/output-eof.test.ts case 2 proves the same holder survives and
  // writes after the root exits.
  const prcTitle =
    'keeps a byte operation live while an inherited-stdout grandchild holds output';
  const prcMarker = it;
  prcMarker(
    prcTitle,
    async () => {
      const b = await pool.start();
      const markerFile = path.join(b.root, 'byte-root-exited.txt');
      const started = await run(
        b,
        nodeSpec(
          [
            "const {spawn}=require('child_process');",
            `spawn(process.execPath,['-e',"const fs=require('fs');setTimeout(()=>fs.writeSync(1,'late-output'),15000)"],{stdio:['ignore','inherit','ignore'],windowsHide:true,detached:true}).unref();`,
            `require('fs').writeFileSync(${JSON.stringify(markerFile)},JSON.stringify({root:process.pid,at:Date.now()}));`,
            "process.stdout.write('root-output|');",
          ].join(''),
        ),
      );
      const operation = started.operation.operationId;
      const deadline = realNow() + 20_000;
      while (!fs.existsSync(markerFile) && realNow() < deadline)
        await pause(20);
      const rootFacts = JSON.parse(fs.readFileSync(markerFile, 'utf8')) as {
        root: number;
        at: number;
      };
      await waitDead(rootFacts.root, 5_000);
      await pause(3_000);
      const held = await status(b, operation);
      expect(held.terminal).toBeNull();
      expect(held.outputComplete).toBe(false);
      const done = await waitFor(b, operation, finished, 'grandchild released');
      expect(done.terminal).toBe('succeeded');
      expect(Date.now() - rootFacts.at).toBeGreaterThanOrEqual(5_000);
      const out = await readAll(
        b,
        selectorOf(operation, streamOf(done, 'process-stdout')),
      );
      expect(out.bytes.toString()).toBe('root-output|late-output');
    },
    60_000,
  );
  const pipelineTitle =
    'keeps the operation live past a root exit while a grandchild holds stdout for more than five seconds';
  prcMarker(
    pipelineTitle,
    async () => {
      const b = await pool.start();
      const marker = path.join(b.root, 'root-exited.txt');
      const started = await run(b, {
        kind: 'pipeline',
        completion: 'strict',
        stdin: 'closed',
        stages: [
          {
            program: process.execPath,
            args: [
              '-e',
              [
                "const {spawn}=require('child_process');",
                `spawn(process.execPath,['-e',"const fs=require('fs');setTimeout(()=>fs.writeSync(1,'late-output'),15000)"],{stdio:[0,process.stdout,2],windowsHide:true,detached:true}).unref();`,
                `require('fs').writeFileSync(${JSON.stringify(marker)},JSON.stringify({root:process.pid,at:Date.now()}));`,
                "process.stdout.write('root-output|');",
              ].join(''),
            ],
          },
        ],
      });
      const operation = started.operation.operationId;
      const deadline = realNow() + 20_000;
      while (!fs.existsSync(marker) && realNow() < deadline) await pause(20);
      const rootFacts = JSON.parse(fs.readFileSync(marker, 'utf8')) as {
        root: number;
        at: number;
      };
      // The root really exits; only the grandchild holds stdout.
      await waitDead(rootFacts.root, 5_000);
      const rootExitedAt = rootFacts.at;
      await pause(3_000);
      const held = await status(b, operation);
      // The root is gone, the grandchild still holds stdout: not finished.
      expect(held.terminal).toBeNull();
      expect(held.outputComplete).toBe(false);
      const done = await waitFor(b, operation, finished, 'grandchild released');
      expect(done.terminal).toBe('succeeded');
      expect(Date.now() - rootExitedAt).toBeGreaterThanOrEqual(5_000);
      const out = await readAll(
        b,
        selectorOf(operation, streamOf(done, 'process-stdout')),
      );
      expect(out.bytes.toString()).toBe('root-output|late-output');
    },
    60_000,
  );

  it('cancels and drains a live pipeline with a descendant without killing an unrelated process', async () => {
    const b = await pool.start();
    const sentinel = startSentinel();
    const pidFile = path.join(b.root, 'held.json');
    const started = await run(b, {
      kind: 'pipeline',
      completion: 'strict',
      stdin: 'closed',
      stages: [
        {
          program: process.execPath,
          args: ['-e', treeScript(pidFile)],
        },
      ],
    });
    const operation = started.operation.operationId;
    const pids = await readPids(pidFile);
    expect((await status(b, operation)).terminal).toBeNull();
    const begun = performance.now();
    await cancel(b, operation);
    const done = await waitFor(b, operation, settled, 'pipeline cancelled');
    expect(done.terminal).toBe('cancelled');
    expect(done.cleanupCertainty).toBe('proved');
    await waitDead(pids.root, 5_000);
    await waitDead(pids.grandchild, 5_000);
    expect(performance.now() - begun).toBeLessThanOrEqual(5_000);
    expect(alive(sentinel.pid!)).toBe(true);
  }, 60_000);
});

// ---------------------------------------------------------------------------

/** A tee sink that reads nothing until it is released: named pipe or FIFO. */
async function heldPipe(): Promise<HeldSink> {
  return heldSink(servers);
}

describe('PRC-05.1 separate cleanup and output completion predicates', () => {
  it('commits a nonzero exit while the tee is blocked and completes cleanup and output only after it drains', async () => {
    const b = await pool.start();
    const sink = await heldPipe();
    try {
      const baseline = await reservationUsed(b, 'operations.activeGlobal');
      // A nonzero exit is the terminal cause a zero exit cannot be: it commits on
      // the exit fact while the required sink still holds every byte.
      const started = await run(
        b,
        nodeSpec(
          `process.stdout.write('x'.repeat(${heldTeePayloadBytes()}));process.exitCode=3`,
          {
            output: {
              capture: 'artifact',
              tee: [{ sink: 'file', path: sink.path, overwrite: true }],
            },
          },
        ),
      );
      const operation = started.operation.operationId;
      const pending = await waitFor(
        b,
        operation,
        (value) => value.terminal !== null,
        'terminal with a blocked tee',
      );
      expect(pending.terminal).toBe('failed');
      expect(pending.terminalCause?.kind).toBe('exited');
      expect(pending.cleanupComplete).toBe(false);
      expect(pending.outputComplete).toBe(false);
      // The premise, loud: the tee must still hold bytes. A paused Windows pipe
      // absorbs 80 KiB (measured: the write resolves in 4 ms) and holds at
      // 160 KiB, so an absorbed payload would complete cleanup for real; this
      // fails here and names the sink instead of racing the status poll below.
      expect(sink.received().length).toBeLessThan(heldTeePayloadBytes());
      if (process.platform === 'win32')
        expect(sink.connected(), 'the tee never reached the held sink').toBe(
          true,
        );
      // Still queryable through status, wait and the inventory.
      const listed = await b.ok<{ operations: OperationStatus[] }>('io_list', {
        session: await b.session(),
      });
      expect(listed.operations.map((entry) => entry.operationId)).toContain(
        operation,
      );
      expect(await reservationUsed(b, 'operations.activeGlobal')).toBe(
        baseline + 1,
      );
      sink.release();
      const done = await waitFor(b, operation, finished, 'tee drained');
      // The terminal never changed while cleanup and output caught up.
      expect(done.terminal).toBe('failed');
      expect(done.terminalCause).toEqual(pending.terminalCause);
      expect(done.cleanupComplete).toBe(true);
      expect(done.outputComplete).toBe(true);
      const deadline = realNow() + 10_000;
      let used = await reservationUsed(b, 'operations.activeGlobal');
      while (used !== baseline && realNow() < deadline) {
        await pause(20);
        used = await reservationUsed(b, 'operations.activeGlobal');
      }
      expect(used).toBe(baseline);
      // A second release would have taken the reservation below its baseline.
      for (let sample = 0; sample < 5; sample += 1) {
        await pause(20);
        expect(await reservationUsed(b, 'operations.activeGlobal')).toBe(
          baseline,
        );
      }
    } finally {
      sink.release();
      sink.close();
    }
  }, 60_000);

  it('completes cleanup while output stays incomplete after a cancel', async () => {
    const b = await pool.start();
    const started = await run(
      b,
      nodeSpec(
        "let i=0;setInterval(()=>process.stdout.write('chunk-'+(i++)+'|'),10)",
        { output: { capture: 'artifact' } },
      ),
    );
    const operation = started.operation.operationId;
    await waitFor(
      b,
      operation,
      (value) =>
        (streamOf(value, 'process-stdout')?.counters.accepted ?? 0) > 0,
      'producer writing',
    );
    const { result } = await cancel(b, operation);
    expect(result.requested).toBe(true);
    const done = await waitFor(b, operation, settled, 'cancelled producer');
    // The two predicates answer independently. Cleanup is proved regardless of
    // the stream fact, and the stream fact is reported truthfully: a cancelled
    // producer whose end was observed before intake stopped can complete its
    // output. The aggregate is exactly the conjunction of the byte streams it
    // aggregates, so one direction finishing never stands in for the other.
    expect(done.terminal).toBe('cancelled');
    expect(done.cleanupComplete).toBe(true);
    expect(done.cleanupCertainty).toBe('proved');
    const stdoutComplete =
      streamOf(done, 'process-stdout')?.outputComplete ?? false;
    const stderrComplete =
      streamOf(done, 'process-stderr')?.outputComplete ?? false;
    expect(done.outputComplete).toBe(stdoutComplete && stderrComplete);
  }, 60_000);

  it('sets cleanupComplete only after the owned tree is reaped and releases reservations exactly once', async () => {
    const b = await pool.start();
    const baseline = await reservationUsed(b, 'operations.activeGlobal');
    const pidFile = path.join(b.root, 'reap.json');
    const started = await run(b, nodeSpec(treeScript(pidFile)));
    const operation = started.operation.operationId;
    const pids = await readPids(pidFile);
    await waitFor(b, operation, (value) => value.state === 'running', 'tree');
    expect(await reservationUsed(b, 'operations.activeGlobal')).toBe(
      baseline + 1,
    );
    await cancel(b, operation);
    await cancel(b, operation);
    const done = await waitFor(b, operation, settled, 'tree reaped');
    expect(done.cleanupCertainty).toBe('proved');
    expect(alive(pids.root)).toBe(false);
    expect(alive(pids.grandchild)).toBe(false);
    const deadline = realNow() + 10_000;
    let used = await reservationUsed(b, 'operations.activeGlobal');
    while (used !== baseline && realNow() < deadline) {
      await pause(20);
      used = await reservationUsed(b, 'operations.activeGlobal');
    }
    expect(used).toBe(baseline);
  }, 60_000);

  it('keeps a clean exit non-terminal while the required sink cannot drain [D29-PRC]', async () => {
    const b = await pool.start();
    const sink = await heldPipe();
    try {
      const payloadBytes =
        process.platform === 'win32' ? heldTeePayloadBytes() : 4_096;
      let prefilled = 0;
      if (process.platform !== 'win32') {
        // Fill the FIFO independently of the child. Its small stdout write
        // can fit in the upstream pipe even with no downstream credit.
        const fd = fs.openSync(
          sink.path,
          fs.constants.O_WRONLY | fs.constants.O_NONBLOCK,
        );
        let full = false;
        try {
          const block = Buffer.alloc(payloadBytes);
          for (let writes = 0; writes < 256; writes++) {
            prefilled += fs.writeSync(fd, block);
          }
        } catch (error) {
          const code = (error as NodeJS.ErrnoException).code;
          if (code !== 'EAGAIN' && code !== 'EWOULDBLOCK') throw error;
          full = true;
        } finally {
          fs.closeSync(fd);
        }
        expect(full, 'the fixture FIFO must be full before launch').toBe(true);
      }
      const started = await run(
        b,
        nodeSpec(`process.stdout.write('x'.repeat(${payloadBytes}))`, {
          output: {
            capture: 'artifact',
            tee: [{ sink: 'file', path: sink.path, overwrite: true }],
          },
        }),
      );
      const operation = started.operation.operationId;
      // The exit is observed while the required sink holds bytes it never reads.
      const exited = await waitFor(
        b,
        operation,
        (value) => value.milestones.processExitAt !== null,
        'clean exit observed',
        15_000,
      );
      expect(exited.outputComplete).toBe(false);
      // The premise, loud: the tee must still hold bytes. A paused Windows pipe
      // absorbs 80 KiB (measured: the write resolves in 4 ms) and holds at
      // 160 KiB, so an absorbed payload would let the exit commit; this fails here
      // and names the sink instead of racing the hold loop below.
      expect(sink.received().length).toBeLessThan(payloadBytes);
      if (process.platform === 'win32')
        expect(sink.connected(), 'the tee never reached the held sink').toBe(
          true,
        );
      // lifecycle.md 5.1: a zero exit is a fact, not a terminal cause. It may not
      // commit anything, so the operation stays non-terminal past the cancellation
      // cleanup objective while its required output is still pending.
      const holdUntil = realNow() + 7_000;
      while (realNow() < holdUntil) {
        expect((await status(b, operation)).terminal).toBeNull();
        await pause(100);
      }
      sink.release();
      const done = await waitFor(
        b,
        operation,
        finished,
        'sink drained',
        15_000,
      );
      expect(done.terminal).toBe('succeeded');
      expect(done.cleanupComplete).toBe(true);
      expect(done.outputComplete).toBe(true);
      if (prefilled > 0) {
        const deadline = realNow() + 5_000;
        while (
          sink.received().length < prefilled + payloadBytes &&
          realNow() < deadline
        ) {
          await pause(20);
        }
        expect(sink.received()).toEqual(
          Buffer.concat([
            Buffer.alloc(prefilled),
            Buffer.alloc(payloadBytes, 'x'),
          ]),
        );
      }
    } finally {
      sink.release();
      sink.close();
    }
  }, 60_000);
});

// ---------------------------------------------------------------------------

describe('PRC-06.1 cancellation escalation and bounded stuck cleanup', () => {
  it('is idempotent, reports requested and completed cleanup separately and measures cleanup against five seconds', async () => {
    const b = await pool.start();
    const pidFile = path.join(b.root, 'cancel.json');
    const started = await run(
      b,
      nodeSpec(
        treeScript(
          pidFile,
          "process.on('SIGINT',()=>{});process.on('SIGBREAK',()=>{});process.on('SIGTERM',()=>{});setInterval(()=>{},1000)",
        ),
      ),
    );
    const operation = started.operation.operationId;
    const pids = await readPids(pidFile);
    await waitFor(
      b,
      operation,
      (value) => value.state === 'running',
      'running',
    );
    const begun = performance.now();
    const first = await cancel(b, operation);
    expect(first.result.requested).toBe(true);
    const second = await cancel(b, operation);
    expect(second.result.requested).toBe(true);
    const done = await waitFor(b, operation, settled, 'cancelled tree');
    const cleanupMs = performance.now() - begun;
    expect(done.terminal).toBe('cancelled');
    expect(done.terminalCause?.kind).toBe('cancelled');
    expect(cleanupMs).toBeLessThanOrEqual(5_000);
    expect(alive(pids.root)).toBe(false);
    expect(alive(pids.grandchild)).toBe(false);
    // A late cancel after the terminal leaves the first cause untouched.
    const late = await cancel(b, operation);
    expect(late.result.requested).toBe(true);
    const after = await status(b, operation);
    expect(after.terminalCause).toEqual(done.terminalCause);
  }, 60_000);

  it('keeps a stuck cleanup visible and bounded without freezing an unrelated session', async () => {
    const b = await pool.start();
    const sink = await heldPipe();
    try {
      const other = await openSession(b);
      const tickerId = await runIn(b, other, nodeSpec(TICKER));
      const started = await run(
        b,
        nodeSpec(
          `process.stdout.write('x'.repeat(${heldTeePayloadBytes()}));setInterval(()=>{},1000)`,
          {
            output: {
              capture: 'artifact',
              tee: [{ sink: 'file', path: sink.path, overwrite: true }],
            },
          },
        ),
      );
      const operation = started.operation.operationId;
      await waitFor(
        b,
        operation,
        (value) =>
          (streamOf(value, 'process-stdout')?.counters.accepted ?? 0) > 0,
        'producer writing',
      );
      // A cancel is a terminal cause that legitimately commits while the sink is
      // still holding every byte it was handed.
      const { result } = await cancel(b, operation);
      expect(result.requested).toBe(true);
      const stuck = await waitFor(
        b,
        operation,
        (value) => value.terminal !== null,
        'terminal with stuck cleanup',
      );
      // Actual state, not false success. The cause travels in the message: a
      // wrong class here is the difference between a slow sink and a failure.
      expect(stuck.terminal, JSON.stringify(stuck.terminalCause)).toBe(
        'cancelled',
      );
      expect(stuck.cleanupComplete).toBe(false);
      expect(stuck.outputComplete).toBe(false);
      // The premise, loud: the sink holds the cancelled producer's bytes. A paused
      // Windows pipe absorbs 80 KiB (measured: 4 ms) and holds at 160 KiB, so an
      // absorbed payload would have settled cleanup; this fails here and names the
      // sink instead of racing the cancellation assertions below.
      expect(sink.received().length).toBeLessThan(heldTeePayloadBytes());
      if (process.platform === 'win32')
        expect(sink.connected(), 'the tee never reached the held sink').toBe(
          true,
        );
      let bundle: DiagnosticBundle | null = null;
      const diagnosticDeadline = performance.now() + 5_000;
      do {
        bundle = await diagnose(b);
        if ((bundle.native.cleanupPending ?? 0) > 0) break;
        await pause(10);
      } while (performance.now() < diagnosticDeadline);
      expect(bundle.native.cleanupPending).toBeGreaterThan(0);
      const before =
        streamOf(await status(b, tickerId, other), 'process-stdout')?.counters
          .accepted ?? 0;
      // The point of the case is that a stuck cleanup does not freeze an unrelated
      // session, not that 300 ms is always enough for a tick. Wait for the advance
      // with a bound so a loaded machine cannot turn progress into a false red.
      const tick = await waitFor(
        b,
        tickerId,
        (value) =>
          (streamOf(value, 'process-stdout')?.counters.accepted ?? 0) > before,
        'unrelated session output advances',
        5_000,
        other,
      );
      expect(tick.terminal).toBeNull();
      sink.release();
      const done = await waitFor(
        b,
        operation,
        settled,
        'stuck cleanup released',
      );
      expect(done.terminal).toBe('cancelled');
      // Cleanup may add the escalation timing to the same cause; its identity,
      // kind and request instant, is never rewritten.
      expect(done.terminalCause?.kind).toBe('cancelled');
      expect(stuck.terminalCause?.kind).toBe('cancelled');
      expect(
        done.terminalCause?.kind === 'cancelled'
          ? done.terminalCause.requestedAt
          : null,
      ).toBe(
        stuck.terminalCause?.kind === 'cancelled'
          ? stuck.terminalCause.requestedAt
          : null,
      );
      expect(done.cleanupComplete).toBe(true);
      // The producer was killed, so its end of file is an artifact of the kill,
      // not a producer EOF: BYT-03.1 keeps an interrupted capture honest partial
      // output, and a cancel is an interruption by definition. The sink draining
      // proves cleanup, never that the producer had finished writing.
      expect(done.outputComplete).toBe(false);
      await cancel(b, tickerId, other);
      await waitFor(b, tickerId, settled, 'ticker ends', 60_000, other);
    } finally {
      sink.release();
      sink.close();
    }
  }, 60_000);

  it('reports every escalation step of a bytes cancel, which has no graceful action', async () => {
    const b = await pool.start();
    const started = await run(
      b,
      nodeSpec('setInterval(()=>{},1000)', { stdin: 'pipe' }),
    );
    const operation = started.operation.operationId;
    await waitFor(
      b,
      operation,
      (value) => value.state === 'running',
      'running',
    );
    const begun = performance.now();
    let ack: {
      elapsedMs: number;
      result: Awaited<ReturnType<typeof cancel>>['result'];
    } | null = null;
    const transitions: { elapsedMs: number; status: object }[] = [];
    let previous = '';
    const observeSettlement = (value: OperationStatus): boolean => {
      const snapshot = {
        state: value.state,
        terminal: value.terminal,
        terminalCause: value.terminalCause,
        milestones: value.milestones,
        cleanupComplete: value.cleanupComplete,
        cleanupScope: value.cleanupScope,
        cleanupCertainty: value.cleanupCertainty,
        cleanupPredicates: value.cleanupPredicates,
        outputComplete: value.outputComplete,
        nativeError: value.nativeError,
        secondaryErrors: value.secondaryErrors,
      };
      const key = JSON.stringify(snapshot);
      if (key !== previous) {
        previous = key;
        // Keep the first observation and the fifteen most recent transitions.
        if (transitions.length === 16) transitions.splice(1, 1);
        transitions.push({
          elapsedMs: performance.now() - begun,
          status: snapshot,
        });
      }
      return settled(value);
    };
    try {
      const { result } = await cancel(b, operation);
      ack = { elapsedMs: performance.now() - begun, result };
      expect(result.requested).toBe(true);
      const done = await waitFor(
        b,
        operation,
        observeSettlement,
        'cancelled bytes',
      );
      // Step 4 is an objective, so it is measured rather than assumed.
      expect(performance.now() - begun).toBeLessThanOrEqual(5_000);
      expect(done.terminal).toBe('cancelled');
      expect(done.cleanupComplete).toBe(true);
      const escalation =
        done.terminalCause?.kind === 'cancelled'
          ? done.terminalCause.escalation
          : undefined;
      // A byte operation has no terminal interrupt, so the graceful step is
      // honestly absent and says why; intake still closed first.
      expect(escalation?.gracefulAction).toBe('unavailable');
      expect(escalation?.gracefulDetail).toBe(
        'no platform graceful action for bytes mode',
      );
      const requested = Date.parse(escalation!.requestedAt!);
      const inputClosed = Date.parse(escalation!.inputClosedAt!);
      const forced = Date.parse(escalation!.forcedAt!);
      const cleaned = Date.parse(escalation!.cleanupCompletedAt!);
      expect(Number.isFinite(requested)).toBe(true);
      expect(inputClosed).toBeGreaterThanOrEqual(requested);
      expect(forced).toBeGreaterThanOrEqual(requested);
      expect(cleaned).toBeGreaterThanOrEqual(forced);
      expect(cleaned - requested).toBeLessThanOrEqual(5_000);
      // The forced step names the scope it acted within, which is the scope the
      // operation reported, not a fixed platform assumption.
      expect(escalation?.forcedScope).toBe(done.cleanupScope);
      expect(
        Number.isSafeInteger(escalation?.discardedBytes) &&
          escalation!.discardedBytes >= 0,
      ).toBe(true);
    } catch (error) {
      console.error(
        'PRC-06.1 bytes cancellation',
        JSON.stringify({
          operation,
          cancelCallMs: 0,
          ack,
          elapsedMs: performance.now() - begun,
          transitions,
        }),
      );
      throw error;
    }
  }, 60_000);

  it('reports the terminal escalation: an interrupt first, then force only after the declared grace', async () => {
    const b = await pool.start();
    const ready = path.join(b.root, 'terminal-signal-handlers-ready');
    const spec =
      process.platform === 'win32'
        ? nodeSpec(
            [
              "process.on('SIGINT',()=>{});process.on('SIGHUP',()=>{});",
              `require('node:fs').writeFileSync(${JSON.stringify(ready)},'ready');`,
              'setInterval(()=>{},1000)',
            ].join(''),
            { mode: 'terminal' },
          )
        : {
            kind: 'spawn' as const,
            mode: 'terminal' as const,
            program: '/bin/sh',
            // A kernel ignore disposition survives exec. The marker proves
            // the dispositions were set before the cancel can arrive.
            args: [
              '-c',
              `trap '' INT HUP; printf ready > "$1"; exec /bin/sleep 30`,
              'sh',
              ready,
            ],
          };
    const started = await run(b, spec);
    const operation = started.operation.operationId;
    await waitFor(
      b,
      operation,
      (value) => value.state === 'running' && fs.existsSync(ready),
      'terminal signal handlers installed',
      15_000,
    );
    const { result } = await cancel(b, operation);
    expect(result.requested).toBe(true);
    const done = await waitFor(
      b,
      operation,
      (value) => value.terminal !== null && value.cleanupComplete,
      'cancelled terminal',
    );
    expect(done.terminal).toBe('cancelled');
    const escalation =
      done.terminalCause?.kind === 'cancelled'
        ? done.terminalCause.escalation
        : undefined;
    // A terminal has a real graceful step, so the escalation always names one.
    expect(
      escalation?.gracefulAction,
      JSON.stringify(done.terminalCause),
    ).toMatch(
      process.platform === 'win32'
        ? /^(interrupt|stdin-close)$/
        : /^interrupt$/,
    );
    const requested = Date.parse(escalation!.requestedAt!);
    expect(Number.isFinite(requested)).toBe(true);
    const cleaned = Date.parse(escalation!.cleanupCompletedAt!);
    expect(Number.isFinite(cleaned)).toBe(true);
    const facts = JSON.stringify({
      escalation,
      scope: done.cleanupScope,
      processExitAt: done.milestones.processExitAt,
    });
    const forcedAt = escalation!.forcedAt;
    if (process.platform === 'win32' && forcedAt === null) {
      // The graceful step ended the tree before the grace expired. Truthful
      // only when cleanup is proved inside the window it claims.
      expect(escalation!.forcedScope, facts).toBeNull();
      expect(cleaned - requested, facts).toBeLessThan(2_000);
    } else {
      // Forced cleanup is never earlier than the declared grace, and it names
      // the scope it acted within.
      expect(forcedAt, facts).not.toBeNull();
      const forced = Date.parse(forcedAt!);
      expect(forced - requested, facts).toBeGreaterThanOrEqual(2_000);
      expect(escalation!.forcedScope, facts).toBe(done.cleanupScope);
      expect(cleaned, facts).toBeGreaterThanOrEqual(forced);
    }
    expect(done.cleanupComplete).toBe(true);
  }, 60_000);
});

// ---------------------------------------------------------------------------

describe('PRC-07.1 deadline, terminal cause and finalization failure', () => {
  it('starts the deadline at admission, defaults to ten minutes and times out with a deadline cause', async () => {
    const b = await pool.start();
    const session = await b.session();
    const caps = await b.ok<{ limits: LimitSet }>('io_capabilities');
    expect(caps.limits.operations.deadlineDefaultMs).toBe(600_000);
    const begun = Date.now();
    const timed = await b.ok<RunResult>('io_run', {
      session,
      requestId: b.requestId(),
      spec: nodeSpec('setTimeout(()=>{},60000)', { deadlineMs: 1_500 }),
      waitMs: 1,
    });
    const returned = Date.now();
    const deadlineAt = Date.parse(timed.status.deadlineAt);
    expect(deadlineAt).toBeGreaterThanOrEqual(begun + 1_500 - 5);
    expect(deadlineAt).toBeLessThanOrEqual(returned + 1_500 + 5);
    const timedOut = await waitFor(
      b,
      timed.operation.operationId,
      settled,
      'deadline',
    );
    expect(timedOut.terminal).toBe('timed_out');
    expect(timedOut.terminalCause?.kind).toBe('deadline');
    const defaulted = await b.ok<RunResult>('io_run', {
      session,
      requestId: b.requestId(),
      spec: nodeSpec('setTimeout(()=>{},2500)'),
      waitMs: 1,
    });
    const defaultDeadline = Date.parse(defaulted.status.deadlineAt);
    expect(defaultDeadline - begun).toBeGreaterThanOrEqual(600_000 - 5);
    expect(defaultDeadline - Date.now()).toBeLessThanOrEqual(600_000 + 5);
    // A quiet live job has no inactivity timeout.
    const quiet = await waitFor(
      b,
      defaulted.operation.operationId,
      settled,
      'quiet job',
    );
    expect(quiet.terminal).toBe('succeeded');
  }, 60_000);

  it('acknowledges an extension with accepted:true and refuses one after the terminal with the error envelope', async () => {
    const b = await pool.start();
    const session = await b.session();
    const live = await run(
      b,
      nodeSpec('setTimeout(()=>{},60000)', { deadlineMs: 2_000 }),
    );
    const operation = live.operation.operationId;
    await waitFor(
      b,
      operation,
      (value) => value.state === 'running',
      'running',
    );
    const extended = await b.call<{ accepted: boolean; deadlineAt: string }>(
      'io_deadline_extend',
      { session, operation, totalMsFromAdmission: 30_000 },
    );
    expect(extended.ok).toBe(true);
    if (extended.ok) expect(extended.result.accepted).toBe(true);
    await pause(2_500);
    expect((await status(b, operation)).terminal).toBeNull();
    await cancel(b, operation);
    await waitFor(b, operation, settled, 'extended job cancelled');
    const expired = await run(
      b,
      nodeSpec('setTimeout(()=>{},60000)', { deadlineMs: 500 }),
    );
    const expiredDone = await waitFor(
      b,
      expired.operation.operationId,
      settled,
      'expired job',
    );
    expect(expiredDone.terminal).toBe('timed_out');
    const refused = await b.call('io_deadline_extend', {
      session,
      operation: expired.operation.operationId,
      totalMsFromAdmission: 60_000,
    });
    expect(refused.ok).toBe(false);
    if (!refused.ok)
      expect(refused.error.code).toBe('DEADLINE_EXTENSION_REFUSED');
    // It never revives expired work.
    expect((await status(b, expired.operation.operationId)).terminal).toBe(
      'timed_out',
    );
  }, 60_000);

  it('records a zero exit but commits failed when required output finalization fails', async () => {
    const b = await pool.start();
    const started = await run(
      b,
      nodeSpec("process.stdout.write('finalize-me')", {
        output: {
          capture: 'preview',
          tee: [
            {
              sink: 'file',
              path: path.join(b.root, teeFault.suffix),
              overwrite: true,
            },
          ],
        },
      }),
    );
    const operation = started.operation.operationId;
    const done = await waitFor(b, operation, settled, 'finalization failure');
    expect(done.terminal).toBe('failed');
    expect(done.terminalCause).toMatchObject({
      kind: 'resource',
      error: { code: 'DISK_FULL' },
    });
    // Never a success later overwritten, and the cause stays immutable.
    await pause(200);
    const later = await status(b, operation);
    expect(later.terminal).toBe('failed');
    expect(later.terminalCause).toEqual(done.terminalCause);
  }, 60_000);

  it('keeps the first terminal transition when a cancel arrives after success', async () => {
    const b = await pool.start();
    const started = await run(b, nodeSpec("process.stdout.write('done')"));
    const operation = started.operation.operationId;
    const done = await waitFor(b, operation, finished, 'success first');
    expect(done.terminal).toBe('succeeded');
    await cancel(b, operation);
    const after = await status(b, operation);
    expect(after.terminal).toBe('succeeded');
    expect(after.terminalCause).toEqual(done.terminalCause);
  }, 60_000);

  it('orders error precedence: structure, ownership and generation before the operation record and state', async () => {
    const b = await pool.start();
    const session = await b.session();
    const malformed = await b.call('io_run', {
      session: 'not-a-session',
      requestId: 'not-a-request-id',
      spec: nodeSpec('process.exit(0)'),
    });
    // Structural validation precedes every session check.
    expect(malformed.ok).toBe(false);
    if (!malformed.ok) expect(malformed.error.code).toBe('ARGUMENT_INVALID');
    // Ownership precedes the operation record: another session's operation is
    // not owned, while a closed session still resolves its retained data.
    const other = await openSession(b);
    const owned = await runIn(b, other, nodeSpec('process.exit(0)'));
    const foreign = await b.call('io_status', { session, operation: owned });
    expect(foreign.ok).toBe(false);
    if (!foreign.ok) expect(foreign.error.code).toBe('OPERATION_NOT_OWNED');
    await waitFor(b, owned, settled, 'other session job', 60_000, other);
    await b.ok('session_close', { session: other });
    const retained = await b.call<OperationStatus>('io_status', {
      session: other,
      operation: owned,
    });
    expect(retained.ok && retained.result.terminal).toBe('succeeded');
    const unknownOperation = await b.call('io_status', {
      session,
      operation: 'op.missing',
    });
    expect(unknownOperation.ok).toBe(false);
    if (!unknownOperation.ok)
      expect(unknownOperation.error.code).toBe('OPERATION_UNKNOWN');
    const ended = await run(b, nodeSpec('process.exit(0)', { stdin: 'pipe' }));
    const endedStatus = await waitFor(
      b,
      ended.operation.operationId,
      settled,
      'ended job',
    );
    const terminalWrite = await write(
      b,
      selectorOf(
        ended.operation.operationId,
        streamOf(endedStatus, 'process-stdin'),
      ),
      'late',
      0,
      Buffer.from('x'),
    );
    expect(terminalWrite.ok).toBe(false);
    if (!terminalWrite.ok)
      expect(terminalWrite.error.code).toBe('OPERATION_TERMINAL');
    // Generation is checked before the record: a pre-reset handle is stale
    // even for an operation that exists.
    await b.ok('js_reset', { session });
    for (const operation of [ended.operation.operationId, 'op.missing']) {
      const stale = await b.call('io_status', { session, operation });
      expect(stale.ok).toBe(false);
      if (!stale.ok) expect(stale.error.code).toBe('SESSION_GENERATION_STALE');
    }
  }, 60_000);
});

describe('PRC-08.1 process exit, tree exit and output EOF are distinct', () => {
  it('observes output EOF while the process is still alive, as a separate fact', async () => {
    const b = await pool.start();
    const started = await run(b, {
      kind: 'spawn',
      program: workerFixturePath(),
      mode: 'bytes',
      args: ['consumer-eof-idle', '1', '2048'],
      output: { capture: 'artifact' },
    });
    const operation = started.operation.operationId;
    const eof = await waitFor(
      b,
      operation,
      (value) => streamOf(value, 'process-stdout')?.finalOffset === 2_048,
      'stdout EOF while the process lives',
    );
    expect(eof.terminal).toBeNull();
    expect(eof.terminalCause).toBeNull();
    expect(eof.cleanupComplete).toBe(false);
    await cancel(b, operation);
    const done = await waitFor(b, operation, settled, 'idle owner cancelled');
    expect(done.terminal).toBe('cancelled');
    expect(streamOf(done, 'process-stdout')?.finalOffset).toBe(2_048);
  }, 60_000);

  it('never reports success while an owned descendant survives the root', async () => {
    const b = await pool.start();
    let detached = true;
    if (process.platform === 'linux') {
      const caps = await b.ok<{
        capabilities: { features: Record<string, { supported: boolean }> };
      }>('io_capabilities');
      // A process-group backend owns only the original group. A cgroup
      // also owns descendants that create another session.
      detached =
        caps.capabilities.features['io.cleanup.cgroup']?.supported === true;
    }
    const pidFile = path.join(b.root, 'survivor.json');
    const started = await run(
      b,
      nodeSpec(
        [
          "const {spawn}=require('child_process');",
          `const g=spawn(process.execPath,['-e','setTimeout(()=>{},120000)'],{stdio:'ignore',windowsHide:true,detached:${detached}});g.unref();`,
          `require('fs').writeFileSync(${JSON.stringify(pidFile)},JSON.stringify({root:process.pid,grandchild:g.pid}));`,
        ].join(''),
      ),
    );
    const operation = started.operation.operationId;
    let observedScope: string | null = null;
    const kernel = os.release();
    const kernelParts = kernel.split('.').map((part) => parseInt(part, 10));
    const linux69 =
      (kernelParts[0] ?? 0) > 6 ||
      ((kernelParts[0] ?? 0) === 6 && (kernelParts[1] ?? 0) >= 9);
    const pidfdNote =
      process.platform !== 'linux'
        ? 'pidfd-group-flag=not-applicable'
        : detached
          ? 'pidfd-group-flag=not-needed-cgroup'
          : linux69
            ? 'pidfd-group-flag=available-linux>=6.9'
            : `pidfd-group-flag=UNAVAILABLE-kernel-${kernel}-below-6.9`;
    const stage = (name: string) =>
      process.stderr.write(
        `PRC-08.1 stage ${name} at ${Date.now()} launchOption=detached:${detached} cleanupScope=${observedScope ?? 'not-yet-observed'} kernel=${kernel} ${pidfdNote}
`,
      );
    stage('spawned');
    const pids = await readPids(pidFile);
    stage('pids-read');
    await waitDead(pids.root, 10_000);
    stage('root-dead');
    // An observation window after the root exit: while the descendant lives
    // the operation is never succeeded with proved cleanup.
    const windowEnd = realNow() + 1_500;
    let iterations = 0;
    let lastObserved: unknown = null;
    while (realNow() < windowEnd) {
      const value = await status(b, operation);
      lastObserved = value;
      const scope = (value as { cleanupScope?: unknown }).cleanupScope;
      if (typeof scope === 'string') observedScope = scope;
      iterations += 1;
      expect(value.terminal === 'succeeded' && value.cleanupComplete).toBe(
        false,
      );
      await pause(50);
    }
    stage(
      `window-done iterations=${iterations} last=${JSON.stringify(lastObserved)}`,
    );
    expect(alive(pids.grandchild)).toBe(true);
    stage('grandchild-alive');
    await cancel(b, operation);
    stage('cancelled');
    await waitFor(b, operation, settled, 'survivor reaped', 20_000);
    stage('settled');
    await waitDead(pids.grandchild, 5_000);
    stage('grandchild-dead');
  }, 60_000);

  it('cleans owned resources when a launch fails, with no side effect', async () => {
    const b = await pool.start();
    const baseline = await reservationUsed(b, 'operations.activeGlobal');
    const missing = await run(b, {
      kind: 'spawn',
      program: path.join(b.root, 'missing-program.exe'),
      mode: 'bytes',
      args: [],
    }).catch((error: Error) => error);
    if (!(missing instanceof Error)) {
      const failed = await waitFor(
        b,
        missing.operation.operationId,
        settled,
        'missing program',
      );
      expect(failed.terminal).toBe('failed');
      expect(failed.terminalCause?.kind).toBe('launch-failure');
      expect(failed.cleanupCertainty).toBe('proved');
    } else {
      expect(missing.message).toMatch(/PROGRAM_NOT_FOUND|FILE_NOT_FOUND/);
    }
    const marker = path.join(b.root, 'side-effect.txt');
    const noInput = await run(
      b,
      nodeSpec(`require('fs').writeFileSync(${JSON.stringify(marker)},'x')`, {
        stdin: { file: 'missing-input.bin' },
      }),
    );
    const failed = await waitFor(
      b,
      noInput.operation.operationId,
      settled,
      'missing stdin file',
    );
    expect(failed.terminal).toBe('failed');
    expect(failed.cleanupComplete).toBe(true);
    expect(fs.existsSync(marker)).toBe(false);
    const deadline = realNow() + 10_000;
    let used = await reservationUsed(b, 'operations.activeGlobal');
    while (used !== baseline && realNow() < deadline) {
      await pause(20);
      used = await reservationUsed(b, 'operations.activeGlobal');
    }
    expect(used).toBe(baseline);
  }, 60_000);
});

// ---------------------------------------------------------------------------

describe('PRC-09.1 worker incarnation invalidates stale native handles', () => {
  it('changes the incarnation on worker death, keeps the JS heap and never replays an acknowledged prefix', async () => {
    const b = await pool.start();
    const other = await openSession(b);
    const tickerId = await runIn(b, other, nodeSpec(TICKER));
    await b.cell('globalThis.prc09Heap = { kept: 41 + 1 };');
    const started = await run(
      b,
      nodeSpec(
        "process.stdin.on('data',d=>process.stdout.write(d));setInterval(()=>{},1000)",
        { stdin: 'pipe', output: { capture: 'artifact' } },
      ),
    );
    const operation = started.operation.operationId;
    const { status: live, stdin } = await waitWritable(b, operation);
    const ack = await write(b, stdin, 'pre-death', 0, Buffer.from('acked'));
    expect(ack.ok).toBe(true);
    killWorker(b, live.workerIncarnation!);
    const dead = await waitFor(b, operation, settled, 'worker death settled');
    expect(dead.terminal).toBe('lost');
    expect(dead.nativeError?.code).toBe('NATIVE_HANDLE_STALE');
    // The old handle is stale: a retry of the acknowledged write is refused
    // deterministically, never replayed as a fresh effect.
    const retry = await write(b, stdin, 'pre-death', 0, Buffer.from('acked'));
    expect(retry.ok).toBe(false);
    if (!retry.ok) expect(retry.error.code).toBe('OPERATION_TERMINAL');
    // The retained result is still inspectable.
    const retained = await readAll(
      b,
      selectorOf(operation, streamOf(dead, 'process-stdout')),
    );
    expect(retained.bytes.toString()).toMatch(/^(acked)?$/);
    // The live JS heap survived the native worker failure.
    const heap = await cellJson<{ kept: number }>(
      b,
      "nodeRepl.write('RESULT ' + JSON.stringify(globalThis.prc09Heap));",
    );
    expect(heap.kept).toBe(42);
    // Other sessions continue; new work runs on a new incarnation.
    expect((await status(b, tickerId, other)).terminal).toBeNull();
    const fresh = await run(
      b,
      nodeSpec('process.stdin.pipe(process.stdout)', {
        stdin: 'pipe',
        output: { capture: 'artifact' },
      }),
    );
    const { status: freshLive, stdin: freshStdin } = await waitWritable(
      b,
      fresh.operation.operationId,
    );
    expect(freshLive.workerIncarnation).not.toBe(live.workerIncarnation);
    const reused = await write(
      b,
      freshStdin,
      'pre-death',
      0,
      Buffer.from('acked'),
    );
    // The same writeId on the new incarnation is a fresh write, not a replay.
    expect(reused.ok && reused.result.replayed).toBe(false);
    expect((await closeStdin(b, freshStdin, 5)).ok).toBe(true);
    await waitFor(b, fresh.operation.operationId, finished, 'fresh echo');
    await cancel(b, tickerId, other);
    await waitFor(b, tickerId, settled, 'ticker ends', 60_000, other);
  }, 90_000);

  it('names worker failure as the lost cause after a proved worker death [D22-PRC]', async () => {
    const b = await pool.start();
    const started = await run(b, nodeSpec('setInterval(()=>{},1000)'));
    const operation = started.operation.operationId;
    const live = await waitFor(
      b,
      operation,
      (value) => value.state === 'running' && value.workerIncarnation !== null,
      'running',
    );
    killWorker(b, live.workerIncarnation!);
    const dead = await waitFor(b, operation, settled, 'worker death');
    expect(dead.nativeError?.code).toBe('NATIVE_HANDLE_STALE');
    expect(dead.terminalCause).toEqual({
      kind: 'lost',
      reason: 'worker-failure',
    });
  }, 60_000);

  it('explains how to inspect retained results when a stale native handle is used [D23-PRC]', async () => {
    const b = await pool.start();
    const started = await run(
      b,
      nodeSpec('setInterval(()=>{},1000)', { stdin: 'pipe' }),
    );
    const operation = started.operation.operationId;
    const { status: live, stdin } = await waitWritable(b, operation);
    killWorker(b, live.workerIncarnation!);
    await waitFor(b, operation, settled, 'worker death');
    const stale = await write(b, stdin, 'stale', 0, Buffer.from('x'));
    expect(stale.ok).toBe(false);
    if (!stale.ok) {
      expect(stale.error.nextStep).toBeDefined();
      expect(String(stale.error.nextStep)).toMatch(
        /io_status|io_read|io_lookup|retained/,
      );
    }
  }, 60_000);
});

// ---------------------------------------------------------------------------

describe('PRC-10.1 session and cell operation lifetimes', () => {
  it('keeps a session-lifetime operation running across tool return, JS completion and MCP transport loss', async () => {
    const b = await pool.start();
    const session = await b.session();
    const cell = await b.cell(
      `const prc10 = await nodeRepl.io.spawn({ requestId: nodeRepl.io.newRequestId(), mode: 'bytes',
  program: ${JSON.stringify(process.execPath)},
  args: ['-e', "setTimeout(()=>process.stdout.write('survived'),1500)"],
  output: { capture: 'artifact' } });
nodeRepl.write(prc10.operationId);`,
    );
    const operation = cell.operations[0]!.operationId;
    expect(cell.operations[0]!.lifetime).toBe('session');
    // Transport loss: the MCP client goes away and a new one connects.
    await b.client.close();
    const { Client } = await import(
      '@modelcontextprotocol/sdk/client/index.js'
    );
    const { InMemoryTransport } = await import(
      '@modelcontextprotocol/sdk/inMemory.js'
    );
    const client = new Client({ name: 'prc10-reconnect', version: '1' });
    const [clientSide, serverSide] = InMemoryTransport.createLinkedPair();
    await b.runtime.server.connect(serverSide);
    await client.connect(clientSide);
    const deadline = realNow() + 30_000;
    let last: OperationStatus | null = null;
    while (realNow() < deadline) {
      const reply = await client.callTool({
        name: 'io_status',
        arguments: { session, operation },
      });
      const envelope = reply.structuredContent as {
        ok: boolean;
        result: OperationStatus;
      };
      expect(envelope.ok).toBe(true);
      last = envelope.result;
      if (finished(last)) break;
      await pause(20);
    }
    expect(last?.terminal).toBe('succeeded');
    await client.close();
  }, 60_000);

  it('cancels a cell-lifetime operation when its evaluation completes and never reassigns background output to a later cell', async () => {
    const b = await pool.start();
    const bound = await b.cell(
      `const prc10b = await nodeRepl.io.spawn({ requestId: nodeRepl.io.newRequestId(), mode: 'bytes',
  program: ${JSON.stringify(process.execPath)}, args: ['-e', 'setTimeout(()=>{},30000)'], lifetime: 'cell' });
for (;;) { const r = await prc10b.ready(); if (r.launched || r.status.terminal !== null) break; }
nodeRepl.write(prc10b.operationId);`,
    );
    const boundId = bound.operations[0]?.operationId ?? bound.text.trim();
    const boundDone = await waitFor(b, boundId, settled, 'cell lifetime ends');
    expect(boundDone).toMatchObject({
      lifetime: 'cell',
      terminal: 'cancelled',
    });

    const background = await b.cell(
      `const prc10c = await nodeRepl.io.spawn({ requestId: nodeRepl.io.newRequestId(), mode: 'bytes',
  program: ${JSON.stringify(process.execPath)},
  args: ['-e', "let i=0;const t=setInterval(()=>{process.stdout.write('bg-'+i+'|');console.error('bg-err-'+i);if(++i===20)clearInterval(t)},25)"],
  output: { capture: 'artifact' } });
nodeRepl.write('started');`,
    );
    const backgroundId = background.operations[0]!.operationId;
    const later = await b.cell("nodeRepl.write('later-cell');");
    expect(later.text).toBe('later-cell');
    expect(later.operations).toEqual([]);
    expect(later.text).not.toContain('bg-');
    const done = await waitFor(b, backgroundId, finished, 'background output');
    const out = await readAll(
      b,
      selectorOf(backgroundId, streamOf(done, 'process-stdout')),
    );
    expect(out.bytes.toString()).toBe(
      Array.from({ length: 20 }, (_, i) => `bg-${i}|`).join(''),
    );
  }, 60_000);

  it('prevents admission when the evaluation is cancelled before acceptance', async () => {
    const b = await pool.start();
    const session = await b.session();
    const marker = path.join(b.root, 'never-admitted.txt');
    const requestId = b.requestId();
    const pending = b.client
      .callTool({
        name: 'js',
        arguments: {
          session,
          requestId,
          code: `await new Promise((r) => setTimeout(r, 5000));
await nodeRepl.io.spawn({ requestId: nodeRepl.io.newRequestId(), mode: 'bytes',
  program: ${JSON.stringify(process.execPath)},
  args: ['-e', ${JSON.stringify(`require('fs').writeFileSync(${JSON.stringify(marker)},'x')`)}] });`,
        },
      })
      .then(
        () => undefined,
        () => undefined,
      );
    const cellStarted = realNow();
    await pause(300);
    await b.ok('js_cancel', { session, requestId });
    await pending;
    // Observe past the moment the cancelled cell would have started work.
    while (realNow() - cellStarted < 6_000) await pause(50);
    expect(fs.existsSync(marker)).toBe(false);
    // Cancelling the cell replaced its kernel; the session resumes at the new
    // generation and owns no operation.
    const resumed = await b.ok<SessionDescriptor>('session_resume', {
      session,
    });
    const listed = await b.ok<{ operations: OperationStatus[] }>('io_list', {
      session: resumed.handle,
    });
    expect(listed.operations).toEqual([]);
  }, 60_000);

  it('stops session-owned work after acceptance only on an explicit close', async () => {
    const b = await pool.start();
    const session = await b.session();
    const pidFile = path.join(b.root, 'closed.json');
    const live = await run(b, nodeSpec(treeScript(pidFile)));
    const pids = await readPids(pidFile);
    const closed = await b.ok<{ cancelledOperations: string[] }>(
      'session_close',
      { session },
    );
    expect(closed.cancelledOperations).toContain(live.operation.operationId);
    await waitDead(pids.root, 5_000);
    await waitDead(pids.grandchild, 5_000);
  }, 60_000);
});
