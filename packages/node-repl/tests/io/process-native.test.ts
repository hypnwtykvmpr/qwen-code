/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * ACCEPTANCE PRC parts that need a process boundary the first pass did not
 * have: abrupt death of a broker process this test owns, and the replacement
 * broker's adoption count.
 *
 * The broker runs in `fixtures/prc/broker-host.ts`, a child process started
 * hidden and stopped only through its own handle. Liveness of managed
 * children is observed with a signal-0 probe on the PIDs they reported.
 */

import { spawn, type ChildProcess } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterEach, describe, expect, it } from 'vitest';

import { startCapBroker, type CapBroker } from './fixtures/cap/harness.js';
import {
  cancel,
  finished,
  nodeSpec,
  run,
  settled,
  waitFor,
} from './fixtures/byt/harness.js';
import { workerFixturePath } from '../../src/test-support/native-fixtures.js';
import type { DiagnosticBundle, OperationStatus } from '../../src/io/types.js';

const here = path.dirname(fileURLToPath(import.meta.url));
const packageRoot = path.resolve(here, '..', '..');
const brokerHost = path.join(here, 'fixtures', 'prc', 'broker-host.ts');

const owned: ChildProcess[] = [];
const brokers: CapBroker[] = [];
const roots: string[] = [];

interface Descendant {
  readonly pid: number;
  readonly createdAt: number;
  readonly imageName: string;
}

/**
 * Descendants of a killed broker that were still alive. Each is stopped only
 * after process_tree confirms the same PID still has the recorded creation
 * time, so a reused PID is never touched.
 */
const leftovers: Descendant[] = [];

afterEach(async () => {
  if (leftovers.length > 0) {
    const checker = await startCapBroker();
    try {
      for (const node of leftovers.splice(0)) {
        const reply = await checker.call<{ nodes: Array<{ pid: number }> }>(
          'process_tree',
          { rootPid: node.pid, rootCreatedAt: node.createdAt, maxNodes: 1 },
        );
        if (
          reply.ok &&
          reply.result.nodes.some((item) => item.pid === node.pid)
        )
          process.kill(node.pid);
      }
    } finally {
      await checker.close();
    }
  }
  for (const broker of brokers.splice(0)) await broker.close();
  for (const child of owned.splice(0))
    if (child.exitCode === null && child.signalCode === null) child.kill();
  for (const root of roots.splice(0))
    fs.rmSync(root, {
      recursive: true,
      force: true,
      maxRetries: 5,
      retryDelay: 100,
    });
});

function alive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return (error as NodeJS.ErrnoException).code === 'EPERM';
  }
}

async function until(
  predicate: () => boolean,
  label: string,
  timeoutMs: number,
): Promise<number> {
  const begun = performance.now();
  while (!predicate()) {
    if (performance.now() - begun > timeoutMs)
      throw new Error(`${label} not reached within ${timeoutMs} ms`);
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  return performance.now() - begun;
}

function startOwned(args: string[]): ChildProcess {
  const child = spawn(process.execPath, args, {
    cwd: packageRoot,
    env: process.env,
    stdio: ['ignore', 'pipe', 'pipe'],
    windowsHide: true,
  });
  owned.push(child);
  return child;
}

async function readyLine(child: ChildProcess): Promise<{
  requestId: string;
  operationId: string;
  descendants: Descendant[];
  state?: string;
}> {
  let stdout = '';
  let stderr = '';
  child.stdout?.on('data', (chunk: Buffer) => {
    stdout += chunk.toString('utf8');
  });
  child.stderr?.on('data', (chunk: Buffer) => {
    stderr += chunk.toString('utf8');
  });
  await until(
    () => stdout.includes('\n') || child.exitCode !== null,
    'broker host ready line',
    90_000,
  );
  if (!stdout.includes('\n'))
    throw new Error(`the broker host exited early: ${stderr.slice(-2000)}`);
  return JSON.parse(stdout.split('\n')[0]!) as {
    requestId: string;
    operationId: string;
    descendants: Descendant[];
    state?: string;
  };
}

// ---------------------------------------------------------------------------

describe('PRC-03.1 abrupt broker death and replacement adoption', () => {
  it('cleans owned work within five seconds after the broker process is killed, spares a sentinel and adopts nothing', async () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), 'io-prc-native-'));
    roots.push(root);
    const pidFile = path.join(root, 'tree.json');
    const sentinel = startOwned(['-e', 'setTimeout(()=>{},120000)']);
    const host = startOwned(['--import', 'tsx', brokerHost, root, pidFile]);
    const ready = await readyLine(host);
    await until(() => fs.existsSync(pidFile), 'tree PID file', 30_000);
    let pids: { root: number; grandchild: number } | null = null;
    await until(
      () => {
        try {
          pids = JSON.parse(fs.readFileSync(pidFile, 'utf8')) as {
            root: number;
            grandchild: number;
          };
          return true;
        } catch {
          return false;
        }
      },
      'tree PIDs',
      10_000,
    );
    const tree = pids as unknown as { root: number; grandchild: number };
    expect(alive(tree.root)).toBe(true);
    expect(alive(tree.grandchild)).toBe(true);

    // Abrupt broker death: the owned broker process is terminated outright.
    const killedAt = performance.now();
    expect(host.kill()).toBe(true);
    await until(() => !alive(tree.root), 'root cleanup', 5_000);
    await until(() => !alive(tree.grandchild), 'grandchild cleanup', 5_000);
    const cleanupMs = performance.now() - killedAt;
    expect(cleanupMs).toBeLessThanOrEqual(5_000);
    expect(alive(sentinel.pid!)).toBe(true);
    // Nothing the dead broker started outlives it: its workers, its session
    // kernel and the managed tree are all gone.
    expect(ready.descendants.length).toBeGreaterThanOrEqual(3);
    const survivors = async (): Promise<Descendant[]> =>
      ready.descendants.filter((node) => alive(node.pid));
    const settleDeadline = performance.now() + 10_000;
    let left = await survivors();
    while (left.length > 0 && performance.now() < settleDeadline) {
      await new Promise((resolve) => setTimeout(resolve, 50));
      left = await survivors();
    }
    leftovers.push(...left);
    expect(left.map((node) => node.imageName)).toEqual([]);

    // A replacement broker on the same installation never adopts the old
    // worker or its operation: the record is lost, and no worker is live.
    const replacement = await startCapBroker({
      root,
      stateDirectory: path.join(root, 'state'),
    });
    brokers.push(replacement);
    let lookup: { lookupKind: string; operation?: OperationStatus } | null =
      null;
    for (let attempt = 0; attempt < 200 && lookup === null; attempt += 1) {
      const reply = await replacement.call<{
        lookupKind: string;
        operation?: OperationStatus;
      }>('io_lookup', { requestId: ready.requestId });
      if (reply.ok) lookup = reply.result;
      else if (reply.error.retryable !== true)
        throw new Error(`io_lookup: ${reply.error.code}`);
      else await new Promise((resolve) => setTimeout(resolve, 25));
    }
    expect(lookup?.lookupKind).toBe('operation');
    expect(lookup?.operation?.operationId).toBe(ready.operationId);
    expect(lookup?.operation?.terminal).toBe('lost');
    expect(lookup?.operation?.terminalCause).toEqual({
      kind: 'lost',
      reason: 'broker-restart',
    });
    const bundle = await replacement.ok<DiagnosticBundle>('io_diagnose');
    // Adoption count = 0: the replacement owns no worker incarnation.
    expect(bundle.native.workerIncarnation).toBeNull();
    expect(bundle.coverage?.workers.total ?? 0).toBe(0);
  }, 180_000);
});

// ---------------------------------------------------------------------------

describe('PRC-10.1 a pre-start broker crash with an uncertain launch becomes lost and is never redispatched', () => {
  /** Crashes an owned broker right after a 1 ms start and reopens its state. */
  async function preStartCrash(mode: 'pre-start' | 'pre-start-durable') {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), 'io-prc-prestart-'));
    roots.push(root);
    const marker = path.join(root, 'launches.log');
    const launches = (): number =>
      fs.existsSync(marker) ? fs.statSync(marker).size : 0;
    const host = startOwned([
      '--import',
      'tsx',
      brokerHost,
      root,
      marker,
      mode,
    ]);
    const ready = await readyLine(host);
    await until(
      () => host.exitCode !== null || host.signalCode !== null,
      'broker host exit',
      30_000,
    );
    const atCrash = launches();
    const replacement = await startCapBroker({
      root,
      stateDirectory: path.join(root, 'state'),
    });
    brokers.push(replacement);
    let lookup: { lookupKind: string; operation?: OperationStatus } | null =
      null;
    for (let attempt = 0; attempt < 200 && lookup === null; attempt += 1) {
      const reply = await replacement.call<{
        lookupKind: string;
        operation?: OperationStatus;
      }>('io_lookup', { requestId: ready.requestId });
      if (reply.ok) lookup = reply.result;
      else if (reply.error.retryable !== true)
        throw new Error(`io_lookup: ${reply.error.code}`);
      else await new Promise((resolve) => setTimeout(resolve, 25));
    }
    return { marker, launches, ready, atCrash, replacement, lookup };
  }

  it('records a durably admitted operation as lost after the crash and never launches it again, even on an identical retry', async () => {
    const crash = await preStartCrash('pre-start-durable');
    expect(crash.atCrash).toBeLessThanOrEqual(1);
    expect(crash.lookup?.lookupKind).toBe('operation');
    expect(crash.lookup?.operation?.operationId).toBe(crash.ready.operationId);
    expect(crash.lookup?.operation?.terminal).toBe('lost');
    expect(crash.lookup?.operation?.terminalCause).toEqual({
      kind: 'lost',
      reason: 'broker-restart',
    });
    // An identical retry under the same request ID never starts the work.
    const retry = await crash.replacement.call<{
      operation: { operationId: string };
    }>('io_run', {
      session: await crash.replacement.session(),
      requestId: crash.ready.requestId,
      spec: {
        kind: 'spawn',
        program: process.execPath,
        mode: 'bytes',
        args: [
          '-e',
          `require('fs').appendFileSync(${JSON.stringify(crash.marker)},'x');setTimeout(()=>{},120000)`,
        ],
      },
      waitMs: 200,
    });
    if (retry.ok)
      expect(retry.result.operation.operationId).toBe(crash.ready.operationId);
    // Resend count = 0 over an observation window after the restart.
    const windowEnd = performance.now() + 2_000;
    while (performance.now() < windowEnd) {
      expect(crash.launches()).toBe(crash.atCrash);
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
    const listed = await crash.replacement.ok<{
      operations: OperationStatus[];
    }>('io_list', { session: await crash.replacement.session() });
    expect(
      listed.operations.filter((entry) => entry.terminal === null),
    ).toEqual([]);
  }, 180_000);

  it('keeps the queued handle io_run already returned durable across the crash, so it resolves as lost', async () => {
    const crash = await preStartCrash('pre-start');
    expect(crash.ready.state).toBe('queued');
    expect(crash.atCrash).toBe(0);
    expect(crash.lookup?.lookupKind).toBe('operation');
    expect(crash.lookup?.operation?.terminal).toBe('lost');
  }, 180_000);
});

// ---------------------------------------------------------------------------

const ISO = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/;

async function nativeBroker(): Promise<CapBroker> {
  const broker = await startCapBroker();
  brokers.push(broker);
  return broker;
}

describe('PRC-08.1 separate exit, tree and EOF milestones from real runs', () => {
  it('records process exit, tree exit and per-stream EOF as distinct observed instants', async () => {
    const b = await nativeBroker();
    const begun = Date.now();
    const started = await run(
      b,
      nodeSpec("process.stdout.write('out');process.stderr.write('err')", {
        output: { capture: 'artifact' },
      }),
    );
    const done = await waitFor(
      b,
      started.operation.operationId,
      (value) =>
        finished(value) &&
        value.milestones.processExitAt !== null &&
        value.milestones.treeExitAt !== null,
      'milestone run with every milestone observed',
    );
    const ended = Date.now();
    expect(done.terminal).toBe('succeeded');
    const { processExitAt, treeExitAt, outputEofAt } = done.milestones;
    for (const instant of [
      processExitAt,
      treeExitAt,
      outputEofAt.stdout,
      outputEofAt.stderr,
    ]) {
      expect(instant).toMatch(ISO);
      const at = Date.parse(instant!);
      expect(at).toBeGreaterThanOrEqual(begun - 1_000);
      expect(at).toBeLessThanOrEqual(ended + 1_000);
    }
    // The owned scope is observed empty only after the root exited.
    expect(Date.parse(treeExitAt!)).toBeGreaterThanOrEqual(
      Date.parse(processExitAt!) - 50,
    );
  }, 60_000);

  it('reports output EOF while the process still runs, before any exit or tree milestone', async () => {
    const b = await nativeBroker();
    const started = await run(b, {
      kind: 'spawn',
      program: workerFixturePath(),
      mode: 'bytes',
      args: ['consumer-eof-idle', '1', '1024'],
      output: { capture: 'artifact' },
    });
    const operation = started.operation.operationId;
    const eof = await waitFor(
      b,
      operation,
      (value) => value.milestones.outputEofAt.stdout !== null,
      'stdout EOF milestone',
    );
    // EOF does not imply exit.
    expect(eof.terminal).toBeNull();
    expect(eof.milestones.processExitAt).toBeNull();
    expect(eof.milestones.treeExitAt).toBeNull();
    await cancel(b, operation);
    const done = await waitFor(b, operation, settled, 'cancelled owner');
    expect(done.terminal).toBe('cancelled');
    expect(done.milestones.treeExitAt).toMatch(ISO);
    // The stdout EOF instant is kept, never rewritten by the later teardown.
    expect(done.milestones.outputEofAt.stdout).toBe(
      eof.milestones.outputEofAt.stdout,
    );
  }, 60_000);
});

describe('PRC-05.1 cleanup predicate breakdown from real runs', () => {
  it('reports every cleanupComplete predicate satisfied for a cleanly exited operation', async () => {
    const b = await nativeBroker();
    const started = await run(b, nodeSpec("process.stdout.write('done')"));
    const done = await waitFor(
      b,
      started.operation.operationId,
      finished,
      'clean exit',
    );
    expect(done.cleanupComplete).toBe(true);
    expect(done.cleanupPredicates).toEqual({
      termination: expect.stringMatching(/^(not-requested|observed)$/),
      ownedScope: 'empty',
      pendingIo: 'none',
      finalization: 'complete',
    });
  }, 60_000);

  it('records a requested termination for a cancelled operation and proves each predicate before cleanupComplete', async () => {
    const b = await nativeBroker();
    const started = await run(b, nodeSpec('setInterval(()=>{},1000)'));
    const operation = started.operation.operationId;
    await waitFor(
      b,
      operation,
      (value) => value.state === 'running',
      'running',
    );
    await cancel(b, operation);
    const done = await waitFor(b, operation, settled, 'cancelled');
    expect(done.terminal).toBe('cancelled');
    expect(done.cleanupPredicates).toMatchObject({
      termination: expect.stringMatching(/^(requested|observed)$/),
      ownedScope: 'empty',
      pendingIo: 'none',
      finalization: 'complete',
    });
  }, 60_000);

  it('proves cleanup for a launch that fails before dispatch, releasing its reservation once', async () => {
    const b = await nativeBroker();
    const session = await b.session();
    const activeBefore =
      (await b.ok<DiagnosticBundle>('io_diagnose')).capacity.dimensions.find(
        (row) => row.name === 'operations.activeGlobal',
      )?.used ?? 0;
    // A program that cannot be resolved fails the launch after admission, so
    // the release path owns a reservation that never dispatched.
    const reply = await b.call<{ operation: { operationId: string } }>(
      'io_run',
      {
        session,
        requestId: b.requestId(),
        spec: {
          kind: 'spawn',
          program: path.join(b.root, 'missing-program.exe'),
          mode: 'bytes',
          args: [],
        },
        waitMs: 500,
      },
    );
    if (!reply.ok) {
      // A pre-dispatch refusal admits nothing, so there is nothing to release.
      expect(reply.error.code).toMatch(/PROGRAM_NOT_FOUND|FILE_NOT_FOUND/);
      return;
    }
    const done = await waitFor(
      b,
      reply.result.operation.operationId,
      settled,
      'launch failure',
    );
    expect(done.terminal).toBe('failed');
    expect(done.terminalCause?.kind).toBe('launch-failure');
    // Launch-in-flight cleanup is part of cleanupComplete: the scope is proved
    // empty and the reservation returns exactly once.
    expect(done.cleanupComplete).toBe(true);
    expect(done.cleanupPredicates).toMatchObject({
      ownedScope: 'empty',
      pendingIo: 'none',
      finalization: 'complete',
    });
    expect(
      (await b.ok<DiagnosticBundle>('io_diagnose')).capacity.dimensions.find(
        (row) => row.name === 'operations.activeGlobal',
      )?.used ?? 0,
    ).toBe(activeBefore);
  }, 60_000);

  it('reports a real handle count for the owning kernel', async () => {
    const b = await nativeBroker();
    const session = await b.session();
    await b.cell("nodeRepl.write('warm');");
    const described = await b.ok<{
      usage: { openHandles: number | null };
    }>('session_resume', { session });
    const open = described.usage.openHandles;
    if (open !== null) {
      expect(Number.isSafeInteger(open)).toBe(true);
      expect(open).toBeGreaterThan(0);
    }
    // The Windows addon proves the count; a platform whose addon has no owned
    // observation reports null rather than a fabricated number.
    if (process.platform === 'win32') expect(open).not.toBeNull();
  }, 60_000);
});
