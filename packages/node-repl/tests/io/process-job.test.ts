/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * ACCEPTANCE PRC-02.1 Windows creation-time Job ownership.
 *
 * Every case runs the published worker test fixture as a managed child of the
 * real broker and its provisioned native worker.
 *
 * - `job-probe` reports the managed child's own Job facts: `IsProcessInJob`,
 *   the kill-on-close flag of its immediate Job, a Job-handle census of itself
 *   and of its launching worker, and a nested-Job transcript for a grandchild
 *   it launches into a Job of its own.
 * - `job-launch` launches the fixture's `child` mode through `spawn_in_job`
 *   inside the managed child. The fixture alone is compiled with the test-only
 *   creation-boundary fault seam (ownership-core `job-fault-injection`), armed
 *   per run through `NODE_REPL_JOB_FAULT`; the launching process then dies
 *   abruptly at the create, assign or resume boundary and names the child it
 *   created, so the case can prove the kill-on-close Job left no orphan while
 *   an unrelated sentinel survives.
 *
 * The suites are registered only on a Windows host, because a skipped case is
 * not an execution; elsewhere the file contributes only the host
 * applicability support test.
 */

import { spawn, type ChildProcess } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import { afterEach, describe, expect, it } from 'vitest';

import {
  BrokerPool,
  cancel,
  finished,
  nodeSpec,
  pause,
  readAll,
  realNow,
  run,
  selectorOf,
  settled,
  streamOf,
  waitFor,
} from './fixtures/byt/harness.js';
import { workerFixturePath } from '../../src/test-support/native-fixtures.js';
import type { CapBroker } from './fixtures/cap/harness.js';
import { loadOwnershipBootstrap } from '../../src/io/native-ownership.js';
import type { OperationStatus, SessionDescriptor } from '../../src/io/types.js';

const windows = process.platform === 'win32';
const FAULT_EXIT_CODE = 197;

const pool = new BrokerPool();
const sentinels: ChildProcess[] = [];

afterEach(async () => {
  await pool.closeAll();
  for (const sentinel of sentinels.splice(0)) sentinel.kill();
});

function alive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return (error as NodeJS.ErrnoException).code === 'EPERM';
  }
}

async function waitDead(pid: number, timeoutMs: number): Promise<void> {
  const begun = performance.now();
  while (alive(pid)) {
    if (performance.now() - begun > timeoutMs)
      throw new Error(`process ${pid} still alive after ${timeoutMs} ms`);
    await pause(20);
  }
}

/** An unrelated process outside every managed Job; it must survive. */
function startSentinel(): ChildProcess {
  const child = spawn(workerFixturePath(), ['sentinel'], {
    stdio: 'ignore',
    windowsHide: true,
  });
  sentinels.push(child);
  return child;
}

/** Runs one fixture mode that exits zero and returns its stdout JSON. */
async function fixture<T>(
  b: CapBroker,
  args: string[],
): Promise<{ done: OperationStatus; report: T }> {
  const started = await run(b, {
    kind: 'spawn',
    program: workerFixturePath(),
    mode: 'bytes',
    args,
    output: { capture: 'artifact' },
  });
  const operation = started.operation.operationId;
  const done = await waitFor(b, operation, finished, `${args[0]} finished`);
  const stdout = await readAll(
    b,
    selectorOf(operation, streamOf(done, 'process-stdout')),
  );
  const lines = stdout.bytes.toString('utf8').trim().split('\n');
  expect(lines).toHaveLength(1);
  return { done, report: JSON.parse(lines[0]!) as T };
}

/**
 * Runs `job-launch` armed at one boundary. The launcher dies abruptly with a
 * nonzero exit, so the case reads the hook's report file rather than the
 * captured stdout: output completion of an abrupt nonzero exit is a separate
 * broker fact this clause does not judge.
 */
async function faultRun(
  b: CapBroker,
  point: 'create' | 'assign' | 'resume',
): Promise<{ done: OperationStatus; report: JobLaunch }> {
  const reportPath = path.join(b.root, `job-fault-${point}.json`);
  const started = await run(b, {
    kind: 'spawn',
    program: workerFixturePath(),
    mode: 'bytes',
    args: ['job-launch'],
    env: { NODE_REPL_JOB_FAULT: point, NODE_REPL_JOB_FAULT_REPORT: reportPath },
    output: { capture: 'artifact' },
  });
  const operation = started.operation.operationId;
  const done = await waitFor(b, operation, settled, `job-launch ${point}`);
  const lines = fs.readFileSync(reportPath, 'utf8').trim().split('\n');
  expect(lines).toHaveLength(1);
  return { done, report: JSON.parse(lines[0]!) as JobLaunch };
}

interface JobProbe {
  pid: number;
  isProcessInJob: boolean;
  immediateJob: { limitFlags: number; killOnJobClose: boolean };
  nested: {
    grandchildPid: number;
    selfInNewJob: boolean;
    grandchildInNewJob: boolean;
    newJobActiveProcesses: number;
    immediateActiveBefore: number;
    immediateActiveDuring: number;
    newJobEmptied: boolean;
    immediateActiveAfter: number;
  };
  jobHandles:
    | {
        determined: true;
        ownJobHandles: number;
        ownInheritableJobHandles: number;
        parentPid: number;
        parentJobHandles: number;
        parentInheritableJobHandles: number;
      }
    | { determined: false; reason: string };
}

interface JobLaunch {
  jobFault: 'create' | 'assign' | 'resume' | null;
  childPid: number | null;
}

describe('Windows job ownership host applicability', () => {
  it('registers the Job ownership suites only on a Windows host', () => {
    if (windows) {
      expect(process.platform).toBe('win32');
    } else {
      expect(['linux', 'darwin']).toContain(process.platform);
    }
    if (!windows) expect(['linux', 'darwin']).toContain(process.platform);
  });
});

if (windows) {
  describe('PRC-02.1 Windows creation-time Job ownership', () => {
    it('places a managed child in a kill-on-close Job at creation and hands it no Job handle', async () => {
      const b = await pool.start();
      const { done, report } = await fixture<JobProbe>(b, ['job-probe']);
      expect(done.terminal).toBe('succeeded');
      expect(report.isProcessInJob).toBe(true);
      expect(report.immediateJob.killOnJobClose).toBe(true);
      expect(report.jobHandles).toMatchObject({
        determined: true,
        ownJobHandles: 0,
        ownInheritableJobHandles: 0,
      });
    }, 120_000);

    it('keeps every Job handle of the launching worker non-inheritable', async () => {
      const b = await pool.start();
      const { report } = await fixture<JobProbe>(b, ['job-probe']);
      const handles = report.jobHandles;
      if (!handles.determined)
        throw new Error(`job handle census failed: ${handles.reason}`);
      // The worker holds at least the managed child's own Job handle, which
      // also proves the census looked at the launching worker.
      expect(handles.parentJobHandles).toBeGreaterThanOrEqual(1);
      expect(handles.parentInheritableJobHandles).toBe(0);
    }, 120_000);

    it('nests a Job created inside a managed child and keeps its grandchild in both Jobs', async () => {
      const b = await pool.start();
      const { report } = await fixture<JobProbe>(b, ['job-probe']);
      const nested = report.nested;
      expect(nested.selfInNewJob).toBe(false);
      expect(nested.grandchildInNewJob).toBe(true);
      expect(nested.newJobActiveProcesses).toBe(1);
      // A parent Job's accounting includes its child Jobs: the grandchild in
      // the new Job is counted by the managed child's own Job too.
      expect(nested.immediateActiveDuring).toBe(
        nested.immediateActiveBefore + 1,
      );
      expect(nested.newJobEmptied).toBe(true);
      expect(nested.immediateActiveAfter).toBe(nested.immediateActiveBefore);
      await waitDead(nested.grandchildPid, 5_000);
    }, 120_000);

    it('completes an unarmed spawn_in_job launch and tears its Job down', async () => {
      const b = await pool.start();
      const { done, report } = await fixture<JobLaunch>(b, ['job-launch']);
      expect(done.terminal).toBe('succeeded');
      expect(report.jobFault).toBeNull();
      expect(report.childPid).toEqual(expect.any(Number));
      await waitDead(report.childPid!, 5_000);
    }, 120_000);

    for (const point of ['create', 'assign', 'resume'] as const) {
      it(`leaves no orphan and spares the sentinel when the launcher dies at the ${point} boundary`, async () => {
        const sentinel = startSentinel();
        const b = await pool.start();
        const { done, report } = await faultRun(b, point);
        expect(report.jobFault).toBe(point);
        expect(done.terminalCause).toMatchObject({
          kind: 'exited',
          exitCode: FAULT_EXIT_CODE,
        });
        expect(done.cleanupComplete).toBe(true);
        if (point === 'create') {
          // Death before CreateProcessW: no child ever existed.
          expect(report.childPid).toBeNull();
        } else {
          // The child existed inside the launcher's kill-on-close Job; the
          // launcher's death closed the only Job handle and ended it.
          expect(report.childPid).toEqual(expect.any(Number));
          await waitDead(report.childPid!, 5_000);
        }
        expect(sentinel.pid).toEqual(expect.any(Number));
        expect(alive(sentinel.pid!)).toBe(true);
      }, 120_000);
    }
  });

  // The identity-checked handle count is a Windows observation for now; the
  // Unix addon answers null, so this case is registered on Windows only.
  describe('PRC-05.1 identity-checked open-handle counts', () => {
    it('reports an open-handle count for the live session kernel', async () => {
      const b = await pool.start();
      await b.cell('1 + 1');
      const listed = await b.ok<{ sessions: SessionDescriptor[] }>(
        'session_list',
        {},
      );
      const open = listed.sessions.filter((entry) => entry.state === 'open');
      expect(open).toHaveLength(1);
      expect(open[0]!.usage.openHandles).toEqual(expect.any(Number));
      expect(open[0]!.usage.openHandles!).toBeGreaterThan(0);
    }, 120_000);

    it('counts the handles of a live managed process only under its exact identity', async () => {
      const loaded = loadOwnershipBootstrap({
        root: process.env['NATIVE_IO_DEVELOPMENT_ROOT']!,
      });
      if (!loaded.available)
        throw new Error(`ownership addon unavailable: ${loaded.reason}`);
      const { processHandleCount, processTreeSnapshot } = loaded.bootstrap;
      if (processHandleCount === undefined || processTreeSnapshot === undefined)
        throw new Error('the addon exports no handle count or snapshot');
      const b = await pool.start();
      const pidFile = path.join(b.root, 'managed.pid');
      const started = await run(
        b,
        nodeSpec(
          `require('fs').writeFileSync(${JSON.stringify(pidFile)},String(process.pid));setTimeout(()=>{},120000);`,
        ),
      );
      const deadline = realNow() + 20_000;
      while (!fs.existsSync(pidFile) && realNow() < deadline) await pause(20);
      const pid = Number(fs.readFileSync(pidFile, 'utf8'));
      const snapshot = JSON.parse(
        processTreeSnapshot(
          JSON.stringify({
            rootPid: pid,
            maxNodes: 1,
            includeImagePath: false,
            includeCommandLine: false,
          }),
        ),
      ) as { ok: boolean; value: { nodes: Array<{ createdAt: number }> } };
      expect(snapshot.ok).toBe(true);
      const createdAt = snapshot.value.nodes[0]!.createdAt;
      const count = processHandleCount({ pid, createdAt });
      expect(count).toEqual(expect.any(Number));
      expect(count!).toBeGreaterThan(0);
      // A different creation time names a different process: no count.
      expect(processHandleCount({ pid, createdAt: createdAt + 1 })).toBeNull();
      const operation = started.operation.operationId;
      await cancel(b, operation);
      await waitFor(b, operation, settled, 'managed process cancelled');
    }, 120_000);
  });
}
