/**
 * Unix worker death and re-adoption. The POSIX mirror of the H4b Windows test:
 * one real provisioned worker is killed through its host-owned token, its live
 * operation settles without a guessed exit, release facts stay structured, and a
 * fresh launch is served by a newly adopted incarnation with a greater epoch.
 *
 * This suite never skips. Without a provisioned bundle it throws; with one it
 * still fails until the loader's qualified-target gate is opened, because the
 * loader refuses Unix artifacts by design until real host evidence exists.
 * See docs/host-qualification.md.
 */
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';

import { expect, it } from 'vitest';

import { createDefaultLimits } from './io/limits.js';
import { loadOwnershipBootstrap } from './io/native-ownership.js';
import { NativeProcessBackend } from './io/native-process-backend.js';
import type { ProcessExitFact } from './io/process-contract.js';
import type { OperationError, Owner } from './io/types.js';

const nativeRoot = process.env['NATIVE_IO_DEVELOPMENT_ROOT'];
if (nativeRoot === undefined) {
  throw new Error(
    'NATIVE_IO_DEVELOPMENT_ROOT is required; provision the Unix bundle and export it. This suite never skips.',
  );
}

const owner: Owner = {
  hostId: 'h4b-host',
  brokerInstance: 'h4b-broker',
  sessionId: 's-h4b-worker-death-posix',
  generation: 1,
};

interface BackendInternals {
  workerToken: string | null;
  workerIncarnation: string | null;
  epoch: number;
}

async function waitUntil(
  predicate: () => boolean,
  timeoutMs = 20_000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error('waitUntil deadline');
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
}

/** Whether no process is left in the group `pgid` (signal 0 sends nothing). */
function groupGone(pgid: number): boolean {
  try {
    process.kill(-pgid, 0);
    return false;
  } catch (error) {
    return (error as NodeJS.ErrnoException).code === 'ESRCH';
  }
}

function config(argv: string[]) {
  return {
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
}

it('settles a live owned worker on Unix and re-adopts with a greater epoch', async () => {
  const loaded = loadOwnershipBootstrap({ root: nativeRoot });
  if (!loaded.available) throw new Error(loaded.reason);
  const bootstrap = loaded.bootstrap;
  const byte = new NativeProcessBackend({ owner, bootstrap });
  const internals = byte as unknown as BackendInternals;
  const claim = byte.claim(
    owner,
    'op-h4b-death',
    'req-h4b-death',
    new AbortController().signal,
  );
  // The operation records its own pid, which leads its process group, so the
  // test can check afterwards that the revoke left nothing of it running.
  const scratch = mkdtempSync(path.join(tmpdir(), 'h4b-death-'));
  const pidFile = path.join(scratch, 'pid');
  const firstConfig = config([
    '-e',
    `require('fs').writeFileSync(${JSON.stringify(pidFile)}, String(process.pid)); setInterval(() => {}, 1000)`,
  ]);
  const streams = await byte.allocateStreams(claim, firstConfig);
  const failures: OperationError[] = [];
  const exits: ProcessExitFact[] = [];
  await byte.spawn({
    claim,
    config: firstConfig,
    streams,
    input: { maxWriteBytes: 65_536, highWaterMark: 65_536, overshoot: 0 },
    deadlineNativeMs: byte.clock().nowMs() + 30_000,
    onOutput: async () => ({ acceptedBytes: 0, error: null }),
    onProducerEnd: () => undefined,
    onExit: (fact) => exits.push(fact),
    onDeadline: () => undefined,
    onCleanup: () => undefined,
    onFailure: (reason) => failures.push(reason),
  });
  await waitUntil(() => internals.workerIncarnation !== null);
  await waitUntil(() => {
    try {
      return readFileSync(pidFile, 'utf8').length > 0;
    } catch {
      return false;
    }
  });
  const operationPid = Number(readFileSync(pidFile, 'utf8'));
  rmSync(scratch, { recursive: true, force: true });
  expect(Number.isInteger(operationPid) && operationPid > 1).toBe(true);
  const firstIncarnation = internals.workerIncarnation;
  const firstEpoch = internals.epoch;
  const token = internals.workerToken;
  expect(token).not.toBeNull();

  // The only kill: revoke the host-owned worker token.
  bootstrap.revoke(token!);

  await waitUntil(() => failures.length > 0 || exits.length > 0);
  expect(exits).toHaveLength(0);
  expect(failures.length).toBeGreaterThan(0);
  for (const failure of failures) {
    expect(['NATIVE_HANDLE_STALE', 'NATIVE_ERROR']).toContain(failure.code);
  }
  const released = await byte.release(claim);
  expect(['process-group', 'cgroup']).toContain(released.scope);
  // No orphan: the surviving bootstrap ended the operation's group after the
  // worker died. Only this test's own operation group is probed, within a
  // bound; it is never signalled here.
  await waitUntil(() => groupGone(operationPid), 5_000).catch(() => undefined);
  expect(groupGone(operationPid)).toBe(true);
  if (released.complete) {
    expect(released.certainty).toBe('proved');
    expect(released.pending).toEqual([]);
  } else {
    expect(released.certainty).toBe('uncertain');
    expect(released.pending.length).toBeGreaterThan(0);
  }

  const second = byte.claim(
    owner,
    'op-h4b-fresh',
    'req-h4b-fresh',
    new AbortController().signal,
  );
  const secondConfig = config(['-e', 'process.exit(0)']);
  const secondStreams = await byte.allocateStreams(second, secondConfig);
  const freshFailures: OperationError[] = [];
  const freshExits: ProcessExitFact[] = [];
  await byte.spawn({
    claim: second,
    config: secondConfig,
    streams: secondStreams,
    input: { maxWriteBytes: 65_536, highWaterMark: 65_536, overshoot: 0 },
    deadlineNativeMs: byte.clock().nowMs() + 30_000,
    onOutput: async () => ({ acceptedBytes: 0, error: null }),
    onProducerEnd: () => undefined,
    onExit: (fact) => freshExits.push(fact),
    onDeadline: () => undefined,
    onCleanup: () => undefined,
    onFailure: (reason) => freshFailures.push(reason),
  });
  await waitUntil(() => freshExits.length > 0 || freshFailures.length > 0);
  expect(freshFailures).toEqual([]);
  expect(freshExits).toHaveLength(1);
  expect(freshExits[0]?.exitCode).toBe(0);
  expect(internals.workerIncarnation).not.toBe(firstIncarnation);
  expect(internals.epoch).toBeGreaterThan(firstEpoch);
  expect(await byte.release(second)).toMatchObject({
    complete: true,
    certainty: 'proved',
  });
});
