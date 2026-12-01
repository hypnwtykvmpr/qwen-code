/**
 * H4b: one real provisioned-worker death on Windows, driven only through the
 * host-owned worker tokens (never a PID or image-name guess), then re-adoption
 * and fresh work. Announced in the H4b manifest before writing.
 *
 * Each operation owns its own native worker here (the process backend router
 * creates one backend per launch claim), so a byte operation and a terminal are
 * killed as two host-owned workers in the same test.
 */
import { expect, it } from 'vitest';

import { createDefaultLimits } from './io/limits.js';
import { loadOwnershipBootstrap } from './io/native-ownership.js';
import { NativeProcessBackend } from './io/native-process-backend.js';
import type { CleanupFacts, ProcessExitFact } from './io/process-contract.js';
import type { OperationError, Owner } from './io/types.js';

const nativeRoot = process.env['NATIVE_IO_DEVELOPMENT_ROOT'];
if (nativeRoot === undefined) {
  throw new Error(
    'NATIVE_IO_DEVELOPMENT_ROOT is required; the win32 vitest globalSetup must provision it.',
  );
}

const owner: Owner = {
  hostId: 'h4b-host',
  brokerInstance: 'h4b-broker',
  sessionId: 's-h4b-worker-death',
  generation: 1,
};

interface ChannelObservation {
  terminal: boolean;
  exitMerged: boolean;
  cleanup: CleanupFacts;
}

interface BackendInternals {
  workerToken: string | null;
  workerIncarnation: string | null;
  epoch: number;
  operations: ReadonlyMap<string, ChannelObservation>;
  control: { failedNow: boolean } | null;
  data: { failedNow: boolean } | null;
}

interface ExitObservation {
  nativeAt: number;
  exit: ProcessExitFact;
}

function isJobRaceExit(
  { exit, nativeAt }: ExitObservation,
  revokeNativeAt: number,
  allowedCodes: readonly number[],
): boolean {
  return (
    exit.certainty === 'proved' &&
    exit.exitCode !== null &&
    allowedCodes.includes(exit.exitCode) &&
    exit.signal === null &&
    exit.atNativeMs >= revokeNativeAt &&
    exit.atNativeMs <= nativeAt
  );
}

function hasProvedTerminalRecord(
  channel: ChannelObservation | undefined,
): boolean {
  return (
    channel?.terminal === true &&
    channel.cleanup.scope === 'job' &&
    channel.cleanup.complete &&
    channel.cleanup.certainty === 'proved' &&
    channel.cleanup.pending.length === 0
  );
}

function isWorkerLoss(failure: OperationError): boolean {
  return (
    failure.code === 'NATIVE_HANDLE_STALE' || failure.code === 'NATIVE_ERROR'
  );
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

function config(argv: string[]) {
  const systemRoot = process.env['SystemRoot'];
  if (!systemRoot) throw new Error('SystemRoot is required to launch Node.');

  return {
    owner,
    configVersion: 1,
    program: process.execPath,
    argv,
    cwd: process.cwd(),
    env: { SystemRoot: systemRoot },
    stdin: 'closed' as const,
    output: { capture: 'discard' as const },
    limits: createDefaultLimits(),
  };
}

it('settles live owned workers and re-adopts with a greater epoch', async () => {
  const loaded = loadOwnershipBootstrap({ root: nativeRoot });
  if (!loaded.available) throw new Error(loaded.reason);
  const bootstrap = loaded.bootstrap;

  const byte = new NativeProcessBackend({ owner, bootstrap });
  const byteInternals = byte as unknown as BackendInternals;
  const byteClaim = byte.claim(
    owner,
    'op-h4b-death',
    'req-h4b-death',
    new AbortController().signal,
  );
  const byteConfig = config(['-e', 'setInterval(() => {}, 1000)']);
  const byteStreams = await byte.allocateStreams(byteClaim, byteConfig);
  const byteFailureEvents: Array<{ at: number; failure: OperationError }> = [];
  const byteExits: Array<ExitObservation & { at: number }> = [];
  const byteCleanups: Array<{ at: number; evidence: CleanupFacts }> = [];
  const terminalCleanups: Array<{ at: number; evidence: CleanupFacts }> = [];
  await byte.spawn({
    claim: byteClaim,
    config: byteConfig,
    streams: byteStreams,
    input: { maxWriteBytes: 65_536, highWaterMark: 65_536, overshoot: 0 },
    deadlineNativeMs: byte.clock().nowMs() + 30_000,
    onOutput: async (_direction, batch) => ({
      acceptedBytes: batch.bytes.byteLength,
      error: null,
    }),
    onProducerEnd: () => undefined,
    onExit: (exit) =>
      byteExits.push({
        at: performance.now(),
        nativeAt: byte.clock().nowMs(),
        exit,
      }),
    onDeadline: () => undefined,
    onCleanup: (evidence) =>
      byteCleanups.push({ at: performance.now(), evidence }),
    onFailure: (failure) =>
      byteFailureEvents.push({ at: performance.now(), failure }),
  });
  await waitUntil(() => byteInternals.workerIncarnation !== null);
  const firstIncarnation = byteInternals.workerIncarnation;
  const firstEpoch = byteInternals.epoch;
  const byteToken = byteInternals.workerToken;
  expect(byteToken).not.toBeNull();

  const terminal = new NativeProcessBackend({ owner, bootstrap });
  const terminalInternals = terminal as unknown as BackendInternals;
  const terminalClaim = terminal.claim(
    owner,
    'op-h4b-terminal',
    'req-h4b-terminal',
    new AbortController().signal,
  );
  const terminalConfig = {
    ...config(['-e', 'setTimeout(() => {}, 60_000)']),
    terminal: { cols: 80, rows: 24 },
  };
  const terminalStreams = await terminal.allocateTerminalStreams!(
    terminalClaim,
    terminalConfig,
  );
  const terminalFailureEvents: Array<{
    at: number;
    failure: OperationError;
  }> = [];
  const terminalSnapshots: Array<{
    at: number;
    nativeAt: number;
    launch: unknown;
    exit?: ProcessExitFact | null;
    decision?: unknown;
    cleanup?: unknown;
  }> = [];
  await terminal.spawnTerminal!({
    claim: terminalClaim,
    config: terminalConfig,
    streams: terminalStreams,
    input: { maxWriteBytes: 65_536, highWaterMark: 65_536, overshoot: 0 },
    deadlineNativeMs: terminal.clock().nowMs() + 30_000,
    onOutput: async (_direction, batch) => ({
      acceptedBytes: batch.bytes.byteLength,
      error: null,
    }),
    onProducerEnd: () => undefined,
    onInputProgress: () => undefined,
    onExit: () => undefined,
    onDeadline: () => undefined,
    onCleanup: (evidence) =>
      terminalCleanups.push({ at: performance.now(), evidence }),
    onFailure: (failure) =>
      terminalFailureEvents.push({ at: performance.now(), failure }),
    onTerminalSnapshot: (snapshot) => {
      const nativeAt = terminal.clock().nowMs();
      terminalSnapshots.push({ at: performance.now(), nativeAt, ...snapshot });
    },
  });
  const firstTerminalIncarnation = terminalInternals.workerIncarnation;
  const terminalToken = terminalInternals.workerToken;
  expect(terminalToken).not.toBeNull();

  // The only kill: revoke each host-owned worker token.
  const byteRevocationStartedAt = performance.now();
  const byteRevocationNativeStartedAt = byte.clock().nowMs();
  const byteRevokeResult = bootstrap.revoke(byteToken!);
  const byteRevocationFinishedAt = performance.now();
  const terminalRevocationStartedAt = performance.now();
  const terminalRevocationNativeStartedAt = terminal.clock().nowMs();
  const terminalRevokeResult = bootstrap.revoke(terminalToken!);
  const terminalRevocationFinishedAt = performance.now();

  const byteChannel = () => byteInternals.operations.get(byteClaim.operationId);
  const terminalChannel = () =>
    terminalInternals.operations.get(terminalClaim.operationId);
  const byteExitAccepted = (observation: ExitObservation) =>
    isJobRaceExit(observation, byteRevocationNativeStartedAt, [0]);
  const terminalExitAccepted = (
    snapshot: (typeof terminalSnapshots)[number],
  ): boolean =>
    snapshot.exit != null &&
    isJobRaceExit(
      { exit: snapshot.exit, nativeAt: snapshot.nativeAt },
      terminalRevocationNativeStartedAt,
      [0, 0xc000013a],
    );
  const byteSettlement = () => {
    if (
      byteFailureEvents.some(
        ({ at, failure }) =>
          at >= byteRevocationStartedAt && isWorkerLoss(failure),
      )
    )
      return 'transport-failure';
    if (
      hasProvedTerminalRecord(byteChannel()) &&
      byteExits.some(byteExitAccepted)
    )
      return 'terminal-record';
    return null;
  };
  const terminalSettlement = () => {
    if (
      terminalFailureEvents.some(
        ({ at, failure }) =>
          at >= terminalRevocationStartedAt && isWorkerLoss(failure),
      )
    )
      return 'transport-failure';
    if (
      hasProvedTerminalRecord(terminalChannel()) &&
      terminalSnapshots.some(terminalExitAccepted)
    )
      return 'terminal-record';
    return null;
  };
  const settleDeadline = performance.now() + 20_000;
  let byteOutcome = byteSettlement();
  let terminalOutcome = terminalSettlement();
  while (byteOutcome === null || terminalOutcome === null) {
    const remaining = settleDeadline - performance.now();
    if (remaining <= 0) break;
    await new Promise((resolve) =>
      setTimeout(resolve, Math.min(25, remaining)),
    );
    if (performance.now() >= settleDeadline) break;
    byteOutcome ??= byteSettlement();
    terminalOutcome ??= terminalSettlement();
  }
  if (byteOutcome === null || terminalOutcome === null) {
    const projectChannel = (channel?: ChannelObservation) =>
      channel === undefined
        ? null
        : {
            terminal: channel.terminal,
            exitMerged: channel.exitMerged,
            cleanup: channel.cleanup,
          };
    const project = (snapshot: unknown): unknown => {
      if (snapshot === null || typeof snapshot !== 'object') return snapshot;
      const record = snapshot as Record<string, unknown>;
      return {
        state: record['state'],
        transition: record['transition'],
        cleanup: record['cleanup'],
        error: record['error'],
      };
    };
    throw new Error(
      `dead-worker settlement deadline expired: ${JSON.stringify({
        missingSides: [
          ...(byteOutcome === null ? ['byte'] : []),
          ...(terminalOutcome === null ? ['terminal'] : []),
        ],
        byteRevokeResult: project(byteRevokeResult),
        terminalRevokeResult: project(terminalRevokeResult),
        byteTokenSnapshot: project(bootstrap.snapshot(byteToken!)),
        terminalTokenSnapshot: project(bootstrap.snapshot(terminalToken!)),
        byteCallbacks: {
          failures: byteFailureEvents,
          exits: byteExits,
          cleanups: byteCleanups,
        },
        terminalCallbacks: {
          failures: terminalFailureEvents,
          snapshots: terminalSnapshots,
          cleanups: terminalCleanups,
        },
        lastByteChannel: projectChannel(byteChannel()),
        lastTerminalChannel: projectChannel(terminalChannel()),
        bytePipeFailures: {
          control: byteInternals.control?.failedNow ?? null,
          data: byteInternals.data?.failedNow ?? null,
        },
        terminalPipeFailures: {
          control: terminalInternals.control?.failedNow ?? null,
          data: terminalInternals.data?.failedNow ?? null,
        },
      })}`,
    );
  }
  console.info(
    `Worker death settlement: byte=${byteOutcome}, terminal=${terminalOutcome}`,
  );
  const terminalReleaseStartedAt = performance.now();
  const terminalReleased = await terminal.release(terminalClaim);
  const terminalReleaseFinishedAt = performance.now();
  expect(terminalReleased.scope).toBe('job');
  if (terminalReleased.complete) {
    expect(terminalReleased.certainty).toBe('proved');
    expect(terminalReleased.pending).toEqual([]);
  } else {
    expect(terminalReleased.certainty).toBe('uncertain');
    expect(terminalReleased.pending.length).toBeGreaterThan(0);
  }
  // How many snapshots the launch emitted before the kill is a timing artifact,
  // so the retained set is checked once the terminal has settled instead. The
  // contract is that a dead worker never reports an invented child exit.
  expect(terminalSnapshots.length).toBeGreaterThan(0);
  const racedExitAccepted = (snapshot: (typeof terminalSnapshots)[number]) =>
    snapshot.exit == null || terminalExitAccepted(snapshot);
  try {
    expect(terminalSnapshots.every(racedExitAccepted)).toBe(true);
  } catch {
    const firstFailureAt = terminalFailureEvents[0]?.at ?? null;
    const snapshots = terminalSnapshots.map((snapshot, order) => {
      const exit = snapshot.exit ?? null;
      return {
        order,
        at: snapshot.at,
        nativeAt: snapshot.nativeAt,
        relativeMs: {
          byteRevocationFinished: snapshot.at - byteRevocationFinishedAt,
          terminalRevocationFinished:
            snapshot.at - terminalRevocationFinishedAt,
          firstTerminalFailure:
            firstFailureAt === null ? null : snapshot.at - firstFailureAt,
          terminalReleaseStarted: snapshot.at - terminalReleaseStartedAt,
          terminalReleaseFinished: snapshot.at - terminalReleaseFinishedAt,
        },
        exitEvaluation:
          exit === null
            ? 'absent'
            : racedExitAccepted(snapshot)
              ? 'accepted-proved-job-termination-race'
              : 'rejected-inconsistent-raw-fact',
        exitNativeRelativeMs:
          exit === null
            ? null
            : exit.atNativeMs - terminalRevocationNativeStartedAt,
        launch: snapshot.launch,
        exit,
        decision: snapshot.decision ?? null,
        cleanup: snapshot.cleanup ?? null,
      };
    });
    throw new Error(
      `dead worker terminal snapshot reported an inconsistent exit: ${JSON.stringify(
        {
          byteRevocation: {
            startedAt: byteRevocationStartedAt,
            finishedAt: byteRevocationFinishedAt,
          },
          terminalRevocation: {
            startedAt: terminalRevocationStartedAt,
            finishedAt: terminalRevocationFinishedAt,
            nativeStartedAt: terminalRevocationNativeStartedAt,
          },
          terminalFailureEvents,
          terminalRelease: {
            startedAt: terminalReleaseStartedAt,
            finishedAt: terminalReleaseFinishedAt,
            result: terminalReleased,
          },
          unexpected: snapshots.filter(
            (snapshot) =>
              snapshot.exitEvaluation === 'rejected-inconsistent-raw-fact',
          ),
          snapshots,
        },
      )}`,
    );
  }
  expect(terminalSnapshots.at(-1)?.launch).toMatchObject({
    state: 'launched',
  });
  const byteReleased = await byte.release(byteClaim);
  expect(byteReleased.scope).toBe('job');
  if (byteReleased.complete) {
    expect(byteReleased.certainty).toBe('proved');
    expect(byteReleased.pending).toEqual([]);
  } else {
    expect(byteReleased.certainty).toBe('uncertain');
    expect(byteReleased.pending.length).toBeGreaterThan(0);
  }

  // Teardown can deliver buffered exit facts, so check them after release.
  expect(byteExits.every(byteExitAccepted), JSON.stringify(byteExits)).toBe(
    true,
  );
  for (const { failure } of [...byteFailureEvents, ...terminalFailureEvents])
    expect(isWorkerLoss(failure), JSON.stringify(failure)).toBe(true);

  // Fresh work must be served by a newly adopted worker, never the dead one.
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
    onOutput: async (_direction, batch) => ({
      acceptedBytes: batch.bytes.byteLength,
      error: null,
    }),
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
  // Re-adoption named a different incarnation and a greater server-held epoch.
  expect(byteInternals.workerIncarnation).not.toBe(firstIncarnation);
  expect(byteInternals.epoch).toBeGreaterThan(firstEpoch);

  // The terminal backend also adopts a different incarnation for a fresh launch.
  const third = terminal.claim(
    owner,
    'op-h4b-terminal-fresh',
    'req-h4b-terminal-fresh',
    new AbortController().signal,
  );
  const thirdStreams = await terminal.allocateTerminalStreams!(
    third,
    terminalConfig,
  );
  const freshTerminalFailures: OperationError[] = [];
  await terminal.spawnTerminal!({
    claim: third,
    config: terminalConfig,
    streams: thirdStreams,
    input: { maxWriteBytes: 65_536, highWaterMark: 65_536, overshoot: 0 },
    deadlineNativeMs: terminal.clock().nowMs() + 30_000,
    onOutput: async () => ({ acceptedBytes: 0, error: null }),
    onProducerEnd: () => undefined,
    onInputProgress: () => undefined,
    onExit: () => undefined,
    onDeadline: () => undefined,
    onCleanup: () => undefined,
    onFailure: (reason) => freshTerminalFailures.push(reason),
    onTerminalSnapshot: () => undefined,
  });
  expect(freshTerminalFailures).toEqual([]);
  expect(terminalInternals.workerIncarnation).not.toBe(
    firstTerminalIncarnation,
  );
  expect(await terminal.release(third)).toMatchObject({
    complete: true,
    certainty: 'proved',
  });
  expect(await byte.release(second)).toMatchObject({
    complete: true,
    certainty: 'proved',
  });
});
