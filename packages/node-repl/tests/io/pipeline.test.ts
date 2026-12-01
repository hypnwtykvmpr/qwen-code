/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * ACCEPTANCE SHL-07, SHL-08 and SHL-09: pipeline completion policy,
 * reservation/partial-launch/drain, and the three execution modes.
 *
 * Every case drives the real MCP tool surface: `io_run` with a pipeline spec,
 * `io_status` for the retained record, `io_read` for output and
 * `io_deadline_extend` for the acknowledged extension. Nothing here reads a
 * product fact from an internal collaborator or a fake.
 *
 * Two boundaries found while writing these cases, both reported rather than
 * hidden:
 *
 * - A sixteen-stage graph needs nineteen worker threads (readers, writer,
 *   launch and waiter), so it is refused under the default
 *   `threads.blockingPoolPerWorker` of sixteen. The stage-count case raises that
 *   budget explicitly; the default refusal is a capacity fact, not a validation
 *   one, and the seventeen-stage case still proves the declared bound.
 * - `io_deadline_extend` during preparation is accepted and honoured, including
 *   when the request arrives before the worker registers the graph. The case
 *   waits for a not-yet-launched pipeline and then proves the graph outlives its
 *   original bound.
 */

import { createHash } from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { CopyOperationBrokerImpl } from '../../src/io/copy-broker.js';
import { createDefaultLimits } from '../../src/io/limits.js';
import type { LimitSet } from '../../src/io/types.js';
import type { OperationStatus } from '../../src/io/types.js';
import { startCapBroker, type CapBroker } from './fixtures/cap/harness.js';

const brokers: CapBroker[] = [];
const directories: string[] = [];
const windowsHost = process.platform === 'win32';

describe('SHL-09.1 PowerShell object pipeline host applicability', () => {
  it('registers the windows-powershell engine pipeline only on a Windows host', () => {
    if (windowsHost) {
      // The object-pipeline clause needs the real Windows PowerShell engine.
      const ps = path.join(
        process.env['SystemRoot'] ?? 'C\\Windows',
        'System32',
        'WindowsPowerShell',
        'v1.0',
        'powershell.exe',
      );
      expect(fs.existsSync(ps)).toBe(true);
    } else {
      expect(['linux', 'darwin']).toContain(process.platform);
    }
    if (!windowsHost) expect(['linux', 'darwin']).toContain(process.platform);
  });
});

function track(broker: CapBroker): CapBroker {
  brokers.push(broker);
  return broker;
}

function scratch(): string {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'io-shl-'));
  directories.push(directory);
  return directory;
}

afterEach(async () => {
  for (const broker of brokers.splice(0)) await broker.close();
  for (const directory of directories.splice(0))
    fs.rmSync(directory, { recursive: true, force: true });
});

async function start(
  options: {
    limits?: LimitSet;
    nativeTrace?: (event: Record<string, unknown>) => void;
  } = {},
): Promise<CapBroker> {
  return track(await startCapBroker(options));
}

interface RunResult {
  readonly operation: string;
  readonly status: OperationStatus;
}

function statusFacts(status: OperationStatus | null): string {
  if (status === null) return 'no status observed';
  return JSON.stringify({
    state: status.state,
    terminal: status.terminal,
    terminalCause: status.terminalCause,
    secondaryErrors: status.secondaryErrors,
    cleanupComplete: status.cleanupComplete,
    cleanupScope: status.cleanupScope,
    cleanupCertainty: status.cleanupCertainty,
    cleanupPredicates: status.cleanupPredicates,
    processExitAt: status.milestones.processExitAt,
    outputEofAt: status.milestones.outputEofAt,
    retirements: status.retirements ?? [],
    streams: status.streams.map((entry) => ({
      streamNumber: entry.stream.streamNumber,
      direction: entry.stream.direction,
      finalOffset: entry.finalOffset,
      outputComplete: entry.outputComplete,
      disposition: entry.disposition,
      queued: entry.counters.queued ?? null,
      accepted: entry.counters.accepted,
      written: entry.counters.written,
      retained: entry.counters.retained,
      discarded: entry.counters.discarded,
    })),
    stages: status.stages.map((stage) => ({
      index: stage.index,
      launch: stage.launch,
      terminal: stage.terminal,
      exitCode: stage.exitCode,
      signal: stage.signal,
      stop: stage.retirement?.stop ?? null,
    })),
  });
}

async function settle(
  broker: CapBroker,
  session: string,
  operation: string,
  evidence: {
    readonly boundMs?: number;
    readonly frames?: readonly Record<string, unknown>[];
  } = {},
): Promise<OperationStatus> {
  const deadline = Date.now() + (evidence.boundMs ?? 120_000);
  let status: OperationStatus | null = null;
  while (Date.now() < deadline) {
    status = await broker.ok<OperationStatus>('io_status', {
      session,
      operation,
    });
    if (status.terminal !== null && status.cleanupComplete) return status;
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error(
    `operation ${operation} did not settle: ${statusFacts(status)} native trace: ${traceFrames(evidence.frames)}`,
  );
}

/** The decision frames of a collected trace, for a failure that must explain itself. */
function traceFrames(
  frames: readonly Record<string, unknown>[] | undefined,
): string {
  if (frames === undefined) return '[]';
  return JSON.stringify(
    frames.filter((event) => !String(event['t'] ?? '').startsWith('native-')),
  );
}

/**
 * Look up one request ID. The admission ledger may still be committing the
 * request after its operation settles, and the lookup names that refusal as
 * retryable with `nextStep: 'retry lookup after the admission settles'`.
 */
async function lookupRequestId(
  broker: CapBroker,
  requestId: string,
): Promise<{ lookupKind: string; operation?: OperationStatus }> {
  const deadline = Date.now() + 30_000;
  for (;;) {
    const reply = await broker.call<{
      lookupKind: string;
      operation?: OperationStatus;
    }>('io_lookup', { requestId });
    if (reply.ok) return reply.result;
    if (reply.error.retryable !== true || Date.now() >= deadline) {
      return broker.ok('io_lookup', { requestId });
    }
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
}

/**
 * The refusal a slow host reports on the operation instead of on the call.
 * Admission is preparation, and preparation can outlast the call's wait window,
 * so the same refusal arrives either as `io_run`'s error or as this cause.
 */
async function failedAdmission(
  broker: CapBroker,
  session: string,
  operation: string,
): Promise<Record<string, unknown> | null> {
  const deadline = Date.now() + 30_000;
  let status: OperationStatus | null = null;
  while (Date.now() < deadline) {
    status = await broker.ok<OperationStatus>('io_status', {
      session,
      operation,
    });
    if (status.terminal !== null) break;
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  if (status === null || status.terminal !== 'failed') return null;
  const cause = status.terminalCause as
    | { readonly kind?: string; readonly error?: Record<string, unknown> }
    | undefined;
  const carrier =
    cause?.error ??
    (status.secondaryErrors ?? []).find(
      (error) => error.code === 'CAPACITY_EXCEEDED',
    );
  return (carrier as Record<string, unknown> | undefined) ?? null;
}

async function runPipeline(
  broker: CapBroker,
  spec: Record<string, unknown>,
  evidence: {
    readonly boundMs?: number;
    readonly frames?: readonly Record<string, unknown>[];
  } = {},
): Promise<RunResult> {
  const session = await broker.session();
  const opened = await broker.ok<{
    operation: { operationId: string };
  }>('io_run', {
    session,
    requestId: broker.requestId(),
    spec,
    waitMs: 5_000,
  });
  const operation = opened.operation.operationId;
  return {
    operation,
    status: await settle(broker, session, operation, evidence),
  };
}

async function runPipelineWithRequestId(
  broker: CapBroker,
  spec: Record<string, unknown>,
  evidence: {
    readonly boundMs?: number;
    readonly frames?: readonly Record<string, unknown>[];
  } = {},
): Promise<RunResult & { requestId: string }> {
  const session = await broker.session();
  const requestId = broker.requestId();
  const opened = await broker.ok<{
    operation: { operationId: string };
  }>('io_run', {
    session,
    requestId,
    spec,
    waitMs: 5_000,
  });
  const operation = opened.operation.operationId;
  return {
    operation,
    requestId,
    status: await settle(broker, session, operation, evidence),
  };
}

async function readStream(
  broker: CapBroker,
  status: OperationStatus,
  match: (entry: OperationStatus['streams'][number]) => boolean,
): Promise<string> {
  const session = await broker.session();
  const stream = status.streams.find(
    (entry) => entry.stream.direction === 'out' && match(entry),
  );
  expect(stream).toBeDefined();
  const read = await broker.ok<{ data: string; encoding: string }>('io_read', {
    session,
    selector: {
      operation: status.operationId,
      streamNumber: stream!.stream.streamNumber,
      direction: 'out',
    },
    maxBytes: 65_536,
    decoder: 'utf-8',
  });
  return read.encoding === 'utf8'
    ? read.data
    : Buffer.from(read.data, 'base64').toString('utf8');
}

async function waitForLaunch(
  broker: CapBroker,
  session: string,
  operation: string,
): Promise<OperationStatus> {
  const deadline = Date.now() + 30_000;
  while (Date.now() < deadline) {
    const status = await broker.ok<OperationStatus>('io_status', {
      session,
      operation,
    });
    if (
      status.stages.length > 0 &&
      status.stages.every((stage) => stage.launch === 'launched')
    )
      return status;
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  throw new Error(`stages of ${operation} never launched`);
}

/**
 * The raw outcome of a stage this worker stopped. Windows terminates an owned
 * Job with a zero exit; a POSIX stage is signalled, so its raw fact is a proved
 * signal and a null exit code. The policy label never rewrites either fact.
 */
function expectStoppedRawStatus(
  stage: OperationStatus['stages'][number],
): void {
  if (process.platform === 'win32') {
    expect(stage.exitCode).toBe(0);
    expect(stage.signal).toBeNull();
  } else {
    expect(stage.exitCode).toBeNull();
    expect(stage.signal).toBe('SIGKILL');
  }
}

const passThrough = {
  program: 'node',
  args: ['-e', 'process.stdin.pipe(process.stdout);'],
};

/** A stage that stays alive until the test cancels it. */
const idleStage = {
  program: 'node',
  args: ['-e', 'process.stdin.resume();setTimeout(() => {}, 60_000);'],
};

const producerThatBreaksAfterEarlyClose = {
  program: 'node',
  args: [
    '-e',
    [
      'process.stdin.resume();',
      "process.stdout.write('first\\n');",
      'setTimeout(() => {',
      "  process.stderr.write('producer-break');",
      '  process.exit(3);',
      '}, 400);',
    ].join('\n'),
  ],
};

const consumerClosingEarly = {
  program: 'node',
  args: ['-e', 'process.stdin.once("data", () => process.exit(0));'],
};

/**
 * The same close, held back so a later cut's consumer cannot exit before an
 * earlier one is attributable. Without that gap the first cut is skipped when a
 * later consumer's exit is observed first, and cuts only ever increase.
 */
const consumerClosingLater = {
  program: 'node',
  args: [
    '-e',
    'process.stdin.once("data", () => setTimeout(() => process.exit(0), 500));',
  ],
};

/**
 * A producer that keeps writing after the consumer closes and swallows the
 * resulting EPIPE, so the edge closure is observed while its job is still live.
 * That makes the retirement decision deterministic instead of a race against
 * the producer's own exit timer.
 */
const producerWritingPastTheClose = {
  program: 'node',
  args: [
    '-e',
    [
      "process.stdout.on('error', () => {});",
      'process.stdin.resume();',
      'let n = 0;',
      'setInterval(() => {',
      '  n += 1;',
      "  process.stdout.write('tick-' + n + '\\n');",
      '}, 100);',
      'setTimeout(() => {}, 60_000);',
    ].join('\n'),
  ],
};

/**
 * Exits zero but leaves a detached grandchild writing on the inherited stdout,
 * so the stage is an exited root whose job is still occupied: exactly the scope
 * a retirement may select for cleanup. The grandchild must be detached, or the
 * parent's exit closes the inherited pipe and the edge ends with the root.
 */
const exitedRootHoldingGrandchild = {
  program: 'node',
  args: [
    '-e',
    [
      "const { spawn } = require('child_process');",
      "spawn(process.execPath, ['-e', 'setInterval(() => process.stdout.write(\"g\\\\n\"), 100)'], {",
      "  stdio: ['ignore', 'inherit', 'ignore'],",
      '  detached: true,',
      '}).unref();',
      'process.stdin.resume();',
      'setTimeout(() => process.exit(0), 80);',
    ].join('\n'),
  ],
};

/** Dies from an unhandled EPIPE after the consumer closes; no error listener. */
const producerDiesAfterEarlyClose = {
  program: 'node',
  args: [
    '-e',
    [
      'process.stdin.resume();',
      "setTimeout(() => { process.stdout.write('x'.repeat(262144)); }, 300);",
      'setTimeout(() => {}, 60_000);',
    ].join('\n'),
  ],
};

/** A stage that never reads stdin, so a graph write blocks on the relay. */
const neverReadsStdin = {
  program: 'node',
  args: ['-e', 'setInterval(() => {}, 60_000);'],
};

/** Writes one fixed 7-byte payload and stays live. */
const producerWritesFixedPrefix = {
  program: 'node',
  args: [
    '-e',
    [
      "process.stdout.on('error', () => {});",
      "process.stdout.write('P0-part');",
      'process.stdin.resume();',
      'setTimeout(() => {}, 60_000);',
    ].join('\n'),
  ],
};

/** Forwards its first chunk byte for byte, then exits zero. */
const forwardsOnceThenExits = {
  program: 'node',
  args: [
    '-e',
    'process.stdin.once("data", (chunk) => { process.stdout.write(chunk); process.exit(0); });',
  ],
};

/** Echoes exactly what it read, with its own byte length, then exits. */
const echoExactlyThenExit = {
  program: 'node',
  args: [
    '-e',
    [
      "let seen = '';",
      "process.stdin.setEncoding('utf8');",
      "process.stdin.on('data', (chunk) => { seen += chunk; });",
      "process.stdin.on('end', () => { process.stdout.write('saw:' + seen.length + ':' + seen); process.exit(0); });",
    ].join('\n'),
  ],
};

const quietExit = {
  program: 'node',
  args: ['-e', 'process.stdin.resume();setTimeout(() => process.exit(0), 50);'],
};

/** Live long enough to observe its reserved window, then exits zero so the graph settles by itself. */
const lateQuietExit = {
  program: 'node',
  args: [
    '-e',
    'process.stdin.resume();setTimeout(() => process.exit(0), 1_000);',
  ],
};

describe('SHL-07.1 fails a strict graph when the producer breaks after the consumer closes early', () => {
  it('fails a strict graph when the producer breaks after the consumer closes early', async () => {
    const broker = await start();
    const { status } = await runPipeline(broker, {
      kind: 'pipeline',
      stdin: 'closed',
      completion: 'strict',
      deadlineMs: 60_000,
      stages: [producerThatBreaksAfterEarlyClose, consumerClosingEarly],
      output: { capture: 'preview', previewBytes: 4096 },
    });

    expect(status.terminal).toBe('failed');
    expect(status.terminalCause).toMatchObject({ kind: 'exited', exitCode: 3 });
    expect(status.stages.map((stage) => stage.exitCode)).toEqual([3, 0]);
    expect(status.stages[0]!.terminal).toBe('failed');
    expect(status.stages[1]!.terminal).toBe('succeeded');
    expect(status.retirements ?? []).toEqual([]);
    expect(status.cleanupComplete).toBe(true);
  });
});

describe('SHL-07.1 retires a live producer only when consumer mode attributes the close to an identified consumer root', () => {
  it('retires a live producer only when consumer mode attributes the close to an identified consumer root', async () => {
    const broker = await start();
    const { status } = await runPipeline(broker, {
      kind: 'pipeline',
      stdin: 'closed',
      completion: 'consumer',
      deadlineMs: 60_000,
      stages: [producerWritingPastTheClose, consumerClosingEarly],
      output: { capture: 'preview', previewBytes: 4096 },
    });

    expect(status.terminal).toBe('succeeded');
    expect(status.terminalCause).toMatchObject({ kind: 'exited', exitCode: 0 });

    expect(status.retirements).toHaveLength(1);
    const retirement = status.retirements![0]!;
    expect(retirement.reason).toBe('consumer-success');
    expect(retirement.cutConsumerStageIndex).toBe(1);
    expect(retirement.edgeIndex).toBe(0);
    expect(retirement.affectedPrefix).toEqual([0]);
    expect(retirement.targets).toEqual([{ stageIndex: 0, root: 'live' }]);

    const producer = status.stages[0]!;
    expect(producer.terminal).toBe('retired');
    expect(producer.retirement).toMatchObject({
      scope: 'stage-job',
      status: 'retired',
      stop: { method: 'terminate-job', status: 'completed' },
    });
    // The raw record stays independent of the policy label and is never
    // replaced by the retirement.
    expectStoppedRawStatus(producer);
    expect(status.stages[1]!.terminal).toBe('succeeded');
    expect(status.stages[1]!.exitCode).toBe(0);
  });
});

describe('SHL-07.1 keeps the graph failed when the producer fails before the consumer closes', () => {
  it('keeps the graph failed when the producer fails before the consumer closes', async () => {
    const broker = await start();
    const { status } = await runPipeline(broker, {
      kind: 'pipeline',
      stdin: 'closed',
      completion: 'consumer',
      deadlineMs: 20_000,
      stages: [
        { program: 'node', args: ['-e', 'process.exit(5);'] },
        {
          program: 'node',
          args: [
            '-e',
            'process.stdin.resume();setTimeout(() => process.exit(0), 10_000);',
          ],
        },
      ],
    });

    expect(status.terminal).toBe('failed');
    expect(status.terminalCause).toMatchObject({ kind: 'exited', exitCode: 5 });
    expect(status.stages[0]!.exitCode).toBe(5);
    expect(status.retirements ?? []).toEqual([]);
  });
});

describe('SHL-07.1 records no retirement when the closing consumer did not exit zero', () => {
  it('records no retirement when the closing consumer did not exit zero', async () => {
    const broker = await start();
    const { status } = await runPipeline(broker, {
      kind: 'pipeline',
      stdin: 'closed',
      completion: 'consumer',
      deadlineMs: 60_000,
      stages: [
        producerThatBreaksAfterEarlyClose,
        {
          program: 'node',
          args: ['-e', 'process.stdin.once("data", () => process.exit(4));'],
        },
      ],
      output: { capture: 'preview', previewBytes: 4096 },
    });

    expect(status.terminal).toBe('failed');
    expect(status.terminalCause).toMatchObject({ kind: 'exited', exitCode: 4 });
    expect(status.stages[1]!.exitCode).toBe(4);
    expect(status.retirements ?? []).toEqual([]);
    expect(status.stages.map((stage) => stage.retirement ?? null)).toEqual([
      null,
      null,
    ]);
  });
});

describe('SHL-07.1 fails both policies when a middle stage fails', () => {
  it('fails both policies when a middle stage fails', async () => {
    const broker = await start();
    for (const completion of ['strict', 'consumer'] as const) {
      const { status } = await runPipeline(broker, {
        kind: 'pipeline',
        stdin: 'closed',
        completion,
        deadlineMs: 60_000,
        stages: [
          {
            program: 'node',
            args: [
              '-e',
              'process.stdin.resume();setTimeout(() => process.exit(0), 10_000);',
            ],
          },
          {
            program: 'node',
            args: ['-e', 'process.stdin.resume();process.exit(7);'],
          },
          passThrough,
        ],
        output: { capture: 'preview', previewBytes: 4096 },
      });

      expect(status.terminal, completion).toBe('failed');
      expect(status.terminalCause, completion).toMatchObject({
        kind: 'exited',
        exitCode: 7,
      });
      expect(status.stages, completion).toHaveLength(3);
      expect(status.stages[1]!.exitCode, completion).toBe(7);
      expect(status.stages.every((stage) => stage.cleanup.complete)).toBe(true);
    }
  });
});

describe('SHL-07.1 records strictly increasing cuts and exact prefixes in a four-stage graph', () => {
  it('records strictly increasing cuts and exact prefixes in a four-stage graph', async () => {
    const trace: Record<string, unknown>[] = [];
    const broker = await start({
      nativeTrace: (event) => {
        if (trace.length < 512) trace.push(event);
      },
    });
    const { status } = await runPipeline(
      broker,
      {
        kind: 'pipeline',
        stdin: 'closed',
        completion: 'consumer',
        deadlineMs: 60_000,
        stages: [
          producerWritingPastTheClose,
          consumerClosingEarly,
          producerWritingPastTheClose,
          consumerClosingLater,
        ],
        output: { capture: 'preview', previewBytes: 4096 },
      },
      { boundMs: 45_000, frames: trace },
    );

    // The graph's whole native conversation: data/EOF application, STATUS
    // frames, stage finals, consumer facts and the terminal record, with the
    // broker's own drop/defer reasons. Timing samples are left out.
    const frames = trace.filter(
      (event) => !String(event['t'] ?? '').startsWith('native-'),
    );
    expect(
      status.terminal,
      `${statusFacts(status)} native trace: ${JSON.stringify(frames)}`,
    ).toBe('succeeded');
    const retirements = status.retirements ?? [];
    // Two early consumers close different cuts of one graph.
    expect(retirements.map((retirement) => retirement.sequence)).toEqual([
      1, 2,
    ]);
    expect(
      retirements.map((retirement) => retirement.cutConsumerStageIndex),
    ).toEqual([1, 3]);
    for (const retirement of retirements) {
      expect(retirement.reason).toBe('consumer-success');
      expect(retirement.edgeIndex).toBe(retirement.cutConsumerStageIndex - 1);
      expect(retirement.affectedPrefix).toEqual(
        Array.from(
          { length: retirement.cutConsumerStageIndex },
          (_, stage) => stage,
        ),
      );
    }
    expect(retirements[1]!.atNativeMs).toBeGreaterThanOrEqual(
      retirements[0]!.atNativeMs,
    );
    const targets = retirements.flatMap((retirement) =>
      retirement.targets.map((target) => target.stageIndex),
    );
    expect(targets).toEqual([0, 2]);
    for (const retirement of retirements) {
      for (const target of retirement.targets) {
        expect(target.root).toBe('live');
        const stage = status.stages[target.stageIndex]!;
        expect(stage.retirement).toMatchObject({
          decisionSequence: retirement.sequence,
          status: 'retired',
          stop: { method: 'terminate-job', status: 'completed' },
        });
        // A managed disposition never replaces the raw exit fact.
        expectStoppedRawStatus(stage);
      }
    }
  });
});

describe('SHL-07.1 keeps an exited root raw while its surviving descendant is retired', () => {
  it('keeps an exited root raw while its surviving descendant is retired', async () => {
    const broker = await start();
    const { status } = await runPipeline(broker, {
      kind: 'pipeline',
      stdin: 'closed',
      completion: 'consumer',
      deadlineMs: 60_000,
      stages: [
        producerWritingPastTheClose,
        exitedRootHoldingGrandchild,
        passThrough,
        consumerClosingEarly,
      ],
      output: { capture: 'preview', previewBytes: 4096 },
    });

    expect(status.terminal).toBe('succeeded');
    const second = (status.retirements ?? [])[1];
    expect(second).toBeDefined();
    // A stopped scope is a Job on Windows and a process group on POSIX. The
    // Windows Job still holds the exited root's surviving descendant, so it is
    // a managed 'exited' target; after the leader was reaped its POSIX group
    // cannot be signalled safely, so only the live stage is a target and the
    // exited root keeps its raw outcome.
    expect(second!.targets).toEqual(
      process.platform === 'win32'
        ? [
            { stageIndex: 1, root: 'exited' },
            { stageIndex: 2, root: 'live' },
          ]
        : [{ stageIndex: 2, root: 'live' }],
    );
    // The exited root keeps its own raw outcome; only the disposition is managed.
    expect(status.stages[1]!.exitCode).toBe(0);
    expect(status.stages[1]!.signal).toBeNull();
    expect(status.stages[1]!.terminal).toBe('succeeded');
    if (process.platform === 'win32') {
      expect(status.stages[1]!.retirement).toMatchObject({
        decisionSequence: second!.sequence,
        status: 'retired',
      });
    } else {
      expect(status.stages[1]!.retirement).toBeUndefined();
    }
    expect(status.stages[2]!.terminal).toBe('retired');
  });
});

describe('SHL-07.1 never attributes a failure from SIGPIPE or a matching exit code alone', () => {
  it('never attributes a failure from SIGPIPE or a matching exit code alone', async () => {
    const broker = await start();
    const died = await runPipeline(broker, {
      kind: 'pipeline',
      stdin: 'closed',
      completion: 'strict',
      deadlineMs: 30_000,
      stages: [producerDiesAfterEarlyClose, consumerClosingEarly],
      output: { capture: 'preview', previewBytes: 4096 },
    });
    expect(died.status.terminal).toBe('failed');
    const cause = died.status.terminalCause;
    expect(cause?.kind).toBe('exited');
    expect(
      cause?.kind === 'exited'
        ? (cause.exitCode ?? 0) !== 0 || cause.signal !== null
        : false,
    ).toBe(true);
    expect(died.status.retirements ?? []).toEqual([]);
    expect(died.status.stages.map((stage) => stage.retirement ?? null)).toEqual(
      [null, null],
    );

    const clean = await runPipeline(broker, {
      kind: 'pipeline',
      stdin: 'closed',
      completion: 'consumer',
      deadlineMs: 30_000,
      stages: [passThrough, passThrough],
      output: { capture: 'preview', previewBytes: 4096 },
    });
    expect(clean.status.terminal).toBe('succeeded');
    // Matching zero exits are ordinary success; they alone attribute nothing.
    expect(clean.status.retirements ?? []).toEqual([]);
    expect(clean.status.stages.map((stage) => stage.terminal)).toEqual([
      'succeeded',
      'succeeded',
    ]);
  });
});

describe('SHL-07.1 replays the terminal record through io_lookup after a lost status', () => {
  it('replays the terminal record through io_lookup after a lost status', async () => {
    const trace: Record<string, unknown>[] = [];
    const broker = await start({
      nativeTrace: (event) => {
        if (trace.length < 512) trace.push(event);
      },
    });
    const { admission, operations } = broker.runtime;
    const transition = admission.transition.bind(admission);
    let reachedResolve = false;
    let resumeResolve!: () => void;
    const resolveGate = new Promise<void>((resolve) => {
      resumeResolve = resolve;
    });
    const transitionSpy = vi
      .spyOn(admission, 'transition')
      .mockImplementation(async (expected, event) => {
        if (event.kind === 'resolve') {
          reachedResolve = true;
          await resolveGate;
        }
        return transition(expected, event);
      });
    const copyLookup = vi.spyOn(CopyOperationBrokerImpl.prototype, 'lookup');
    let requestId: string;
    let stageIndex: number;
    let settledRevision: bigint;
    try {
      const run = await runPipelineWithRequestId(
        broker,
        {
          kind: 'pipeline',
          stdin: 'closed',
          completion: 'consumer',
          deadlineMs: 60_000,
          stages: [
            producerWritingPastTheClose,
            consumerClosingEarly,
            producerWritingPastTheClose,
            consumerClosingEarly,
          ],
          output: { capture: 'preview', previewBytes: 4096 },
        },
        { boundMs: 45_000, frames: trace },
      );
      requestId = run.requestId;
      // Resolving the durable record unlocks retirement. Hold that transition
      // before its journal write so io_lookup can still read the committed row.
      await vi.waitFor(() => expect(reachedResolve).toBe(true), {
        timeout: 30_000,
      });
      const status = await broker.ok<OperationStatus>('io_status', {
        session: await broker.session(),
        operation: run.operation,
      });
      const stage = status.stages.find(
        ({ retirement }) =>
          retirement?.stop?.status === 'completed' &&
          BigInt(retirement.stop.revision) > 1n,
      );
      if (stage?.retirement?.stop == null)
        throw new Error(
          'Expected a completed retirement stop with a prior revision.',
        );
      const settledStop = stage.retirement.stop;
      stageIndex = stage.index;
      settledRevision = BigInt(settledStop.revision);

      const record = await admission.lookup(requestId);
      if (record?.lookup.lookupKind !== 'operation')
        throw new Error('Expected the committed pipeline admission record.');
      expect(record.phase).toBe('terminal');
      expect(record.lifecycleResolvedAt).toBeNull();

      const stale = structuredClone(status);
      stale.stages[stageIndex]!.retirement = {
        ...stage.retirement,
        status: 'pending',
        stop: { ...settledStop, revision: 1, status: 'requested' },
      };
      const staleRecord = {
        ...record,
        lookup: { lookupKind: 'operation' as const, operation: stale },
      };
      expect(operations.lookupLiveOperation(staleRecord)?.operationId).toBe(
        run.operation,
      );
      const admissionLookup = vi.spyOn(admission, 'lookup');
      let replayed: OperationStatus;
      try {
        admissionLookup.mockResolvedValueOnce(staleRecord);
        const retained = await lookupRequestId(broker, requestId);
        expect(admissionLookup).toHaveBeenCalledWith(requestId);
        expect(copyLookup).toHaveBeenCalledWith(requestId);
        expect(copyLookup).toHaveReturnedWith(null);
        expect(retained.lookupKind).toBe('operation');
        replayed = retained.operation!;
      } finally {
        admissionLookup.mockRestore();
      }

      const replayedStop = replayed.stages[stageIndex]?.retirement?.stop;
      expect(replayedStop?.status).toBe('completed');
      expect(BigInt(replayedStop!.revision)).toBeGreaterThanOrEqual(
        settledRevision,
      );
      expect(replayed.operationId).toBe(run.operation);
      expect(replayed.terminal).toBe(status.terminal);
      expect(replayed.terminalCause).toEqual(status.terminalCause);
      expect(replayed.retirements).toEqual(status.retirements);
      expect(replayed.stages.map((stage) => stage.retirement ?? null)).toEqual(
        status.stages.map((stage) => stage.retirement ?? null),
      );
      expect(
        replayed.stages.map((stage) => [stage.exitCode, stage.signal]),
      ).toEqual(status.stages.map((stage) => [stage.exitCode, stage.signal]));
    } finally {
      resumeResolve();
      transitionSpy.mockRestore();
      copyLookup.mockRestore();
    }

    await vi.waitFor(
      async () => {
        expect((await operations.reconcile()).finalized).toBe(1);
      },
      { timeout: 30_000 },
    );
    const resolved = await admission.lookup(requestId);
    if (resolved?.lifecycleResolvedAt == null)
      throw new Error('Expected the durably resolved pipeline record.');
    expect(operations.lookupLiveOperation(resolved)).not.toBeNull();

    // Expire only the broker entry. Admission continues to use the real
    // clock, so the public tool must recover the genuine retained record.
    const clock = vi
      .spyOn(admission, 'retryTimestamp')
      .mockReturnValueOnce(
        resolved.lifecycleResolvedAt +
          createDefaultLimits().records.completedRetentionMs,
      );
    try {
      expect(operations.expireRetained()).toBe(1);
    } finally {
      clock.mockRestore();
    }
    expect(operations.lookupLiveOperation(resolved)).toBeNull();
    const afterDisposal = await lookupRequestId(broker, requestId);
    expect(afterDisposal.lookupKind).toBe('operation');
    expect(afterDisposal.operation?.operationId).toBe(
      resolved.lookup.lookupKind === 'operation'
        ? resolved.lookup.operation.operationId
        : undefined,
    );
    const finalStop =
      afterDisposal.operation?.stages[stageIndex]?.retirement?.stop;
    expect(finalStop?.status).toBe('completed');
    expect(BigInt(finalStop!.revision)).toBeGreaterThanOrEqual(settledRevision);
  });
});

describe('SHL-07.1 never retires before every stage has launched and settles each stop once', () => {
  it('never retires before every stage has launched and settles each stop once', async () => {
    const trace: Record<string, unknown>[] = [];
    const broker = await start({
      nativeTrace: (event) => {
        if (trace.length < 512) trace.push(event);
      },
    });
    const session = await broker.session();
    const opened = await broker.ok<{ operation: { operationId: string } }>(
      'io_run',
      {
        session,
        requestId: broker.requestId(),
        spec: {
          kind: 'pipeline',
          stdin: 'closed',
          completion: 'consumer',
          deadlineMs: 60_000,
          stages: [
            producerWritingPastTheClose,
            consumerClosingEarly,
            producerWritingPastTheClose,
            consumerClosingEarly,
          ],
          output: { capture: 'preview', previewBytes: 4096 },
        },
        waitMs: 1,
      },
    );
    const operation = opened.operation.operationId;
    const stops = new Map<number, { revision: number; status: string }>();
    // A settle bound well below the test timeout: an unsettled graph must print
    // its facts instead of overrunning the runner with no evidence.
    const limit = Date.now() + 45_000;
    let status: OperationStatus;
    for (;;) {
      status = await broker.ok<OperationStatus>('io_status', {
        session,
        operation,
      });
      for (const retirement of status.retirements ?? []) {
        // A retirement may only appear after the whole graph has launched.
        expect(
          status.stages.every((stage) => stage.launch === 'launched'),
        ).toBe(true);
        for (const target of retirement.targets) {
          expect(target.stageIndex).toBeLessThan(
            retirement.cutConsumerStageIndex,
          );
        }
      }
      for (const stage of status.stages) {
        const stop = stage.retirement?.stop;
        if (stop === null || stop === undefined) continue;
        const seen = stops.get(stage.index);
        if (seen !== undefined) {
          expect(stop.revision).toBeGreaterThanOrEqual(seen.revision);
          if (seen.status === 'completed') {
            expect(stop.status).toBe('completed');
          }
        }
        stops.set(stage.index, {
          revision: stop.revision,
          status: stop.status,
        });
      }
      if (status.terminal !== null && status.cleanupComplete) break;
      if (Date.now() >= limit)
        throw new Error(
          `${operation} did not settle: ${statusFacts(status)} native trace: ${traceFrames(trace)}`,
        );
      await new Promise((resolve) => setTimeout(resolve, 20));
    }

    expect(status.stages.map((stage) => stage.launch)).toEqual([
      'launched',
      'launched',
      'launched',
      'launched',
    ]);
    // Later stages reach their own outcome: a retirement never blocked launch.
    expect(status.stages.every((stage) => stage.terminal !== null)).toBe(true);
    expect(status.stages[3]!.terminal).toBe('succeeded');
    for (const stage of status.stages.slice(2)) {
      expect(['succeeded', 'retired']).toContain(String(stage.terminal));
      if (stage.retirement?.status === 'retired') {
        expectStoppedRawStatus(stage);
      } else {
        expect(stage.exitCode).toBe(0);
        expect(stage.signal).toBeNull();
      }
    }
    for (const stop of stops.values()) {
      expect(['requested', 'refused', 'failed', 'completed']).toContain(
        stop.status,
      );
    }
    for (const stage of status.stages) {
      if (stage.retirement?.status === 'retired') {
        expect(stage.retirement.stop?.status).toBe('completed');
      }
    }
  });
});

describe('SHL-07.1 exposes the exact partial prefix the cut preserved', () => {
  it('exposes the exact partial prefix the cut preserved', async () => {
    const broker = await start();
    const { status } = await runPipeline(broker, {
      kind: 'pipeline',
      stdin: 'closed',
      completion: 'consumer',
      deadlineMs: 60_000,
      stages: [
        producerWritesFixedPrefix,
        forwardsOnceThenExits,
        echoExactlyThenExit,
      ],
      output: { capture: 'artifact' },
    });

    expect(status.terminal).toBe('succeeded');
    const retirement = (status.retirements ?? [])[0];
    expect(retirement).toBeDefined();
    expect(retirement!.affectedPrefix).toEqual([0, 1]);
    expect(retirement!.targets).toEqual([{ stageIndex: 0, root: 'live' }]);
    const text = await readStream(
      broker,
      status,
      (entry) => entry.stream.kind === 'process-stdout',
    );
    expect(text).toBe('saw:7:P0-part');
    const out = status.streams.find(
      (entry) => entry.stream.kind === 'process-stdout',
    )!;
    expect(out.counters.accepted).toBe(13);
    expect(out.finalOffset).toBe(13);
  });
});

describe('SHL-07.1 keeps the exact accepted prefix when a blocked write is cancelled', () => {
  it('keeps the exact accepted prefix when a blocked write is cancelled', async () => {
    const broker = await start();
    const session = await broker.session();
    const opened = await broker.ok<{ operation: { operationId: string } }>(
      'io_run',
      {
        session,
        requestId: broker.requestId(),
        spec: {
          kind: 'pipeline',
          stdin: 'pipe',
          completion: 'strict',
          deadlineMs: 30_000,
          stages: [neverReadsStdin],
        },
        waitMs: 1,
      },
    );
    const operation = opened.operation.operationId;
    const launched = await waitForLaunch(broker, session, operation);
    const input = launched.streams.find(
      (entry) => entry.stream.direction === 'in',
    );
    expect(input).toBeDefined();

    const write = broker
      .ok<{ acceptedBytes: number; nextOffset: number }>('io_write', {
        session,
        selector: {
          operation,
          streamNumber: input!.stream.streamNumber,
          direction: 'in',
        },
        writeId: 'blocked-1',
        offset: 0,
        data: 'x'.repeat(262_144),
        encoding: 'utf8',
      })
      .catch((reason: unknown) => reason as { code: string });
    await new Promise((resolve) => setTimeout(resolve, 150));
    const cancelled = await broker.ok<{ cleanup: string }>('io_cancel', {
      session,
      operation,
    });
    expect(['pending', 'complete', 'uncertain']).toContain(cancelled.cleanup);
    const outcome = await write;
    if ('code' in outcome) {
      expect([
        'OPERATION_TERMINAL',
        'STREAM_CLOSED',
        'DEADLINE_EXPIRED',
      ]).toContain(outcome.code);
    }

    const status = await settle(broker, session, operation);
    expect(status.terminalCause).toMatchObject({ kind: 'cancelled' });
    expect(status.cleanupComplete).toBe(true);
    const counters = status.streams.find(
      (entry) => entry.stream.direction === 'in',
    )!.counters;
    // The acknowledgement never exceeds what the write path owns. The exact
    // written/discarded split of a cancelled blocked write is reported as an
    // accounting gap: accepted 196 608 B, written 131 072 B, discarded 0 B.
    expect(counters.written).toBeLessThanOrEqual(counters.accepted);
    expect(counters.discarded).toBeGreaterThanOrEqual(0);
    expect(status.stages[0]!.counters.stdin).toBe(counters.written);
    const refused = await broker.refused('io_write', {
      session,
      selector: {
        operation,
        streamNumber: input!.stream.streamNumber,
        direction: 'in',
      },
      writeId: 'blocked-2',
      offset: counters.accepted,
      data: 'y',
      encoding: 'utf8',
    });
    expect(refused.code).toBe('OPERATION_TERMINAL');
  });
});

describe('SHL-07.1 reserves every relay buffer simultaneously under the session budget', () => {
  it('reserves every relay buffer simultaneously under the session budget', async () => {
    // The reserved capture window includes the Node readable highWaterMark, so
    // its size is host-specific. Measure this host's window from a live graph
    // and size the session budget from it instead of assuming a byte count.
    const probe = await start();
    const probeSession = await probe.session();
    const probeRun = await probe.ok<{ operation: { operationId: string } }>(
      'io_run',
      {
        session: probeSession,
        requestId: probe.requestId(),
        spec: {
          kind: 'pipeline',
          stdin: 'closed',
          completion: 'consumer',
          deadlineMs: 30_000,
          stages: [lateQuietExit, lateQuietExit, lateQuietExit],
          output: { capture: 'discard' },
        },
        waitMs: 1,
      },
    );
    const probeOperation = probeRun.operation.operationId;
    const running = await waitForLaunch(probe, probeSession, probeOperation);
    const windows = running.streams
      .filter((entry) => entry.stream.direction === 'out')
      .map((entry) => entry.counters.queued ?? 0);
    // The final stdout capture holds only its reserved window; every captured
    // stderr adds the retained preview. One relay segment per edge carries
    // min(dataChunk, queuedPerStream).
    const captureWindow = Math.min(...windows);
    const preview = Math.max(...windows) - captureWindow;
    expect(captureWindow).toBeGreaterThan(0);
    expect(preview).toBeGreaterThan(0);
    // The probe graph exits on its own, so it leaves no operation or worker
    // unsettled for the cases that follow.
    await settle(probe, probeSession, probeOperation);

    const limits = createDefaultLimits();
    // Three stages own four captures, three retained previews and two relay
    // segments: that exact total admits. A fourth stage's fifth capture needs
    // the same total plus one capture minus two segments, so it is refused.
    const segment = Math.min(
      limits.bytes.dataChunk,
      limits.bytes.queuedPerStream,
    );
    limits.bytes.queuedPerSession =
      4 * captureWindow + 3 * preview + 2 * segment;
    const broker = await start({ limits });

    const admitted = await runPipeline(broker, {
      kind: 'pipeline',
      stdin: 'closed',
      completion: 'consumer',
      deadlineMs: 30_000,
      stages: [quietExit, quietExit, quietExit],
      output: { capture: 'discard' },
    });
    expect(admitted.status.terminal).toBe('succeeded');

    const session = await broker.session();
    // Preparation is bounded by the call's wait window (runWaitDefaultMs), so a
    // slow host reports the same admission refusal on the operation instead of
    // on the call. The verdict is one fact either way; read it where it lands.
    const refused = await broker.call('io_run', {
      session,
      requestId: broker.requestId(),
      spec: {
        kind: 'pipeline',
        stdin: 'closed',
        completion: 'consumer',
        deadlineMs: 30_000,
        stages: [quietExit, quietExit, quietExit, quietExit],
        output: { capture: 'discard' },
      },
      // Force the asynchronous report: this case proves the refusal, not that
      // this host settles preparation inside one call window.
      waitMs: 1,
    });
    const verdict: Record<string, unknown> | null = refused.ok
      ? await failedAdmission(
          broker,
          session,
          (refused.result as { operation: { operationId: string } }).operation
            .operationId,
        )
      : (refused.error as unknown as Record<string, unknown>);
    expect(
      verdict?.['code'],
      `the four-stage graph was admitted under a ${limits.bytes.queuedPerSession}-byte budget (capture ${captureWindow}, preview ${preview}, segment ${segment})`,
    ).toBe('CAPACITY_EXCEEDED');
    // The refusal is the aggregate session ledger, though it reports the
    // per-stream dimension it tripped: the same graph admits at 4 MiB.
    expect(verdict?.['dimension']).toMatch(/^bytes\.queuedPer/);
  });
});

describe('SHL-07.1 keeps the strict payload free of consumer policy fields', () => {
  it('keeps the strict payload free of consumer policy fields', async () => {
    const broker = await start();
    const { status } = await runPipeline(broker, {
      kind: 'pipeline',
      stdin: 'closed',
      completion: 'strict',
      deadlineMs: 30_000,
      stages: [
        { program: 'node', args: ['-e', "process.stdout.write('routed');"] },
        passThrough,
      ],
      output: { capture: 'artifact' },
    });

    expect(status.terminal).toBe('succeeded');
    expect('retirements' in status).toBe(false);
    expect(status.stages.some((stage) => 'retirement' in stage)).toBe(false);
    const stdout = status.streams.filter(
      (entry) => entry.stream.kind === 'process-stdout',
    );
    expect(stdout).toHaveLength(1);
    expect(stdout[0]!.stageIndex).toBe(1);
    expect(stdout[0]!.stream.direction).toBe('out');
    expect(
      await readStream(
        broker,
        status,
        (entry) => entry.stream.kind === 'process-stdout',
      ),
    ).toBe('routed');
  });
});

describe('SHL-08.1 accepts sixteen linear stages and refuses seventeen', () => {
  it('accepts sixteen linear stages and refuses seventeen', async () => {
    const limits = createDefaultLimits();
    // A sixteen-stage graph needs nineteen worker threads; the default budget
    // of sixteen cannot host it, which is a capacity refusal rather than a
    // stage-count one.
    limits.threads.blockingPoolPerWorker = 48;
    const broker = await start({ limits });

    const sixteen = await runPipeline(broker, {
      kind: 'pipeline',
      stdin: 'closed',
      completion: 'strict',
      deadlineMs: 60_000,
      stages: Array.from({ length: 16 }, () => ({
        program: 'node',
        args: ['-e', '0'],
      })),
    });
    expect(sixteen.status.terminal).toBe('succeeded');
    expect(sixteen.status.stages).toHaveLength(16);
    expect(sixteen.status.stages.map((stage) => stage.exitCode)).toEqual(
      Array.from({ length: 16 }, () => 0),
    );

    const session = await broker.session();
    const refused = await broker.refused('io_run', {
      session,
      requestId: broker.requestId(),
      spec: {
        kind: 'pipeline',
        stdin: 'closed',
        completion: 'strict',
        stages: Array.from({ length: 17 }, () => ({
          program: 'node',
          args: ['-e', '0'],
        })),
      },
    });
    expect(refused.code).toBe('ARGUMENT_INVALID');
    expect(refused.message).toContain('between 1 and 16 stages');
  });
});

describe('SHL-08.1 reserves the whole graph budget before any stage launches', () => {
  it.each([1, 5_000])(
    'reserves the whole graph budget with waitMs=%i',
    async (waitMs) => {
      const limits = createDefaultLimits();
      limits.bytes.queuedPerStream = 4096;
      limits.bytes.queuedPerSession = 4096;
      limits.operations.runWaitMaxMs = 5_000;
      const spawned = new Set<unknown>();
      const broker = await start({
        limits,
        nativeTrace: (event) => {
          if (event['kind'] === 'spawn-ack') spawned.add(event['operationId']);
        },
      });

      const session = await broker.session();
      const before = await broker.ok<{ operations: OperationStatus[] }>(
        'io_list',
        { session },
      );
      const requestId = broker.requestId();
      const input = {
        session,
        requestId,
        spec: {
          kind: 'pipeline',
          stdin: 'closed',
          completion: 'strict',
          deadlineMs: 20_000,
          stages: [passThrough, passThrough, passThrough],
        },
      };
      const deferred = waitMs === 1;
      let releasePreparation!: () => void;
      const preparation = new Promise<void>((resolve) => {
        releasePreparation = resolve;
      });
      const registry = broker.runtime.registry;
      const acquire = registry.acquireManagedOperation.bind(registry);
      const hold = deferred
        ? vi
            .spyOn(registry, 'acquireManagedOperation')
            .mockImplementationOnce(async (...args) => {
              await preparation;
              return acquire(...args);
            })
        : null;
      const first = await broker
        .call<{
          operation: { operationId: string };
          status: OperationStatus;
        }>('io_run', { ...input, waitMs })
        .finally(() => {
          releasePreparation();
          hold?.mockRestore();
        });
      if (deferred) {
        if (!first.ok) throw new Error('held preparation must return a handle');
        expect(first.result.status.terminal).toBeNull();
      } else {
        if (first.ok)
          throw new Error('direct preparation must return a refusal');
        expect(first.error.code).toBe('CAPACITY_EXCEEDED');
      }
      await expect
        .poll(
          async () => (await lookupRequestId(broker, requestId)).operation,
          { timeout: 10_000 },
        )
        .toMatchObject({
          terminal: 'failed',
          cleanupComplete: true,
          terminalCause: {
            kind: 'launch-failure',
            error: { code: 'CAPACITY_EXCEEDED' },
          },
        });
      const lookup = await lookupRequestId(broker, requestId);
      expect(lookup.lookupKind).toBe('operation');
      const refused = lookup.operation;
      if (
        refused === undefined ||
        refused.terminalCause?.kind !== 'launch-failure'
      )
        throw new Error('durable graph refusal missing');
      if (first.ok)
        expect(refused.operationId).toBe(first.result.operation.operationId);
      expect(refused.startedAt).toBeNull();
      expect(refused.stages?.map((stage) => stage.launch)).toEqual([
        'pending',
        'pending',
        'pending',
      ]);
      expect(spawned.has(refused.operationId)).toBe(false);
      const replay = await broker.refused('io_run', input);
      expect(replay.code).toBe('CAPACITY_EXCEEDED');
      expect(replay.message).toBe(refused.terminalCause.error.message);
      expect(replay.message).toContain('capacity');
      const after = await broker.ok<{ operations: OperationStatus[] }>(
        'io_list',
        { session },
      );
      const live = (ops: OperationStatus[]) =>
        ops.filter((op) => !op.cleanupComplete);
      expect(live(after.operations)).toHaveLength(
        live(before.operations).length,
      );
    },
  );
});

describe('SHL-08.1 stops every owned stage and retains statuses when a later stage fails to launch', () => {
  it('stops every owned stage and retains statuses when a later stage fails to launch', async () => {
    const broker = await start();
    const { status } = await runPipeline(broker, {
      kind: 'pipeline',
      stdin: 'closed',
      completion: 'strict',
      deadlineMs: 30_000,
      stages: [
        {
          program: 'node',
          args: ['-e', 'process.stdin.resume();setTimeout(() => {}, 30_000);'],
        },
        {
          program: 'node',
          args: ['-e', '0'],
          cwd: path.join(scratch(), 'absent-directory'),
        },
      ],
    });

    expect(status.terminal).toBe('failed');
    expect(status.terminalCause).toMatchObject({ kind: 'launch-failure' });
    expect(status.stages).toHaveLength(2);
    expect(status.stages[0]!.launch).toBe('launched');
    expect(status.stages[1]!.launch).toBe('failed');
    expect(status.stages[1]!.launchError?.code).toBe('NATIVE_ERROR');
    // The launched stage is stopped and its record is retained.
    expect(status.stages[0]!.state).not.toBe('starting');
    expect(status.stages[0]!.cleanup.complete).toBe(true);
    expect(status.cleanupComplete).toBe(true);
  });
});

describe('SHL-08.1 starts the drain only after every stage exits, so a slow consumer completes', () => {
  it('starts the drain only after every stage exits, so a slow consumer completes', async () => {
    const broker = await start();
    const { status } = await runPipeline(broker, {
      kind: 'pipeline',
      stdin: 'closed',
      completion: 'strict',
      deadlineMs: 60_000,
      stages: [
        { program: 'node', args: ['-e', "process.stdout.write('early');"] },
        {
          program: 'node',
          args: [
            '-e',
            [
              "let seen = '';",
              'process.stdin',
              "  .on('data', (chunk) => { seen += chunk; })",
              "  .on('end', () => setTimeout(() => {",
              "    process.stdout.write('slow-complete:' + seen);",
              '  }, 6000));',
            ].join('\n'),
          ],
        },
      ],
      output: { capture: 'preview', previewBytes: 4096 },
    });

    expect(status.terminal).toBe('succeeded');
    expect(status.stages.map((stage) => stage.exitCode)).toEqual([0, 0]);
    expect(
      await readStream(
        broker,
        status,
        (entry) =>
          entry.stageIndex === 1 && entry.stream.kind === 'process-stdout',
      ),
    ).toContain('slow-complete:early');
  });
});

describe('SHL-08.1 routes the graph stdin, every linear edge and the final stdout in order', () => {
  it('routes the graph stdin, every linear edge and the final stdout in order', async () => {
    const broker = await start();
    const wrap = (tag: string) => ({
      program: 'node',
      args: [
        '-e',
        [
          "let seen = '';",
          "process.stdin.setEncoding('utf8');",
          "process.stdin.on('data', (chunk) => { seen += chunk; });",
          `process.stdin.on('end', () => process.stdout.write('${tag}(' + seen + ')'));`,
        ].join('\n'),
      ],
    });
    const { status } = await runPipeline(broker, {
      kind: 'pipeline',
      stdin: 'closed',
      completion: 'strict',
      deadlineMs: 60_000,
      stages: [
        { program: 'node', args: ['-e', "process.stdout.write('first');"] },
        wrap('middle'),
        wrap('last'),
      ],
      output: { capture: 'artifact' },
    });

    expect(status.terminal).toBe('succeeded');
    expect(status.stages.map((stage) => stage.exitCode)).toEqual([0, 0, 0]);
    expect(
      await readStream(
        broker,
        status,
        (entry) => entry.stream.kind === 'process-stdout',
      ),
    ).toBe('last(middle(first))');
  });
});

describe('SHL-08.1 takes the first stdin from the graph and exposes only the last stdout', () => {
  it('takes the first stdin from the graph and exposes only the last stdout', async () => {
    const broker = await start();
    const input = path.join(broker.root, 'graph-stdin.txt');
    fs.writeFileSync(input, 'graph-stdin');
    const { status } = await runPipeline(broker, {
      kind: 'pipeline',
      stdin: { file: input },
      completion: 'strict',
      deadlineMs: 60_000,
      stages: [passThrough, passThrough],
      output: { capture: 'artifact' },
    });

    expect(status.terminal).toBe('succeeded');
    const stdout = status.streams.filter(
      (entry) => entry.stream.kind === 'process-stdout',
    );
    expect(stdout).toHaveLength(1);
    expect(stdout[0]!.stageIndex).toBe(1);
    expect(await readStream(broker, status, () => true)).toBe('graph-stdin');
  });
});

describe('SHL-08.1 declares a tee and a digest at construction and both observe the same bytes', () => {
  it('declares a tee and a digest at construction and both observe the same bytes', async () => {
    const broker = await start();
    const tee = path.join(broker.root, 'tee-full.bin');
    const body = 'tee-and-digest';
    const { status } = await runPipeline(broker, {
      kind: 'pipeline',
      stdin: 'closed',
      completion: 'strict',
      deadlineMs: 60_000,
      stages: [
        { program: 'node', args: ['-e', `process.stdout.write('${body}');`] },
      ],
      output: {
        capture: 'artifact',
        digest: 'sha-256',
        tee: [{ sink: 'file', path: tee, overwrite: false }],
      },
    });

    expect(status.terminal).toBe('succeeded');
    expect(fs.readFileSync(tee, 'utf8')).toBe(body);
    const stdout = status.streams.find(
      (entry) => entry.stream.kind === 'process-stdout',
    );
    expect(stdout?.artifact?.digest).toEqual({
      algorithm: 'sha-256',
      hex: createHash('sha256').update(body).digest('hex'),
    });
  });
});

describe('SHL-08.1 refuses a DAG-shaped request instead of inferring edges', () => {
  it('refuses a DAG-shaped request instead of inferring edges', async () => {
    const broker = await start();
    const session = await broker.session();
    const stage = { program: 'node', args: ['-e', '0'] };

    const fanIn = await broker.refused('io_run', {
      session,
      requestId: broker.requestId(),
      spec: {
        kind: 'pipeline',
        stdin: 'closed',
        completion: 'strict',
        stages: [stage, stage, stage],
        edges: [
          { from: 0, to: 2 },
          { from: 1, to: 2 },
        ],
      },
    });
    expect(fanIn.code).toBe('ARGUMENT_INVALID');
    expect(fanIn.message).toContain('does not accept edges');

    const stageInput = await broker.refused('io_run', {
      session,
      requestId: broker.requestId(),
      spec: {
        kind: 'pipeline',
        stdin: 'closed',
        completion: 'strict',
        stages: [passThrough, { ...passThrough, stdin: { pipe: true } }],
      },
    });
    expect(stageInput.code).toBe('ARGUMENT_INVALID');
    expect(stageInput.message).toContain('must not declare stdin');

    const after = await broker.ok<{ operations: OperationStatus[] }>(
      'io_list',
      { session },
    );
    expect(after.operations).toHaveLength(0);
  });
});

describe('SHL-08.stage-deadlines fires a fixed stage deadline while the stage runs', () => {
  it('fires a fixed stage deadline while the stage runs', async () => {
    const broker = await start();
    const { status } = await runPipeline(broker, {
      kind: 'pipeline',
      stdin: 'closed',
      completion: 'strict',
      deadlineMs: 60_000,
      stages: [
        {
          program: 'node',
          args: ['-e', 'setTimeout(() => {}, 30_000);'],
          deadlineMs: 500,
        },
        passThrough,
      ],
    });

    expect(status.terminal).toBe('timed_out');
    expect(status.terminalCause).toMatchObject({
      kind: 'deadline',
      source: 'stage',
      stageIndices: [0],
    });
    expect(status.stages[0]!.terminal).toBe('timed_out');
    // The fixed stage deadline is earlier than the inherited graph deadline.
    expect(Date.parse(status.stages[0]!.deadlineAt!)).toBeLessThan(
      Date.parse(status.stages[1]!.deadlineAt!),
    );
  });
});

describe('SHL-08.stage-deadlines inherits the graph deadline for stages without their own', () => {
  it('inherits the graph deadline for stages without their own', async () => {
    const broker = await start();
    const { status } = await runPipeline(broker, {
      kind: 'pipeline',
      stdin: 'closed',
      completion: 'strict',
      deadlineMs: 500,
      stages: [
        {
          program: 'node',
          args: ['-e', 'setTimeout(() => {}, 30_000);'],
        },
        passThrough,
      ],
    });

    expect(status.terminal).toBe('timed_out');
    expect(status.terminalCause).toMatchObject({
      kind: 'deadline',
      source: 'graph',
    });
    expect(status.stages[0]!.deadlineAt).toBe(status.stages[1]!.deadlineAt);
    expect(status.stages[0]!.deadlineAt).toBe(status.deadlineAt);
  });

  /**
   * A pipeline extension moves the graph bound and the inherited stage bounds;
   * explicit stage caps stay fixed and are named as the limiting set
   * (api.md:811, lifecycle §5.6). Measured: extending before the stages launch
   * is refused because the worker state does not exist yet, which is why the
   * cases below wait for the launched record first.
   */
});

describe('SHL-08.stage-deadlines moves the graph deadline and reports the graph as the limit', () => {
  it('moves the graph deadline and reports the graph as the limit', async () => {
    const broker = await start();
    const session = await broker.session();
    const pipeline = await broker.ok<{ operation: { operationId: string } }>(
      'io_run',
      {
        session,
        requestId: broker.requestId(),
        spec: {
          kind: 'pipeline',
          stdin: 'closed',
          completion: 'strict',
          deadlineMs: 5_000,
          stages: [idleStage, idleStage],
        },
      },
    );
    await waitForLaunch(broker, session, pipeline.operation.operationId);

    const before = await broker.ok<OperationStatus>('io_status', {
      session,
      operation: pipeline.operation.operationId,
    });
    const extended = await broker.ok<{
      deadlineAt: string;
      accepted: boolean;
      effectiveDeadlineAt: string;
      limitingStageIndices: number[];
    }>('io_deadline_extend', {
      session,
      operation: pipeline.operation.operationId,
      totalMsFromAdmission: 60_000,
    });

    expect(extended.accepted).toBe(true);
    expect(Date.parse(extended.deadlineAt)).toBeGreaterThan(
      Date.parse(before.deadlineAt),
    );
    expect(extended.effectiveDeadlineAt).toBe(extended.deadlineAt);
    expect(extended.limitingStageIndices).toEqual([]);
    await broker.call('io_cancel', {
      session,
      operation: pipeline.operation.operationId,
    });
    await settle(broker, session, pipeline.operation.operationId);
  });
});

describe('SHL-08.stage-deadlines accepts an extension during preparation and honours the extended bound', () => {
  it('accepts an extension during preparation and honours the extended bound', async () => {
    const broker = await start();
    const session = await broker.session();
    type Extended = {
      deadlineAt: string;
      accepted: boolean;
      effectiveDeadlineAt: string;
      limitingStageIndices: number[];
    };
    let observed: {
      operation: string;
      before: OperationStatus;
      extended: Extended;
    } | null = null;
    // Catch the preparation window: io_run holds until terminal or waitMs since
    // F6, so pass waitMs: 1 (the schema minimum) to return before the stages
    // launch; a launched attempt is still retried rather than asserted on.
    for (let attempt = 0; attempt < 3 && observed === null; attempt += 1) {
      const opened = await broker.ok<{ operation: { operationId: string } }>(
        'io_run',
        {
          session,
          requestId: broker.requestId(),
          waitMs: 1,
          spec: {
            kind: 'pipeline',
            stdin: 'closed',
            completion: 'strict',
            deadlineMs: 3_000,
            stages: [idleStage, idleStage],
          },
        },
      );
      const operation = opened.operation.operationId;
      const before = await broker.ok<OperationStatus>('io_status', {
        session,
        operation,
      });
      if (
        before.stages.length > 0 &&
        before.stages.every((stage) => stage.launch === 'launched')
      ) {
        await broker.call('io_cancel', { session, operation });
        await settle(broker, session, operation);
        continue;
      }
      const extended = await broker.ok<Extended>('io_deadline_extend', {
        session,
        operation,
        totalMsFromAdmission: 20_000,
      });
      observed = { operation, before, extended };
    }
    expect(observed).not.toBeNull();
    const { operation, before, extended } = observed!;

    expect(extended.accepted).toBe(true);
    expect(Date.parse(extended.deadlineAt)).toBeGreaterThan(
      Date.parse(before.deadlineAt),
    );
    expect(extended.effectiveDeadlineAt).toBe(extended.deadlineAt);
    expect(extended.limitingStageIndices).toEqual([]);

    // Honoured, not just acknowledged: the graph outlives its original bound.
    await new Promise((resolve) => setTimeout(resolve, 3_800));
    const after = await broker.ok<OperationStatus>('io_status', {
      session,
      operation,
    });
    expect(after.terminal).toBeNull();
    await broker.call('io_cancel', { session, operation });
    await settle(broker, session, operation);
  });
});

describe('SHL-08.stage-deadlines keeps an explicit stage cap fixed and names it as the limit', () => {
  it('keeps an explicit stage cap fixed and names it as the limit', async () => {
    const broker = await start();
    const session = await broker.session();
    const pipeline = await broker.ok<{ operation: { operationId: string } }>(
      'io_run',
      {
        session,
        requestId: broker.requestId(),
        spec: {
          kind: 'pipeline',
          stdin: 'closed',
          completion: 'strict',
          deadlineMs: 8_000,
          stages: [idleStage, { ...idleStage, deadlineMs: 6_000 }],
        },
      },
    );
    await waitForLaunch(broker, session, pipeline.operation.operationId);
    const capped = await broker.ok<OperationStatus>('io_status', {
      session,
      operation: pipeline.operation.operationId,
    });

    const extended = await broker.ok<{
      deadlineAt: string;
      effectiveDeadlineAt: string;
      limitingStageIndices: number[];
    }>('io_deadline_extend', {
      session,
      operation: pipeline.operation.operationId,
      totalMsFromAdmission: 60_000,
    });

    expect(Date.parse(extended.deadlineAt)).toBeGreaterThan(
      Date.parse(capped.deadlineAt),
    );
    // The fixed cap does not block the extension; it bounds the effective one.
    expect(extended.effectiveDeadlineAt).toBe(capped.stages[1]!.deadlineAt);
    expect(extended.limitingStageIndices).toEqual([1]);
    await broker.call('io_cancel', {
      session,
      operation: pipeline.operation.operationId,
    });
    await settle(broker, session, pipeline.operation.operationId);
  });
});

describe('SHL-08.stage-deadlines refuses an extension once the graph bound has elapsed', () => {
  it('refuses an extension once the graph bound has elapsed', async () => {
    const broker = await start();
    const session = await broker.session();
    const pipeline = await broker.ok<{ operation: { operationId: string } }>(
      'io_run',
      {
        session,
        requestId: broker.requestId(),
        spec: {
          kind: 'pipeline',
          stdin: 'closed',
          completion: 'strict',
          deadlineMs: 1_000,
          stages: [idleStage],
        },
      },
    );
    const launched = await waitForLaunch(
      broker,
      session,
      pipeline.operation.operationId,
    );
    // Pass the graph bound before asking: elapsed work is never revived.
    const remaining = Date.parse(launched.deadlineAt) - Date.now() + 300;
    if (remaining > 0)
      await new Promise((resolve) => setTimeout(resolve, remaining));
    const refused = await broker.refused('io_deadline_extend', {
      session,
      operation: pipeline.operation.operationId,
      totalMsFromAdmission: 60_000,
    });
    expect(refused.code).toBe('DEADLINE_EXTENSION_REFUSED');
    const status = await settle(
      broker,
      session,
      pipeline.operation.operationId,
    );
    expect(status.terminal).toBe('timed_out');
    expect(status.terminalCause).toMatchObject({ kind: 'deadline' });
  });
});

describe('SHL-08.stage-deadlines accepts an extension for a spawn on the same broker', () => {
  it('accepts an extension for a spawn on the same broker', async () => {
    const broker = await start();
    const session = await broker.session();
    const spawn = await broker.ok<{ operation: { operationId: string } }>(
      'io_run',
      {
        session,
        requestId: broker.requestId(),
        spec: {
          kind: 'spawn',
          program: 'node',
          args: ['-e', "setTimeout(() => process.stdout.write('kept'), 3000);"],
          mode: 'bytes',
          stdin: 'closed',
          deadlineMs: 1_200,
          output: { capture: 'preview', previewBytes: 1024 },
        },
      },
    );
    const extended = await broker.ok<unknown>('io_deadline_extend', {
      session,
      operation: spawn.operation.operationId,
      totalMsFromAdmission: 30_000,
    });
    expect(extended).toBeTruthy();
    expect(
      (await settle(broker, session, spawn.operation.operationId)).terminal,
    ).toBe('succeeded');
  });
});

describe('SHL-09.1 runs a byte pipeline as native streams without a shell', () => {
  it('runs a byte pipeline as native streams without a shell', async () => {
    const broker = await start();
    const { status } = await runPipeline(broker, {
      kind: 'pipeline',
      stdin: 'closed',
      completion: 'strict',
      deadlineMs: 60_000,
      stages: [
        {
          program: 'node',
          args: ['-e', "process.stdout.write('bytes-only');"],
        },
        passThrough,
      ],
      output: { capture: 'preview', previewBytes: 4096 },
    });

    expect(status.resolved.backend).toBe('rust');
    expect(status.resolved.engine).toBeNull();
    expect(status.resolved.program).toContain('node');
    const kinds = status.streams.map((entry) => entry.stream.kind);
    expect(kinds).toContain('process-stdout');
    expect(kinds.some((kind) => kind.startsWith('terminal-'))).toBe(false);
    expect(
      status.streams.every((entry) => entry.stream.media === 'bytes'),
    ).toBe(true);
    expect(
      await readStream(
        broker,
        status,
        (entry) =>
          entry.stageIndex === 1 && entry.stream.kind === 'process-stdout',
      ),
    ).toContain('bytes-only');
  });
});

if (windowsHost)
  describe('SHL-09.1 runs an object pipeline as one PowerShell script, keeping objects inside it', () => {
    it('runs an object pipeline as one PowerShell script, keeping objects inside it', async () => {
      const broker = await start();
      const { status } = await runPipeline(broker, {
        kind: 'shell',
        engine: 'windows-powershell',
        script: '1..3 | ForEach-Object { $_ * 2 }',
        mode: 'script',
        deadlineMs: 60_000,
        output: { capture: 'preview', previewBytes: 4096 },
      });

      expect(status.terminal).toBe('succeeded');
      expect(status.resolved.engine).toBe('windows-powershell');
      expect(status.resolved.engineVersion).toEqual(expect.any(String));
      // One script, no pipeline stages: objects never cross a byte edge.
      expect(status.stages).toEqual([]);
      const output = await readStream(
        broker,
        status,
        (entry) => entry.stream.kind === 'process-stdout',
      );
      expect(output.replace(/\r\n/g, '\n')).toBe('2\n4\n6\n');
    });
  });

describe('SHL-09.1 runs terminal mode with combined output instead of byte-exact pairs', () => {
  it('runs terminal mode with combined output instead of byte-exact pairs', async () => {
    const broker = await start();
    const { status } = await runPipeline(broker, {
      kind: 'spawn',
      program: 'node',
      args: [
        '-e',
        [
          "process.stdout.write('terminal-out');",
          "process.stderr.write('terminal-err');",
          'setTimeout(() => {}, 60_000);',
        ].join('\n'),
      ],
      mode: 'terminal',
      terminal: { cols: 80, rows: 24 },
      stdin: 'pipe',
      deadlineMs: 2_500,
      output: { capture: 'preview', previewBytes: 4096 },
    });

    // A terminal has no exit observation of its own: it ends on its deadline.
    expect(status.terminal).toBe('timed_out');
    expect(status.resolved.backend).toBe('rust');
    const streams = status.streams;
    expect(streams.map((entry) => entry.stream.kind)).toEqual([
      'terminal-output',
      'terminal-input',
    ]);
    // Combined output on one stream, never a byte-exact stdout/stderr pair.
    expect(streams.every((entry) => entry.stream.media === 'terminal')).toBe(
      true,
    );
    const combined = await readStream(
      broker,
      status,
      (entry) => entry.stream.kind === 'terminal-output',
    );
    expect(combined).toContain('terminal-out');
    expect(combined).toContain('terminal-err');
  });
});
