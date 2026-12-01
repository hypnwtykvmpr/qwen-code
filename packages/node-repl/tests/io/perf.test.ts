/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * ACCEPTANCE PERF-06.1 and PERF-10.1: real-client task cost and the
 * complete-workflow budget, measured through the forwarding hub.
 *
 * Every task and every workflow sample is driven by a real downstream MCP
 * client that reaches the broker through the hub fixture, so the broker sees one
 * upstream session while the client keeps its own tool-call sequence. The cost
 * table and the block records are written under the package scratch directory
 * as the case evidence.
 *
 * PERF-06.1 asserts the per-task cost table, no duplicate output on a repeated
 * wait, and the default preview bound. PERF-10.1 runs the measured
 * legacy-versus-candidate comparison with sample counts from the frozen workflow
 * manifest; the checked-in defaults are the calibration size (2 warmups, 3
 * blocks of 5), never a qualification campaign.
 */

import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterEach, describe, expect, it } from 'vitest';

import {
  blockP95s,
  budgetAllowance,
  nearestRankP95,
  toolCallCount,
  withinBudget,
  WORKFLOW_EVENTS,
} from '../../scripts/perf-budget.mjs';
import { startForwardingHub, type ForwardingHub } from './fixtures/hub/hub.js';

const PACKAGE = path.resolve(
  path.dirname(fileURLToPath(import.meta.url)),
  '..',
  '..',
);
const WORKFLOW_MANIFEST = path.resolve(
  PACKAGE,
  '..',
  '..',
  'benchmarks',
  'perf-workflows.json',
);
const EVIDENCE = path.join(PACKAGE, '.private', 'tmp', 'perf-evidence');

const hubs: ForwardingHub[] = [];

async function hub(): Promise<ForwardingHub> {
  const started = await startForwardingHub({ labels: ['client'] });
  hubs.push(started);
  return started;
}

afterEach(async () => {
  for (const started of hubs.splice(0)) await started.dispose();
});

interface PreviewStream {
  name: string;
  text: string;
  renderedText: string | null;
}

interface RunReply {
  operation: { operationId: string };
  output?: { streams: PreviewStream[] };
}

interface WaitReply {
  status: { terminal: unknown; cleanupComplete: boolean; version: number };
  output?: { streams: PreviewStream[] };
  cursor?: { stdout: number; stderr: number };
  changed?: boolean;
}

const shell = (script: string) => ({
  kind: 'shell',
  engine: 'pwsh',
  script,
  mode: 'script',
});

function evidenceFile(name: string): string {
  const directory = path.join(
    EVIDENCE,
    new Date().toISOString().replace(/[:.]/g, '-'),
  );
  fs.mkdirSync(directory, { recursive: true });
  return path.join(directory, name);
}

async function settle(
  hubInstance: ForwardingHub,
  session: string,
  operation: string,
): Promise<WaitReply> {
  let version: number | undefined;
  for (let attempt = 0; attempt < 80; attempt += 1) {
    const waited = await hubInstance
      .byLabel('client')
      .call<WaitReply>('io_wait', {
        session,
        operation,
        maxWaitMs: 2_000,
        ...(version === undefined ? {} : { afterVersion: version }),
      });
    if (!waited.ok) throw new Error(`io_wait failed: ${waited.error.code}`);
    version = waited.result.status.version;
    if (
      waited.result.status.terminal !== null &&
      waited.result.status.cleanupComplete
    )
      return waited.result;
  }
  throw new Error('operation ' + operation + ' never settled');
}

function outputBytes(reply: RunReply | WaitReply): number {
  return (reply.output?.streams ?? []).reduce(
    (total, stream) => total + Buffer.byteLength(stream.text, 'utf8'),
    0,
  );
}

interface TaskCost {
  readonly task: string;
  readonly wallMs: number;
  readonly toolCalls: number;
  readonly outputBytes: number;
}

/** One client workflow sample through the hub, with its real call sequence. */
async function clientTask(
  hubInstance: ForwardingHub,
  task: string,
  script: string,
  expected: string,
): Promise<TaskCost> {
  const client = hubInstance.byLabel('client');
  const session = await hubInstance.session('client');
  const calls: string[] = ['io_run'];
  const startedAt = performance.now();
  const run = await client.call<RunReply>('io_run', {
    session,
    requestId: hubInstance.requestId(),
    spec: shell(script),
    waitMs: 500,
  });
  if (!run.ok) throw new Error(`io_run failed: ${run.error.code}`);
  const operation = run.result.operation.operationId;
  let waited = await client.call<WaitReply>('io_wait', {
    session,
    operation,
    maxWaitMs: 5_000,
  });
  if (!waited.ok) throw new Error(`io_wait failed: ${waited.error.code}`);
  calls.push('io_wait');
  while (
    waited.result.status.terminal === null &&
    !(waited.result.output?.streams ?? []).some((stream) =>
      stream.text.includes(expected),
    )
  ) {
    waited = await client.call<WaitReply>('io_wait', {
      session,
      operation,
      maxWaitMs: 5_000,
      afterVersion: waited.result.status.version,
    });
    if (!waited.ok) throw new Error(`io_wait failed: ${waited.error.code}`);
    calls.push('io_wait');
  }
  await settle(hubInstance, session, operation);
  const read = await client.call<{ data: string }>('io_read', {
    session,
    selector: { operation, streamNumber: 1, direction: 'out' },
    cursor: 0,
    maxBytes: 65_536,
    decoder: 'utf-8',
  });
  if (!read.ok) throw new Error(`io_read failed: ${read.error.code}`);
  calls.push('io_read');
  expect(read.result.data).toContain(expected);
  return {
    task,
    wallMs: performance.now() - startedAt,
    toolCalls: toolCallCount(calls),
    outputBytes: Buffer.byteLength(read.result.data, 'utf8'),
  };
}

describe('PERF-06.1 real-client task cost', () => {
  it('reports wall time, tool calls and output bytes for each hub task', async () => {
    const h = await hub();
    const tasks: Array<[string, string, string]> = [
      [
        'quick git status',
        'git init --quiet; git status --short; git rev-parse --is-inside-work-tree',
        'true',
      ],
      [
        'one-second build',
        'Start-Sleep -Milliseconds 1000; Write-Output BUILD-OK',
        'BUILD-OK',
      ],
      [
        'quiet long job',
        'Start-Sleep -Milliseconds 1200; Write-Output QUIET-DONE',
        'QUIET-DONE',
      ],
      [
        'one output line',
        'Start-Sleep -Milliseconds 300; Write-Output READY',
        'READY',
      ],
    ];
    const costs: TaskCost[] = [];
    for (const [task, script, expected] of tasks)
      costs.push(await clientTask(h, task, script, expected));

    // Bulk artifact through the same client and hub.
    const client = h.byLabel('client');
    const session = await h.session('client');
    const bulkStarted = performance.now();
    const bulkRun = await client.call<RunReply>('io_run', {
      session,
      requestId: h.requestId(),
      spec: {
        ...shell("'z' * 65536"),
        output: { capture: 'artifact', digest: 'sha-256' },
      },
      waitMs: 500,
    });
    if (!bulkRun.ok)
      throw new Error(`bulk io_run failed: ${bulkRun.error.code}`);
    const bulkSettled = await settle(
      h,
      session,
      bulkRun.result.operation.operationId,
    );
    const bulk = await client.call<{ data: string }>('io_read', {
      session,
      selector: {
        operation: bulkRun.result.operation.operationId,
        streamNumber: 1,
        direction: 'out',
      },
      cursor: 0,
      maxBytes: 65_536,
      decoder: 'utf-8',
    });
    if (!bulk.ok) throw new Error(`bulk io_read failed: ${bulk.error.code}`);
    costs.push({
      task: 'bulk artifact',
      wallMs: performance.now() - bulkStarted,
      toolCalls: toolCallCount(['io_run', 'io_wait', 'io_read']),
      outputBytes: Buffer.byteLength(bulk.result.data, 'utf8'),
    });

    for (const cost of costs) {
      expect(Number.isFinite(cost.wallMs)).toBe(true);
      expect(cost.wallMs).toBeGreaterThan(0);
      expect(cost.toolCalls).toBeGreaterThanOrEqual(2);
      expect(cost.outputBytes).toBeGreaterThan(0);
    }
    expect(costs.map((cost) => cost.task)).toEqual([
      'quick git status',
      'one-second build',
      'quiet long job',
      'one output line',
      'bulk artifact',
    ]);
    expect(costs[2]!.wallMs).toBeGreaterThan(1000);

    // The cost table is the case evidence.
    const table = evidenceFile('perf-06.1-costs.json');
    fs.writeFileSync(
      table,
      `${JSON.stringify(
        {
          criterionId: 'PERF-06.1',
          transport: 'forwarding hub, one upstream session',
          tasks: costs,
        },
        null,
        2,
      )}\n`,
    );
    expect(fs.statSync(table).size).toBeGreaterThan(0);

    // A repeated wait at the settled cursor returns no duplicated payload.
    const idle = await client.call<WaitReply>('io_wait', {
      session,
      operation: bulkRun.result.operation.operationId,
      cursor: bulkSettled.cursor,
      maxWaitMs: 100,
    });
    if (!idle.ok) throw new Error(`idle wait failed: ${idle.error.code}`);
    expect(outputBytes(idle.result)).toBe(0);
    for (const stream of idle.result.output?.streams ?? [])
      expect(stream.text).toBe('');
  }, 120_000);

  it('never dumps 256 KiB from a default call', async () => {
    const h = await hub();
    const client = h.byLabel('client');
    const session = await h.session('client');
    const run = await client.call<RunReply>('io_run', {
      session,
      requestId: h.requestId(),
      spec: shell("'y' * 262144"),
      waitMs: 1_000,
    });
    if (!run.ok) throw new Error(`io_run failed: ${run.error.code}`);
    expect(outputBytes(run.result)).toBeLessThanOrEqual(8192);
    const waited = await client.call<WaitReply>('io_wait', {
      session,
      operation: run.result.operation.operationId,
      maxWaitMs: 5_000,
    });
    if (!waited.ok) throw new Error(`io_wait failed: ${waited.error.code}`);
    expect(outputBytes(waited.result)).toBeLessThanOrEqual(8192);
    await settle(h, session, run.result.operation.operationId);
  }, 120_000);
});

interface WorkflowManifest {
  workflowId: string;
  script: string;
  completionEvent: string;
  pollCadenceMs: number;
  warmups: number;
  blocks: number;
  samplesPerBlock: number;
  variants: { legacy: string; candidate: string };
}

interface WorkflowSample {
  readonly variant: 'legacy' | 'candidate';
  readonly block: number;
  readonly index: number;
  readonly wallMs: number;
  readonly toolCalls: number;
  readonly bytes: number;
}

/** The legacy client workflow: short waits at a fixed cadence. */
async function pollStatusSample(
  h: ForwardingHub,
  manifest: WorkflowManifest,
): Promise<WorkflowSample> {
  const client = h.byLabel('client');
  const session = await h.session('client');
  const calls: string[] = ['io_run'];
  const started = performance.now();
  const run = await client.call<RunReply>('io_run', {
    session,
    requestId: h.requestId(),
    spec: shell(manifest.script),
    // The polling variant asks for the smallest accepted immediate return.
    waitMs: 1,
  });
  if (!run.ok) throw new Error(`io_run failed: ${run.error.code}`);
  const operation = run.result.operation.operationId;
  let version: number | undefined;
  let terminal: unknown = null;
  // The baseline polls with short fixed-cadence waits; the candidate blocks.
  for (let attempt = 0; attempt < 200; attempt += 1) {
    const waited = await client.call<WaitReply>('io_wait', {
      session,
      operation,
      maxWaitMs: manifest.pollCadenceMs,
      ...(version === undefined ? {} : { afterVersion: version }),
    });
    calls.push('io_wait');
    if (!waited.ok) throw new Error(`io_wait failed: ${waited.error.code}`);
    version = waited.result.status.version;
    terminal = waited.result.status.terminal;
    if (terminal !== null) break;
  }
  expect(terminal).not.toBeNull();
  await settle(h, session, operation);
  const read = await client.call<{ data: string }>('io_read', {
    session,
    selector: { operation, streamNumber: 1, direction: 'out' },
    cursor: 0,
    maxBytes: 65_536,
    decoder: 'utf-8',
  });
  if (!read.ok) throw new Error(`io_read failed: ${read.error.code}`);
  calls.push('io_read');
  return {
    variant: 'legacy',
    block: -1,
    index: -1,
    wallMs: performance.now() - started,
    toolCalls: toolCallCount(calls),
    bytes: Buffer.byteLength(read.result.data, 'utf8'),
  };
}

/** The candidate client workflow: one blocking wait with a version fence. */
async function waitVersionSample(
  h: ForwardingHub,
  manifest: WorkflowManifest,
): Promise<WorkflowSample> {
  const client = h.byLabel('client');
  const session = await h.session('client');
  const calls: string[] = ['io_run'];
  const started = performance.now();
  const run = await client.call<RunReply>('io_run', {
    session,
    requestId: h.requestId(),
    spec: shell(manifest.script),
    waitMs: 500,
  });
  if (!run.ok) throw new Error(`io_run failed: ${run.error.code}`);
  const operation = run.result.operation.operationId;
  let version: number | undefined;
  let terminal: unknown = null;
  for (let attempt = 0; attempt < 20; attempt += 1) {
    const waited = await client.call<WaitReply>('io_wait', {
      session,
      operation,
      maxWaitMs: 5_000,
      ...(version === undefined ? {} : { afterVersion: version }),
    });
    calls.push('io_wait');
    if (!waited.ok) throw new Error(`io_wait failed: ${waited.error.code}`);
    version = waited.result.status.version;
    terminal = waited.result.status.terminal;
    if (terminal !== null) break;
  }
  expect(terminal).not.toBeNull();
  await settle(h, session, operation);
  const read = await client.call<{ data: string }>('io_read', {
    session,
    selector: { operation, streamNumber: 1, direction: 'out' },
    cursor: 0,
    maxBytes: 65_536,
    decoder: 'utf-8',
  });
  if (!read.ok) throw new Error(`io_read failed: ${read.error.code}`);
  calls.push('io_read');
  return {
    variant: 'candidate',
    block: -1,
    index: -1,
    wallMs: performance.now() - started,
    toolCalls: toolCallCount(calls),
    bytes: Buffer.byteLength(read.result.data, 'utf8'),
  };
}

const VARIANTS = {
  legacy: pollStatusSample,
  candidate: waitVersionSample,
} as const;

describe('PERF-10.1 complete-workflow client budget', () => {
  it('measures legacy and candidate blocks through the hub at calibration size', async () => {
    const manifest = JSON.parse(
      fs.readFileSync(WORKFLOW_MANIFEST, 'utf8'),
    ) as WorkflowManifest;
    expect(manifest.blocks).toBeGreaterThanOrEqual(1);
    expect(manifest.samplesPerBlock).toBeGreaterThanOrEqual(1);
    expect(WORKFLOW_EVENTS).toEqual(['start', 'useful-output', 'completion']);

    const h = await hub();
    const samples: Record<'legacy' | 'candidate', WorkflowSample[]> = {
      legacy: [],
      candidate: [],
    };
    for (const variant of ['legacy', 'candidate'] as const)
      for (let index = 0; index < manifest.warmups; index += 1) {
        const warm = await VARIANTS[variant](h, manifest);
        expect(warm.wallMs).toBeGreaterThan(0);
      }

    const blocks: Record<'legacy' | 'candidate', number[][]> = {
      legacy: [],
      candidate: [],
    };
    for (let block = 0; block < manifest.blocks; block += 1) {
      // Each block is independently ordered: the variant that starts changes
      // per block so a fixed warm/cache order cannot favour one side.
      const order =
        block % 2 === 0
          ? (['legacy', 'candidate'] as const)
          : (['candidate', 'legacy'] as const);
      for (const variant of order) {
        const blockSamples: number[] = [];
        for (let index = 0; index < manifest.samplesPerBlock; index += 1) {
          const sample = await VARIANTS[variant](h, manifest);
          samples[variant].push({ ...sample, block, index });
          blockSamples.push(sample.wallMs);
        }
        blocks[variant].push(blockSamples);
      }
    }

    const legacyP95s = blockP95s(blocks.legacy);
    const candidateP95s = blockP95s(blocks.candidate);
    expect(legacyP95s).toHaveLength(manifest.blocks);
    expect(candidateP95s).toHaveLength(manifest.blocks);
    for (const value of [...legacyP95s, ...candidateP95s])
      expect(value).toBeGreaterThan(0);

    const verdicts = legacyP95s.map((legacyP95, index) => ({
      block: index,
      legacyP95,
      candidateP95: candidateP95s[index] as number,
      allowanceMs: budgetAllowance(legacyP95),
      withinBudget: withinBudget(legacyP95, candidateP95s[index] as number),
    }));

    // The deterministic tool-call count: the candidate workflow never issues
    // more calls than the polling baseline for the same completion.
    const callCount = (variant: 'legacy' | 'candidate') =>
      samples[variant].map((sample) => sample.toolCalls);
    const legacyCalls = Math.max(...callCount('legacy'));
    const candidateCalls = Math.max(...callCount('candidate'));
    expect(candidateCalls).toBeLessThanOrEqual(legacyCalls);

    const record = evidenceFile('perf-10.1-blocks.json');
    fs.writeFileSync(
      record,
      `${JSON.stringify(
        {
          criterionId: 'PERF-10.1',
          role: 'calibration',
          transport: 'forwarding hub, one upstream session',
          workflowId: manifest.workflowId,
          completionEvent: manifest.completionEvent,
          warmups: manifest.warmups,
          blocks: manifest.blocks,
          samplesPerBlock: manifest.samplesPerBlock,
          variants: manifest.variants,
          samples,
          blockP95s: {
            legacy: legacyP95s,
            candidate: candidateP95s,
          },
          verdicts,
          uncertainty:
            'calibration size only; a qualification run widens the blocks and binds a frozen set',
        },
        null,
        2,
      )}\n`,
    );
    expect(fs.statSync(record).size).toBeGreaterThan(0);
  }, 180_000);

  it('summarizes each block by nearest rank and applies the fixed allowance', () => {
    // Nearest rank: ceil(0.95 * n).
    expect(nearestRankP95([...Array(100).keys()].map((i) => i + 1))).toBe(95);
    expect(nearestRankP95([...Array(101).keys()].map((i) => i + 1))).toBe(96);
    expect(nearestRankP95([])).toBeNull();

    // Blocks are summarized independently; changing one block changes only
    // that block result.
    const blocks = [
      [1, 2, 3, 4, 5],
      [100, 200, 300, 400, 500],
      [7, 7, 7, 7, 7],
    ];
    expect(blockP95s(blocks)).toEqual([5, 500, 7]);
    const changed = blockP95s([blocks[0], [900, 900, 900, 900, 900]]);
    expect(changed[0]).toBe(blockP95s(blocks)[0]);
    expect(changed[1]).not.toBe(blockP95s(blocks)[1]);

    // candidate <= legacy + max(5 ms, 10% of legacy p95).
    expect(budgetAllowance(100)).toBe(10);
    expect(budgetAllowance(20)).toBe(5);
    expect(withinBudget(100, 110)).toBe(true);
    expect(withinBudget(100, 110.01)).toBe(false);
    expect(withinBudget(20, 25)).toBe(true);
    expect(withinBudget(20, 26)).toBe(false);
    expect(toolCallCount(['io_run', 'io_wait', 'io_read'])).toBe(3);
    expect(toolCallCount(['io_status', 'session_open'])).toBe(0);
    expect(WORKFLOW_EVENTS).toEqual(['start', 'useful-output', 'completion']);
  });
});
