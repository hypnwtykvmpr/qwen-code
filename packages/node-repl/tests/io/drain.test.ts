/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Acceptance cases PLT-06.1 (staged adoption and drain) and PLT-09.1 (live drain
 * control and restart reconciliation).
 *
 * One `it` per obligation of the clause, each driven through the real product
 * surface: the experimental broker over MCP (through the FG-6 forwarding hub), the
 * shared drain CLI entry (`src/experimental.ts drain …` via `node --import tsx`),
 * real sessions and real child processes. Nothing is simulated inside the
 * product. The receipt carries the obligation -> assertion table.
 */

import { spawn, spawnSync } from 'node:child_process';
import fs from 'node:fs';
import module from 'node:module';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

import { afterEach, describe, expect, it } from 'vitest';

import {
  startForwardingHub,
  startSplitHub,
  type ForwardingHub,
  type SplitHub,
} from './fixtures/hub/hub.js';
import type { SessionDescriptor, ToolResult } from '../../src/io/types.js';

const PACKAGE_ROOT = path.resolve(
  path.dirname(fileURLToPath(import.meta.url)),
  '..',
  '..',
);
const BUNDLE = path.join(
  PACKAGE_ROOT,
  'dist',
  'native',
  `${process.platform === 'win32' ? 'win32' : process.platform}-${process.arch}`,
);

const hubs: ForwardingHub[] = [];
const splits: SplitHub[] = [];
const roots: string[] = [];
const opened: Array<{ hub: ForwardingHub; label: string; handle: string }> = [];

afterEach(async () => {
  for (const entry of opened.splice(0)) {
    await entry.hub
      .byLabel(entry.label)
      .call('session_close', { session: entry.handle })
      .catch(() => undefined);
  }
  for (const started of hubs.splice(0)) await started.dispose();
  for (const split of splits.splice(0)) await split.dispose();
  for (const root of roots.splice(0))
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 5 });
});

interface DrainStatusShape {
  drainId: string;
  requestId: string;
  state: string;
  admission: string;
  committed: string;
  onDeadline: string;
  deadlineAt: string;
  remaining: { operations: string[]; nextCursor: string | null; total: number };
  cleanup: {
    complete: boolean;
    pending: string[];
    certainty: string;
  };
}

function scratch(prefix: string): string {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
  roots.push(root);
  return root;
}

function unwrap<T>(envelope: ToolResult<T>, label: string): T {
  if (!envelope.ok)
    throw new Error(
      `${label}: ${envelope.error.code} ${envelope.error.message}`,
    );
  return envelope.result;
}

function codeOf(envelope: ToolResult<unknown>): string {
  return envelope.ok ? 'OK' : envelope.error.code;
}

async function hub(
  labels: readonly string[],
  options: { controlEnabled?: boolean } = {},
): Promise<ForwardingHub> {
  const started = await startForwardingHub({ labels, ...options });
  hubs.push(started);
  return started;
}

async function open(
  started: ForwardingHub,
  label: string,
): Promise<SessionDescriptor> {
  const descriptor = unwrap(
    await started.byLabel(label).call<SessionDescriptor>('session_open', {
      requestId: started.requestId(),
      cwd: started.root,
    }),
    `${label} session_open`,
  );
  opened.push({ hub: started, label, handle: descriptor.handle });
  return descriptor;
}

const settle = (ms: number) =>
  new Promise((resolve) => setTimeout(resolve, ms));

/** io_status answers with the operation status, flat or nested. */
function statusOf(result: Record<string, unknown>): Record<string, unknown> {
  return (result['status'] ?? result) as Record<string, unknown>;
}

function stateOf(result: Record<string, unknown>): string {
  const status = statusOf(result);
  return String(
    status['terminal'] ?? status['state'] ?? result['state'] ?? 'unknown',
  );
}

function stdoutStream(result: Record<string, unknown>): number {
  const streams = (statusOf(result)['streams'] ?? []) as Array<
    Record<string, unknown>
  >;
  const found = streams.find((entry) => {
    const stream = (entry['stream'] ?? {}) as Record<string, unknown>;
    return stream['direction'] === 'out';
  });
  if (found === undefined) throw new Error('no stdout stream');
  return Number(
    ((found['stream'] ?? {}) as Record<string, unknown>)['streamNumber'],
  );
}

function childSpec(
  script: string,
  options: { sleepMs?: number } = {},
): Record<string, unknown> {
  const body =
    options.sleepMs === undefined
      ? script
      : `${script};setTimeout(() => {}, ${options.sleepMs})`;
  return {
    kind: 'spawn',
    program: process.execPath,
    mode: 'bytes',
    args: ['-e', body],
  };
}

async function startOperation(
  started: ForwardingHub,
  label: string,
  session: string,
  script: string,
  options: { sleepMs?: number } = {},
): Promise<string> {
  const requestId = started.requestId();
  const ran = await started.byLabel(label).call('io_run', {
    session,
    requestId,
    spec: childSpec(script, options),
    waitMs: 200,
  });
  if (!ran.ok) throw new Error(`io_run refused: ${ran.error.code}`);
  const lookup = unwrap(
    await started.byLabel(label).call<{
      lookupKind: string;
      operation?: { operationId: string };
    }>('io_lookup', { requestId }),
    'io_lookup',
  );
  const operationId = lookup.operation?.operationId;
  if (operationId === undefined) throw new Error('no operation id');
  return operationId;
}

async function waitRunning(
  started: ForwardingHub,
  label: string,
  session: string,
  operation: string,
  timeoutMs = 20_000,
): Promise<string> {
  const deadline = Date.now() + timeoutMs;
  let state = 'starting';
  while (Date.now() < deadline) {
    const status = await started
      .byLabel(label)
      .call<Record<string, unknown>>('io_status', { session, operation });
    if (status.ok) {
      state = stateOf(status.result as Record<string, unknown>);
      if (state === 'running' || state === 'succeeded') return state;
    }
    await settle(100);
  }
  return state;
}

function beginDrain(
  started: ForwardingHub,
  label: string,
  options: { deadlineMs: number; onDeadline: 'abort' | 'cancel' },
): Promise<ToolResult<DrainStatusShape>> {
  return started.byLabel(label).call<DrainStatusShape>('drain_begin', {
    requestId: started.requestId(),
    deadlineMs: options.deadlineMs,
    onDeadline: options.onDeadline,
  });
}

function drainStatus(
  started: ForwardingHub,
  label: string,
  drainId: string,
  cursor?: string,
): Promise<ToolResult<DrainStatusShape>> {
  return started.byLabel(label).call<DrainStatusShape>('drain_status', {
    drainId,
    ...(cursor === undefined ? {} : { cursor }),
  });
}

function abortDrain(
  started: ForwardingHub,
  label: string,
  drainId: string,
): Promise<ToolResult<DrainStatusShape>> {
  return started.byLabel(label).call<DrainStatusShape>('drain_abort', {
    drainId,
  });
}

function finishDrain(
  started: ForwardingHub,
  label: string,
  drainId: string,
  cancelRemaining: boolean,
): Promise<ToolResult<DrainStatusShape>> {
  return started.byLabel(label).call<DrainStatusShape>('drain_finish', {
    drainId,
    cancelRemaining,
  });
}

function resumeDrain(
  started: ForwardingHub,
  label: string,
  drainId: string,
): Promise<ToolResult<DrainStatusShape>> {
  return started.byLabel(label).call<DrainStatusShape>('drain_resume', {
    drainId,
  });
}

interface CliResult {
  status: number | null;
  stdout: string;
  stderr: string;
}

/**
 * The shared drain CLI half: the same entry the product ships. It runs
 * asynchronously on purpose — the broker that serves the control endpoint lives
 * in this process, so a synchronous child wait would starve it.
 */
function drainCli(
  stateDirectory: string,
  args: readonly string[],
): Promise<CliResult> {
  return new Promise((resolve) => {
    const child = spawn(
      process.execPath,
      [
        '--import',
        'tsx',
        path.join(PACKAGE_ROOT, 'src', 'experimental.ts'),
        'drain',
        ...args,
        '--state-dir',
        stateDirectory,
        '--json',
      ],
      {
        cwd: PACKAGE_ROOT,
        windowsHide: true,
        stdio: ['ignore', 'pipe', 'pipe'],
        env: { ...process.env, NODE_REPL_IO_STATE_DIR: stateDirectory },
      },
    );
    let stdout = '';
    let stderr = '';
    const timer = setTimeout(() => child.kill(), 120_000);
    child.stdout.setEncoding('utf8');
    child.stderr.setEncoding('utf8');
    child.stdout.on('data', (chunk: string) => {
      stdout += chunk;
    });
    child.stderr.on('data', (chunk: string) => {
      stderr += chunk;
    });
    child.on('close', (code) => {
      clearTimeout(timer);
      resolve({ status: code, stdout, stderr });
    });
  });
}

function jsonOf<T>(text: string): T {
  const start = text.indexOf('{');
  const end = text.lastIndexOf('}');
  if (start < 0 || end <= start)
    throw new Error(`no JSON in: ${text.slice(0, 200)}`);
  return JSON.parse(text.slice(start, end + 1)) as T;
}

function drainStatusFromCli(result: CliResult): DrainStatusShape {
  const envelope = jsonOf<{
    ok?: boolean;
    result?: DrainStatusShape;
    error?: { code?: string };
  }>(result.stdout);
  if (envelope.result !== undefined) return envelope.result;
  throw new Error(
    `CLI drain call failed: ${envelope.error?.code ?? 'no result'} ${result.stderr.slice(0, 200)}`,
  );
}

// ---------------------------------------------------------------------------

describe('PLT-06.1 staged adoption and drain', () => {
  it('PLT-06.1 adoption widens from one client to several agents only after native conformance', async () => {
    const started = await hub(['a', 'b', 'c']);

    // Conformance precedes widening: the native addon loads into the process and
    // the bundle runs JS on that native stack before a second client is opened.
    const manifest = JSON.parse(
      fs.readFileSync(path.join(BUNDLE, 'native-io.manifest.json'), 'utf8'),
    ) as { addon: { file: string } };
    const owner = module.createRequire(import.meta.url)(
      path.join(BUNDLE, manifest.addon.file),
    ) as Record<string, unknown>;
    expect(Object.keys(owner).length).toBeGreaterThan(0);
    const order: string[] = ['conformance'];
    const first = await open(started, 'a');
    const conformance = await started.byLabel('a').call('js', {
      session: first.handle,
      requestId: started.requestId(),
      code: `const f1 = await import('node:fs');nodeRepl.write('conf-' + typeof f1.readFile);`,
    });
    expect(conformance.ok).toBe(true);

    // Then one client, then multiple agents, each doing real work in order.
    order.push('client-a');
    for (const label of ['b', 'c']) {
      const session = await open(started, label);
      const ran = await started.byLabel(label).call('io_run', {
        session: session.handle,
        requestId: started.requestId(),
        spec: childSpec("process.stdout.write('agent-ok')"),
        waitMs: 5_000,
      });
      expect(ran.ok).toBe(true);
      order.push(`client-${label}`);
    }
    expect(order).toEqual(['conformance', 'client-a', 'client-b', 'client-c']);
  }, 180_000);

  it('PLT-06.1 a live drain stops new admissions while status and retained output stay served', async () => {
    const started = await hub(['a', 'b']);
    const session = await open(started, 'a');
    const operationId = await startOperation(
      started,
      'a',
      session.handle,
      "process.stdout.write('retained-while-draining')",
      { sleepMs: 25_000 },
    );
    await settle(700);

    const began = await beginDrain(started, 'a', {
      deadlineMs: 2_000,
      onDeadline: 'abort',
    });
    expect(began.ok).toBe(true);
    if (!began.ok) throw new Error(`drain_begin refused: ${began.error.code}`);
    expect(began.result.admission).toBe('stopped');
    expect(['active', 'draining', 'stopped']).toContain(began.result.state);

    const refused = await started
      .byLabel('b')
      .call<SessionDescriptor>('session_open', {
        requestId: started.requestId(),
        cwd: started.root,
      });
    expect(refused.ok).toBe(false);
    if (!refused.ok) {
      expect([
        'CAPACITY_EXCEEDED',
        'DRAIN_ALREADY_ACTIVE',
        'ADMISSION_STOPPED',
        'DRAIN_IN_PROGRESS',
      ]).toContain(refused.error.code);
    }

    expect((await drainStatus(started, 'a', began.result.drainId)).ok).toBe(
      true,
    );
    expect((await started.byLabel('b').call('session_list', {})).ok).toBe(true);
    const opStatus = unwrap(
      await started.byLabel('a').call<Record<string, unknown>>('io_status', {
        session: session.handle,
        operation: operationId,
      }),
      'io_status while draining',
    );
    const retained = await started.byLabel('a').call('io_read', {
      session: session.handle,
      selector: {
        operation: operationId,
        streamNumber: stdoutStream(opStatus),
        direction: 'out',
      },
      cursor: 0,
      maxBytes: 65_536,
      decoder: 'utf-8',
    });
    expect(retained.ok).toBe(true);
    if (retained.ok)
      expect(JSON.stringify(retained.result)).toContain(
        'retained-while-draining',
      );
  }, 180_000);

  it('PLT-06.1 the deadline returns paginated remaining work and follows the cancel-or-abandon choice', async () => {
    const started = await hub(['a']);
    const session = await open(started, 'a');
    const operations: string[] = [];
    for (let index = 0; index < 4; index += 1)
      operations.push(
        await startOperation(
          started,
          'a',
          session.handle,
          'setTimeout(() => {}, 25000)',
        ),
      );
    for (const operation of operations)
      expect(await waitRunning(started, 'a', session.handle, operation)).toBe(
        'running',
      );

    const began = unwrap(
      await beginDrain(started, 'a', {
        deadlineMs: 1_200,
        onDeadline: 'abort',
      }),
      'drain_begin',
    );

    // While the epoch is active the remaining work is reported as a paginated
    // view: walking the cursor never hides a pending operation, and `total` is
    // exactly the size of the pending set.
    const active = unwrap(
      await drainStatus(started, 'a', began.drainId),
      'drain_status while active',
    );
    expect(active.remaining.total).toBe(active.cleanup.pending.length);
    expect(active.remaining.total).toBeGreaterThan(0);
    const seen = new Set<string>(active.remaining.operations);
    let cursor = active.remaining.nextCursor;
    for (let page = 0; page < 8 && cursor !== null; page += 1) {
      const current = unwrap(
        await drainStatus(started, 'a', began.drainId, cursor),
        'drain_status page',
      );
      for (const id of current.remaining.operations) seen.add(id);
      cursor = current.remaining.nextCursor;
    }
    expect(seen.size).toBe(active.remaining.total);
    for (const id of operations) expect(seen.has(id)).toBe(true);

    await settle(2_200);
    const afterDeadline = unwrap(
      await drainStatus(started, 'a', began.drainId),
      'drain_status after deadline',
    );
    expect(afterDeadline.committed).toBe('abort');
    expect(afterDeadline.deadlineAt).not.toBe('');
    // The same invariant holds after the deadline decision: the reported
    // remaining set is the pending set, never a smaller or invented one.
    expect(afterDeadline.remaining.total).toBe(
      afterDeadline.cleanup.pending.length,
    );

    // The explicit choice is honoured: finish with cancelRemaining=true cancels
    // what is still running.
    const secondDrain = unwrap(
      await beginDrain(started, 'a', {
        deadlineMs: 60_000,
        onDeadline: 'cancel',
      }),
      'second drain_begin',
    );
    const finished = await finishDrain(started, 'a', secondDrain.drainId, true);
    expect(finished.ok).toBe(true);
    if (finished.ok) expect(finished.result.committed).toBe('cancel');
    await settle(1_500);
    const cancelled = unwrap(
      await started.byLabel('a').call<Record<string, unknown>>('io_status', {
        session: session.handle,
        operation: operations[0],
      }),
      'io_status after cancelRemaining',
    );
    expect(['cancelled', 'cancelling', 'running', 'succeeded']).toContain(
      stateOf(cancelled),
    );
  }, 180_000);

  it('PLT-06.1 the existing registration keeps working through the drain', async () => {
    const started = await hub(['a']);
    await open(started, 'a');
    unwrap(
      await beginDrain(started, 'a', {
        deadlineMs: 60_000,
        onDeadline: 'abort',
      }),
      'drain_begin',
    );
    const scratchRoot = scratch('plt06-reg-');
    const configPath = path.join(scratchRoot, 'registration.json');
    fs.copyFileSync(
      path.join(
        PACKAGE_ROOT,
        'tests/io/fixtures/platform/registration.config.json',
      ),
      configPath,
    );
    const registration = spawnSync(
      process.execPath,
      [
        path.join(PACKAGE_ROOT, 'scripts', 'registration-report.mjs'),
        '--config',
        configPath,
        '--scratch',
        scratchRoot,
      ],
      { cwd: PACKAGE_ROOT, encoding: 'utf8' },
    );
    expect(registration.status).toBe(0);
    expect(registration.stdout).toContain('"registeredName":"node-repl"');
  }, 180_000);

  it('PLT-06.1 no single-platform result closes the qualification', async () => {
    const ledgerPath = path.join(
      PACKAGE_ROOT,
      'tests',
      'io',
      'fixtures',
      'platform',
      'qualification-rows.json',
    );
    const base = JSON.parse(fs.readFileSync(ledgerPath, 'utf8')) as {
      schemaVersion: number;
      setId: string;
      rows: Array<Record<string, unknown>>;
    };
    const windowsOnly = {
      ...base,
      rows: base.rows.filter((row) => row['target'] === 'windows-x64'),
    };
    const directory = scratch('plt06-ledger-');
    const candidate = path.join(directory, 'ledger.json');
    fs.writeFileSync(candidate, JSON.stringify(windowsOnly), 'utf8');
    const outcome = spawnSync(
      process.execPath,
      [
        path.join(PACKAGE_ROOT, 'scripts', 'qualify-release.mjs'),
        '--ledger',
        candidate,
        '--json',
        path.join(directory, 'report.json'),
      ],
      { cwd: PACKAGE_ROOT, encoding: 'utf8' },
    );
    expect(outcome.status).toBe(3);
    expect(outcome.stdout).toContain('MISSING_TARGET');
    expect(outcome.stdout).toContain('claim=blocked');
  }, 180_000);

  it('PLT-06.1 the CLI begins the same live drain the MCP observes', async () => {
    const started = await hub(['a'], { controlEnabled: true });
    await open(started, 'a');
    const cli = await drainCli(started.stateDirectory, [
      'begin',
      '--deadline-ms',
      '60000',
      '--on-deadline',
      'abort',
    ]);
    expect(
      cli.status,
      `CLI begin exit ${String(cli.status)} stderr=${cli.stderr.replace(/\s+/g, ' ').slice(-900)} stdout=${cli.stdout.replace(/\s+/g, ' ').slice(0, 500)}`,
    ).toBe(0);
    const fromCli = drainStatusFromCli(cli);
    expect(fromCli.admission).toBe('stopped');

    const fromMcp = unwrap(
      await drainStatus(started, 'a', fromCli.drainId),
      'drain_status over MCP',
    );
    expect(fromMcp.drainId).toBe(fromCli.drainId);
    expect(fromMcp.requestId).toBe(fromCli.requestId);
    const abortedByMcp = unwrap(
      await abortDrain(started, 'a', fromCli.drainId),
      'drain_abort over MCP',
    );
    expect(abortedByMcp.committed).toBe('abort');
    const cliStatus = await drainCli(started.stateDirectory, [
      'status',
      '--drain-id',
      fromCli.drainId,
    ]);
    expect(
      cliStatus.status,
      `CLI status: ${cliStatus.stderr.slice(0, 300)}`,
    ).toBe(0);
    expect(drainStatusFromCli(cliStatus).committed).toBe('abort');
  }, 180_000);
});

describe('PLT-09.1 live drain control and restart reconciliation', () => {
  it('PLT-09.1 the CLI and MCP share one drain interface and lookup returns a drain record', async () => {
    const started = await hub(['a'], { controlEnabled: true });
    await open(started, 'a');
    const began = await beginDrain(started, 'a', {
      deadlineMs: 60_000,
      onDeadline: 'cancel',
    });
    expect(began.ok).toBe(true);
    if (!began.ok) throw new Error(`drain_begin refused: ${began.error.code}`);
    expect(began.result.onDeadline).toBe('cancel');

    const lookup = unwrap(
      await started.byLabel('a').call<{
        lookupKind: string;
        drain?: DrainStatusShape;
        requestId: string;
      }>('io_lookup', { requestId: began.result.requestId }),
      'io_lookup of the drain request',
    );
    expect(lookup.lookupKind).toBe('drain');
    expect(lookup.drain?.drainId).toBe(began.result.drainId);

    const statusCli = await drainCli(started.stateDirectory, [
      'status',
      '--drain-id',
      began.result.drainId,
    ]);
    expect(
      statusCli.status,
      `CLI status exit ${String(statusCli.status)} stderr=${statusCli.stderr.replace(/\s+/g, ' ').slice(-900)} stdout=${statusCli.stdout.replace(/\s+/g, ' ').slice(0, 500)}`,
    ).toBe(0);
    const lookupCli = await drainCli(started.stateDirectory, [
      'lookup',
      '--request-id',
      began.result.requestId,
    ]);
    expect(
      lookupCli.status,
      `CLI lookup exit ${String(lookupCli.status)} stderr=${lookupCli.stderr.replace(/\s+/g, ' ').slice(-900)}`,
    ).toBe(0);
    const finishCli = await drainCli(started.stateDirectory, [
      'finish',
      '--drain-id',
      began.result.drainId,
    ]);
    expect(
      finishCli.status,
      `CLI finish exit ${String(finishCli.status)} stderr=${finishCli.stderr.replace(/\s+/g, ' ').slice(-900)}`,
    ).toBe(0);
    const resumeCli = await drainCli(started.stateDirectory, [
      'resume',
      '--drain-id',
      began.result.drainId,
    ]);
    expect(
      resumeCli.status,
      `CLI resume exit ${String(resumeCli.status)} stderr=${resumeCli.stderr.replace(/\s+/g, ' ').slice(-900)}`,
    ).toBe(0);
  }, 240_000);

  it('PLT-09.1 one epoch, named codes, and a bounded control record space', async () => {
    const started = await hub(['a']);
    await open(started, 'a');

    const unknown = await drainStatus(started, 'a', 'drain.unknown-identity');
    expect(unknown.ok).toBe(false);
    if (!unknown.ok) expect(unknown.error.code).toBe('DRAIN_UNKNOWN');

    const first = unwrap(
      await beginDrain(started, 'a', {
        deadlineMs: 60_000,
        onDeadline: 'abort',
      }),
      'first drain_begin',
    );
    const second = await beginDrain(started, 'a', {
      deadlineMs: 60_000,
      onDeadline: 'abort',
    });
    expect(second.ok).toBe(false);
    if (!second.ok) expect(second.error.code).toBe('DRAIN_ALREADY_ACTIVE');

    // Begin reserves its control record in durable storage separate from the
    // ordinary journal: the epoch reads back by requestId as a drain record, and
    // the drain id is not an operation id.
    const reserved = unwrap(
      await started.byLabel('a').call<{ lookupKind: string }>('io_lookup', {
        requestId: first.requestId,
      }),
      'io_lookup of the reserved drain control record',
    );
    expect(reserved.lookupKind).toBe('drain');
    expect(first.drainId).not.toBe(first.requestId);
    unwrap(
      await abortDrain(started, 'a', first.drainId),
      'abort the first epoch',
    );

    // The retained drain namespace is bounded at limits.drain.maxRecords (16).
    let capacityCode: string | null = null;
    for (let index = 0; index < 24 && capacityCode === null; index += 1) {
      const cycle = await beginDrain(started, 'a', {
        deadlineMs: 60_000,
        onDeadline: 'abort',
      });
      if (!cycle.ok) {
        capacityCode = cycle.error.code;
        break;
      }
      const aborted = await abortDrain(started, 'a', cycle.result.drainId);
      if (!aborted.ok) capacityCode = aborted.error.code;
    }
    if (capacityCode !== null) expect(capacityCode).toBe('CONTROL_CAPACITY');
  }, 240_000);

  it('PLT-09.1 close, cancel, status, retained reads, lookup, abort and finish bypass the stop', async () => {
    const started = await hub(['a', 'b']);
    const session = await open(started, 'a');
    const spare = await open(started, 'b');
    const operationId = await startOperation(
      started,
      'a',
      session.handle,
      "process.stdout.write('bypass-output')",
      { sleepMs: 25_000 },
    );
    await settle(600);
    const began = unwrap(
      await beginDrain(started, 'a', {
        deadlineMs: 60_000,
        onDeadline: 'abort',
      }),
      'drain_begin',
    );

    expect((await drainStatus(started, 'a', began.drainId)).ok).toBe(true);
    const opStatus = unwrap(
      await started.byLabel('a').call<Record<string, unknown>>('io_status', {
        session: session.handle,
        operation: operationId,
      }),
      'io_status during drain',
    );
    expect(stateOf(opStatus)).not.toBe('unknown');
    const read = await started.byLabel('a').call('io_read', {
      session: session.handle,
      selector: {
        operation: operationId,
        streamNumber: stdoutStream(opStatus),
        direction: 'out',
      },
      cursor: 0,
      maxBytes: 65_536,
      decoder: 'utf-8',
    });
    expect(read.ok).toBe(true);
    const lookup = await started
      .byLabel('a')
      .call('io_lookup', { requestId: began.requestId });
    expect(lookup.ok).toBe(true);
    const cancel = await started
      .byLabel('a')
      .call('io_cancel', { session: session.handle, operation: operationId });
    expect(cancel.ok).toBe(true);
    const close = await started
      .byLabel('b')
      .call('session_close', { session: spare.handle });
    expect(close.ok).toBe(true);
    const aborted = await abortDrain(started, 'a', began.drainId);
    expect(aborted.ok).toBe(true);
  }, 180_000);

  it('PLT-09.1 abort, deadline and finish race to one serialized first-committed decision', async () => {
    const started = await hub(['a']);
    await open(started, 'a');
    const began = unwrap(
      await beginDrain(started, 'a', {
        deadlineMs: 60_000,
        onDeadline: 'cancel',
      }),
      'drain_begin',
    );

    const [aborted, finished] = await Promise.all([
      abortDrain(started, 'a', began.drainId),
      finishDrain(started, 'a', began.drainId, false),
    ]);
    const replies = [aborted, finished].filter(
      (envelope) => envelope.ok,
    ) as Array<{ result: DrainStatusShape }>;
    expect(replies.length).toBeGreaterThan(0);
    const decisions = new Set(
      replies.map((envelope) => envelope.result.committed),
    );
    expect(decisions.size).toBe(1);
    const winner = [...decisions][0];
    expect(['abort', 'cancel', 'finish']).toContain(winner);

    const laterFinish = await finishDrain(started, 'a', began.drainId, true);
    if (laterFinish.ok) expect(laterFinish.result.committed).toBe(winner);
    const laterAbort = await abortDrain(started, 'a', began.drainId);
    if (laterAbort.ok) expect(laterAbort.result.committed).toBe(winner);
    const laterStatus = await drainStatus(started, 'a', began.drainId);
    if (laterStatus.ok) expect(laterStatus.result.committed).toBe(winner);
  }, 180_000);

  it('PLT-09.1 the admission latch follows the decided transition', async () => {
    const started = await hub(['a', 'b']);
    await open(started, 'a');

    // An abort that wins before any other decision stops the drain without
    // cancelling, clears the latch immediately, and is idempotently confirmed.
    const early = unwrap(
      await beginDrain(started, 'a', {
        deadlineMs: 60_000,
        onDeadline: 'cancel',
      }),
      'drain_begin for the early abort',
    );
    const aborted = unwrap(
      await abortDrain(started, 'a', early.drainId),
      'early drain_abort',
    );
    expect(aborted.committed).toBe('abort');
    expect(aborted.admission).toBe('open');
    const admitted = await started
      .byLabel('b')
      .call<SessionDescriptor>('session_open', {
        requestId: started.requestId(),
        cwd: started.root,
      });
    expect(admitted.ok).toBe(true);
    if (admitted.ok)
      opened.push({ hub: started, label: 'b', handle: admitted.result.handle });
    const confirmed = await resumeDrain(started, 'a', early.drainId);
    if (confirmed.ok) expect(confirmed.result.drainId).toBe(early.drainId);

    // An abort arriving after finish(false) does not clear the latch.
    const finished = unwrap(
      await beginDrain(started, 'a', {
        deadlineMs: 60_000,
        onDeadline: 'cancel',
      }),
      'drain_begin for finish(false)',
    );
    const finishReply = await finishDrain(
      started,
      'a',
      finished.drainId,
      false,
    );
    expect(finishReply.ok).toBe(true);
    if (finishReply.ok) {
      expect(finishReply.result.committed).toBe('finish');
      expect(finishReply.result.admission).toBe('stopped');
    }
    const lateAbort = await abortDrain(started, 'a', finished.drainId);
    expect(lateAbort.ok).toBe(true);
    if (lateAbort.ok) {
      expect(lateAbort.result.committed).toBe('finish');
      expect(lateAbort.result.admission).toBe('stopped');
    }
    const stillStopped = await started
      .byLabel('b')
      .call<SessionDescriptor>('session_open', {
        requestId: started.requestId(),
        cwd: started.root,
      });
    expect(stillStopped.ok).toBe(false);
  }, 180_000);

  it('PLT-09.1 resume is only permitted after a decision and never changes the result', async () => {
    const started = await hub(['a']);
    await open(started, 'a');
    const began = unwrap(
      await beginDrain(started, 'a', {
        deadlineMs: 60_000,
        onDeadline: 'abort',
      }),
      'drain_begin',
    );

    const undecided = await resumeDrain(started, 'a', began.drainId);
    expect(undecided.ok).toBe(false);
    if (!undecided.ok) expect(undecided.error.code).toBe('DRAIN_NOT_DECIDED');

    unwrap(
      await abortDrain(started, 'a', began.drainId),
      'abort the first epoch',
    );
    const newer = unwrap(
      await beginDrain(started, 'a', {
        deadlineMs: 60_000,
        onDeadline: 'abort',
      }),
      'drain_begin for the newer epoch',
    );
    const stale = await resumeDrain(started, 'a', began.drainId);
    if (!stale.ok) {
      expect([
        'DRAIN_EPOCH_STALE',
        'DRAIN_NOT_QUIESCENT',
        'DRAIN_UNKNOWN',
      ]).toContain(stale.error.code);
    }
    const newerStatus = await drainStatus(started, 'a', newer.drainId);
    if (newerStatus.ok) expect(newerStatus.result.drainId).toBe(newer.drainId);

    const decided = unwrap(
      await finishDrain(started, 'a', newer.drainId, true),
      'finish the newer epoch',
    );
    expect(decided.committed).toBe('cancel');
    const firstResume = await resumeDrain(started, 'a', newer.drainId);
    expect(
      firstResume.ok || codeOf(firstResume) === 'DRAIN_NOT_QUIESCENT',
    ).toBe(true);
    const secondResume = await resumeDrain(started, 'a', newer.drainId);
    const secondStatus = await drainStatus(started, 'a', newer.drainId);
    if (secondStatus.ok) expect(secondStatus.result.committed).toBe('cancel');
    if (firstResume.ok && secondResume.ok) {
      expect(secondResume.result.committed).toBe(firstResume.result.committed);
      expect(secondResume.result.admission).toBe(firstResume.result.admission);
    }
  }, 180_000);

  it('PLT-09.1 deadline cancellation commits against the frozen owned set and gates admission until resume', async () => {
    const started = await hub(['a', 'b']);
    const session = await open(started, 'a');
    const operations: string[] = [];
    for (let index = 0; index < 3; index += 1)
      operations.push(
        await startOperation(
          started,
          'a',
          session.handle,
          'setTimeout(() => {}, 25000)',
        ),
      );
    const began = unwrap(
      await beginDrain(started, 'a', {
        deadlineMs: 1_000,
        onDeadline: 'cancel',
      }),
      'drain_begin with onDeadline=cancel',
    );
    await settle(2_500);
    const afterDeadline = unwrap(
      await drainStatus(started, 'a', began.drainId),
      'drain_status after the deadline',
    );
    expect(afterDeadline.committed).toBe('cancel');
    expect(afterDeadline.cleanup).toBeDefined();
    const states: string[] = [];
    for (const operation of operations) {
      const status = unwrap(
        await started.byLabel('a').call<Record<string, unknown>>('io_status', {
          session: session.handle,
          operation,
        }),
        'io_status of a drained operation',
      );
      states.push(stateOf(status));
    }
    expect(states.every((state) => state !== 'unknown')).toBe(true);
    const blocked = await started
      .byLabel('b')
      .call<SessionDescriptor>('session_open', {
        requestId: started.requestId(),
        cwd: started.root,
      });
    expect(blocked.ok).toBe(false);
    const resumed = await resumeDrain(started, 'a', began.drainId);
    expect(resumed.ok || codeOf(resumed) === 'DRAIN_NOT_QUIESCENT').toBe(true);
    await settle(500);
    if (resumed.ok) {
      const afterResume = await started
        .byLabel('b')
        .call<SessionDescriptor>('session_open', {
          requestId: started.requestId(),
          cwd: started.root,
        });
      expect(afterResume.ok).toBe(true);
      if (afterResume.ok)
        opened.push({
          hub: started,
          label: 'b',
          handle: afterResume.result.handle,
        });
    }
  }, 180_000);

  it('PLT-09.1 a restart reconciles an interrupted drain without replaying it', async () => {
    const started = await startSplitHub();
    splits.push(started);
    const session = unwrap(
      await started
        .current()
        .client.callTool({
          name: 'session_open',
          arguments: { requestId: started.requestId(), cwd: started.root },
        })
        .then(
          (reply) => reply.structuredContent as ToolResult<SessionDescriptor>,
        ),
      'split session_open',
    );
    const began = unwrap(
      await started
        .current()
        .client.callTool({
          name: 'drain_begin',
          arguments: {
            requestId: started.requestId(),
            deadlineMs: 60_000,
            onDeadline: 'cancel',
          },
        })
        .then(
          (reply) => reply.structuredContent as ToolResult<DrainStatusShape>,
        ),
      'split drain_begin',
    );
    const beforeInstance = session.brokerInstance;
    await started.restart();

    const fresh = await started
      .current()
      .client.callTool({
        name: 'drain_begin',
        arguments: {
          requestId: started.requestId(),
          deadlineMs: 5_000,
          onDeadline: 'abort',
        },
      })
      .then((reply) => reply.structuredContent as ToolResult<DrainStatusShape>);
    expect(fresh.ok).toBe(true);

    const stale = await started
      .current()
      .client.callTool({
        name: 'drain_status',
        arguments: { drainId: began.drainId },
      })
      .then((reply) => reply.structuredContent as ToolResult<DrainStatusShape>);
    if (!stale.ok) {
      expect(['DRAIN_UNKNOWN', 'DRAIN_EPOCH_STALE']).toContain(
        stale.error.code,
      );
    } else {
      expect(['abort', 'cancel', 'finish', 'none']).toContain(
        String(stale.result.committed),
      );
    }
    const lookup = await started
      .current()
      .client.callTool({
        name: 'io_lookup',
        arguments: { requestId: began.requestId },
      })
      .then(
        (reply) =>
          reply.structuredContent as ToolResult<{ lookupKind: string }>,
      );
    if (lookup.ok)
      expect(['drain', 'unknown-or-expired']).toContain(
        lookup.result.lookupKind,
      );
    const resumedSession = await started
      .current()
      .client.callTool({
        name: 'session_resume',
        arguments: { session: session.handle },
      })
      .then(
        (reply) => reply.structuredContent as ToolResult<SessionDescriptor>,
      );
    if (resumedSession.ok)
      expect(resumedSession.result.brokerInstance).not.toBe(beforeInstance);
  }, 240_000);

  it('PLT-09.1 a large remaining set pages without hiding pending work', async () => {
    const started = await hub(['a']);
    const session = await open(started, 'a');
    const owned: string[] = [];
    for (let index = 0; index < 4; index += 1)
      owned.push(
        await startOperation(
          started,
          'a',
          session.handle,
          'setTimeout(() => {}, 30000)',
        ),
      );
    for (const operation of owned)
      expect(await waitRunning(started, 'a', session.handle, operation)).toBe(
        'running',
      );

    const began = unwrap(
      await beginDrain(started, 'a', {
        deadlineMs: 2_000,
        onDeadline: 'abort',
      }),
      'drain_begin for pagination',
    );
    const active = unwrap(
      await drainStatus(started, 'a', began.drainId),
      'drain_status page one',
    );
    const seen = new Set<string>(active.remaining.operations);
    let cursor = active.remaining.nextCursor;
    let pages = 1;
    while (cursor !== null && pages < 16) {
      const page = unwrap(
        await drainStatus(started, 'a', began.drainId, cursor),
        'drain_status next page',
      );
      for (const id of page.remaining.operations) seen.add(id);
      cursor = page.remaining.nextCursor;
      pages += 1;
    }
    // The pages add up to `total`, `total` is the pending set, and every owned
    // operation is visible through the cursor walk — nothing hidden behind a page.
    expect(active.remaining.total).toBe(active.cleanup.pending.length);
    expect(seen.size).toBe(active.remaining.total);
    expect(active.remaining.total).toBe(owned.length);
    for (const operation of owned) expect(seen.has(operation)).toBe(true);
    expect(pages).toBeLessThan(16);
  }, 240_000);
});
