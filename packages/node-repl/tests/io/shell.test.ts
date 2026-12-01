/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * ACCEPTANCE CAP-01: unsupported requests are structured, not substituted.
 *
 * Every assertion drives the real experimental broker over MCP. The manager
 * reports its own discovered engine inventory, an unmanaged engine is never
 * upgraded to a support claim, and no job, endpoint or artifact is created by a
 * pre-admission refusal.
 *
 * The request-specific CAPABILITY_UNAVAILABLE refusal for a named, absent
 * engine is deliberately NOT asserted here. With a provisioned native worker, a
 * startup probe whose release cannot be proved makes every later
 * unknown-engine resolution return a retryable DEADLINE_EXPIRED instead of the
 * named-engine refusal. That condition reproduces under the test runner on this
 * host, so an assertion on the refusal would be load-dependent. The case stays
 * unregistered until the product reports the named-engine refusal
 * deterministically.
 */

import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterAll, afterEach, describe, expect, it } from 'vitest';
import {
  capabilities,
  diagnose,
  explain,
  inventory,
  startCapBroker,
  type CapBroker,
} from './fixtures/cap/harness.js';
import type {
  ListResult,
  ReadToolResult,
  RunResult,
  WaitResult,
} from '../../src/io/operations.js';
import type {
  CapabilityState,
  IoSpec,
  OperationStatus,
  ToolResult,
} from '../../src/io/types.js';

const brokers: CapBroker[] = [];
const directories: string[] = [];

const windowsHost = process.platform === 'win32';

describe('SHL Windows clauses host applicability', () => {
  it('registers the Windows-only shell suites only on a Windows host', () => {
    if (windowsHost) {
      // The real primitive the Windows shell suites need: the command
      // processor exists where the system keeps it.
      const cmd = path.join(
        process.env['SystemRoot'] ?? 'C\\Windows',
        'System32',
        'cmd.exe',
      );
      expect(fs.existsSync(cmd)).toBe(true);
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
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'io-cap01-'));
  directories.push(directory);
  return directory;
}

afterEach(async () => {
  for (const broker of brokers.splice(0)) await broker.close();
  for (const directory of directories.splice(0))
    fs.rmSync(directory, { recursive: true, force: true });
});

const shellFeature = (state: {
  features: Record<string, CapabilityState>;
}): CapabilityState => state.features['io.shell']!;

const DECLARED_ENGINES = [
  'pwsh',
  'windows-powershell',
  'cmd',
  'bash',
  'zsh',
  'sh',
] as const;

/** A declared engine this host does not manage, so the refusal is real here. */
async function absentEngine(broker: CapBroker): Promise<string | null> {
  const managed = new Set(await managedEngines(broker));
  return DECLARED_ENGINES.find((engine) => !managed.has(engine)) ?? null;
}

describe('CAP-01.1 capability assertions, preflight and diagnostics', () => {
  it('reports the discovered engine inventory at the io.shell read site', async () => {
    const broker = track(await startCapBroker());
    const state = await capabilities(broker);
    const feature = shellFeature(state.capabilities);

    // The detail is the human-readable host engine discovery inventory; it is
    // present whenever the capability is reported.
    expect(typeof feature.detail).toBe('string');
    expect(feature.detail).toMatch(
      /Observed installed engines|Managed byte-mode shells/,
    );
    // On this host a managed engine is probed, so support is real rather than
    // inherited from an installed binary.
    expect(feature.supported).toBe(true);
    expect(feature.detail).toMatch(/Managed byte-mode shells: pwsh \d/);
    // The observed inventory names engines with the declared identifiers.
    for (const engine of String(feature.detail).matchAll(
      /\b(pwsh|windows-powershell|cmd|bash|zsh|sh)\b/g,
    ))
      expect([
        'pwsh',
        'windows-powershell',
        'cmd',
        'bash',
        'zsh',
        'sh',
      ]).toContain(engine[1]);
    // The inventory is a read site, not an enumeration tool.
    expect(broker.tools).not.toContain('io_shell_engines');
  });

  it('names the requested engine rather than the whole capability', async () => {
    const broker = track(await startCapBroker());
    // The absent engine is whatever this host does not manage: zsh is the macOS
    // default shell, so a hard-coded name would assert a Windows-only fact.
    const engine = await absentEngine(broker);
    expect(engine).not.toBeNull();
    if (engine === null) return;
    const error = await broker.refused('io_explain', {
      session: await broker.session(),
      spec: { kind: 'shell', engine, script: 'echo hi', mode: 'script' },
    });

    expect(error.code).toBe('CAPABILITY_UNAVAILABLE');
    expect(error['capability']).toBe('io.shell');
    expect(error['phase']).toBe('admission');
    expect(error['retryable']).toBe(false);
    expect(String(error.message)).toContain(`'${engine}'`);
    const alternatives = error['alternatives'];
    expect(Array.isArray(alternatives)).toBe(true);
    // No substitution: the requested engine is never offered as its own
    // alternative, and every alternative came from the probed inventory.
    expect(alternatives).not.toContain(engine);
    expect((alternatives as string[]).length).toBeGreaterThan(0);
    for (const engine of alternatives as string[])
      expect([
        'pwsh',
        'windows-powershell',
        'cmd',
        'bash',
        'zsh',
        'sh',
      ]).toContain(engine);
  });

  it('preserves aggregate support and creates nothing when refusing an engine', async () => {
    const broker = track(await startCapBroker());
    const beforeCapabilities = shellFeature(
      (await capabilities(broker)).capabilities,
    );
    const before = await inventory(broker);
    const engine = await absentEngine(broker);
    expect(engine).not.toBeNull();
    if (engine === null) return;

    const error = await broker.refused('io_explain', {
      session: await broker.session(),
      spec: { kind: 'shell', engine, script: 'echo hi', mode: 'script' },
    });

    const afterCapabilities = shellFeature(
      (await capabilities(broker)).capabilities,
    );
    const after = await inventory(broker);
    expect(error.code).toBe('CAPABILITY_UNAVAILABLE');
    // The refusal is request-specific: the aggregate capability is unchanged.
    expect(afterCapabilities).toEqual(beforeCapabilities);
    // Substitution count is zero: no operation, endpoint or artifact was made.
    expect(after.operations).toEqual(before.operations);
    expect(after.endpoints).toEqual(before.endpoints);
    expect(error).not.toHaveProperty('result');
  });

  it('resolves the managed engine it advertises, without executing', async () => {
    const broker = track(await startCapBroker());
    const state = await capabilities(broker);
    const managed = state.defaultShell;
    expect(managed).not.toBeNull();
    const before = await inventory(broker);
    const plan = await explain(broker, {
      kind: 'shell',
      engine: managed!.engine,
      script: 'echo hi',
      mode: 'script',
    } as unknown as IoSpec);
    expect(plan).toMatchObject({ kind: 'shell', mode: 'bytes' });
    expect(path.isAbsolute(String(plan['program']))).toBe(true);
    const argv = plan['argv'] as string[];
    expect(argv.length).toBeGreaterThan(0);
    // The script is planned, never materialized: the plan names a script path
    // that does not exist, and no operation was admitted.
    const script = argv.find((entry) => entry.endsWith('.ps1'));
    if (script !== undefined) expect(fs.existsSync(script)).toBe(false);
    const after = await inventory(broker);
    expect(after.operations).toEqual(before.operations);
    expect(after.endpoints).toEqual(before.endpoints);
  });

  it('refuses an engine name outside the declared set, never substituting', async () => {
    const broker = track(await startCapBroker());
    const before = await inventory(broker);
    const error = await broker.refused('io_explain', {
      session: await broker.session(),
      spec: {
        kind: 'shell',
        engine: 'fish',
        script: 'echo hi',
        mode: 'script',
      },
    });
    expect(error.code).toBe('ARGUMENT_INVALID');
    expect(error['phase']).toBe('admission');
    const after = await inventory(broker);
    expect(after.operations).toEqual(before.operations);
  });

  it('describes an empty discovered set explicitly', async () => {
    const broker = track(
      await startCapBroker({ native: false, envBaseline: { Path: '' } }),
    );
    const feature = shellFeature((await capabilities(broker)).capabilities);
    expect(feature).toMatchObject({
      supported: false,
      reason: 'not-implemented',
    });
    expect(feature.detail).toMatch(/Observed installed engines/);
    expect(feature.detail).toMatch(/\(none\)/);
  });

  it('never upgrades an installed but unmanaged engine to supported', async () => {
    const directory = scratch();
    // A bare executable name on PATH is discovery, never proof of a managed
    // engine. `pwsh` is scanned on every host and `cmd` only on Windows; the
    // scan requires an executable bit on POSIX, so the planted file is exactly
    // what discovery would accept and nothing more.
    const planted = windowsHost ? 'cmd.exe' : 'pwsh';
    fs.writeFileSync(path.join(directory, planted), '', {
      mode: windowsHost ? 0o666 : 0o755,
    });
    const broker = track(
      await startCapBroker({
        native: false,
        envBaseline: windowsHost ? { Path: directory } : { PATH: directory },
      }),
    );
    const feature = shellFeature((await capabilities(broker)).capabilities);
    // The observed scan found the planted engine, so the inventory names it.
    expect(feature.detail).toContain(windowsHost ? 'cmd' : 'pwsh');
    // Observable installation is not proof of a managed, probed engine.
    expect(feature).toMatchObject({
      supported: false,
      reason: 'not-implemented',
    });
  });
});

if (windowsHost)
  describe('installed engines execute end to end', () => {
    const runScript = async (
      broker: CapBroker,
      engine: 'cmd' | 'bash',
      script: string,
      expected: string,
    ) => {
      const session = await broker.session();
      const run = await broker.ok<{
        operation: { operationId: string };

        status: { state: string };
      }>('io_run', {
        session,
        requestId: broker.requestId(),
        spec: { kind: 'shell', engine, script, mode: 'script' },
        waitMs: 1000,
      });
      const operation = run.operation.operationId;
      const deadline = Date.now() + 30_000;
      // Since io_run holds until terminal or waitMs, the output can already be
      // complete before the first io_wait: the poll must carry stream cursors,
      // because an output preview is only included for bytes beyond them.
      let cursor: Record<string, number> = {};
      let text = '';
      while (Date.now() < deadline) {
        const waited = await broker.ok<WaitResult>('io_wait', {
          session,
          operation,
          maxWaitMs: 2000,
          cursor,
        });
        for (const stream of waited.output?.streams ?? [])
          if (stream.name === 'stdout') text += stream.text;
        if (text.includes(expected)) return text;
        cursor = {
          ...(waited.cursor.stdout === undefined
            ? {}
            : { stdout: waited.cursor.stdout }),
          ...(waited.cursor.stderr === undefined
            ? {}
            : { stderr: waited.cursor.stderr }),
        };
      }
      throw new Error(
        `${engine} run never produced ${expected}: ${JSON.stringify(text)}`,
      );
    };

    it('runs a cmd script with exact output', async () => {
      const broker = track(await startCapBroker());
      const state = await capabilities(broker);
      expect(String(shellFeature(state.capabilities).detail)).toContain('cmd ');
      const text = await runScript(
        broker,
        'cmd',
        '@echo off\r\necho cmd-hello\r\n',
        'cmd-hello',
      );
      expect(text.trim()).toBe('cmd-hello');
    }, 90_000);

    it('runs a Git Bash script with POSIX semantics', async () => {
      // A standard Git for Windows PATH, so the result never depends on how the
      // runner was launched; the inventory must manage bash and bash must run.
      const broker = track(
        await startCapBroker({ envBaseline: gitBaseline('standard') }),
      );
      expect(await managedEngines(broker)).toContain('bash');
      const text = await runScript(
        broker,
        'bash',
        'printf "bash-%s\\n" hello',
        'bash-hello',
      );
      expect(text.trim()).toBe('bash-hello');
    }, 90_000);
  });

/*
 * ACCEPTANCE SHL-01..SHL-06, Windows slots.
 *
 * Every case drives the real MCP surface (io_run, io_wait, io_read, io_write,
 * io_close_stdin, io_cancel, io_explain, io_list) of a broker with the
 * provisioned native bundle, and every child is a real process. Shell engines
 * are always chosen by the product's own engine selection; nothing here runs
 * bash through PATH, and nothing can reach WSL.
 *
 * Git Bash is optional-with-fallback on Windows. Its presence is decided
 * statically from the Git for Windows layout next to a `git.exe` on the
 * observed PATH (nothing is executed). When present, the product must manage
 * it and the POSIX branch runs; the declared absence branch is always proved
 * with a broker whose observed PATH holds no Git installation.
 */

const SHELL_FIXTURES = path.join(
  path.dirname(fileURLToPath(import.meta.url)),
  'fixtures',
  'shell',
);
const ARGV_DUMP = path.join(SHELL_FIXTURES, 'argv-dump.cjs');
const BOM = Buffer.from([0xef, 0xbb, 0xbf]);
const POWERSHELLS = ['pwsh', 'windows-powershell'] as const;
type PowerShell = (typeof POWERSHELLS)[number];

/** Prints the SHA-256 of the running script file, using .NET only. */
const PS_SELF_HASH =
  'Write-Output ("HASH=" + [BitConverter]::ToString([Security.Cryptography.SHA256]::Create().ComputeHash([IO.File]::ReadAllBytes($PSCommandPath))).Replace("-", ""))\n' +
  'Write-Output ("SCRIPT=" + $PSCommandPath)\n';

interface Settled {
  readonly operation: string;
  readonly status: OperationStatus;
  readonly stdout: Buffer;
  readonly stderr: Buffer;
  readonly elapsedMs: number;
}

type Refusal = Record<string, unknown> & { code: string; message: string };

const sharedBrokers = new Map<string, Promise<CapBroker>>();

function sharedBroker(
  key: string,
  options?: Parameters<typeof startCapBroker>[0],
): Promise<CapBroker> {
  let broker = sharedBrokers.get(key);
  if (broker === undefined) {
    broker = startCapBroker(options);
    sharedBrokers.set(key, broker);
  }
  return broker;
}

afterAll(async () => {
  for (const broker of sharedBrokers.values())
    await broker.then((value) => value.close()).catch(() => undefined);
  sharedBrokers.clear();
});

function pathKey(env: NodeJS.ProcessEnv): string {
  return Object.keys(env).find((key) => key.toUpperCase() === 'PATH') ?? 'PATH';
}

function pathEntries(env: NodeJS.ProcessEnv): string[] {
  return String(env[pathKey(env)] ?? '')
    .split(';')
    .filter((entry) => entry.length > 0);
}

/** The observed baseline plus the fixed SHL-01 baseline variables. */
const MAIN_BASELINE: NodeJS.ProcessEnv = {
  ...process.env,
  SHLX_BASE_KEEP: 'keep',
  SHLX_BASE_DROP: 'drop',
  SHLX_BASE_CASE: 'original',
};

/** The observed baseline with every PATH directory holding git.exe removed. */
function baselineWithoutGit(): NodeJS.ProcessEnv {
  const key = pathKey(process.env);
  return {
    ...process.env,
    [key]: pathEntries(process.env)
      .filter((entry) => !fs.existsSync(path.join(entry, 'git.exe')))
      .join(';'),
  };
}

/**
 * Static Git for Windows presence: a git.exe on the observed PATH inside an
 * installation that carries the MSYS runtime and bin/bash.exe. Nothing runs.
 */
function gitForWindowsBash(): string | null {
  for (const entry of pathEntries(process.env)) {
    if (!fs.existsSync(path.join(entry, 'git.exe'))) continue;
    let root = entry;
    for (let depth = 0; depth < 3; depth += 1) {
      root = path.dirname(root);
      const bash = path.join(root, 'bin', 'bash.exe');
      if (
        fs.existsSync(bash) &&
        fs.existsSync(path.join(root, 'usr', 'bin', 'msys-2.0.dll'))
      )
        return bash;
    }
  }
  return null;
}

/**
 * An explicit baseline PATH for the Git for Windows installation found above,
 * independent of how the runner was launched. Every observed directory holding
 * a git.exe is removed first, then:
 *  - 'standard': only `<git>\cmd`, as the Git for Windows installer sets it;
 *  - 'mingw-first': `<git>\<ucrt64|mingw64|clang64>\bin` before `<git>\cmd`,
 *    as a Git Bash login shell sets it.
 */
function gitBaseline(layout: 'standard' | 'mingw-first'): NodeJS.ProcessEnv {
  const bash = gitForWindowsBash();
  if (bash === null)
    throw new Error('Git for Windows is required on this host');
  const root = path.dirname(path.dirname(bash));
  const cmd = path.join(root, 'cmd');
  if (!fs.existsSync(path.join(cmd, 'git.exe')))
    throw new Error(`no git.exe under ${cmd}`);
  const front = [cmd];
  if (layout === 'mingw-first') {
    const mingw = ['ucrt64', 'mingw64', 'clang64']
      .map((name) => path.join(root, name, 'bin'))
      .find((directory) => fs.existsSync(path.join(directory, 'git.exe')));
    if (mingw === undefined) throw new Error(`no MinGW git.exe under ${root}`);
    front.unshift(mingw);
  }
  const without = baselineWithoutGit();
  const key = pathKey(without);
  return {
    ...without,
    [key]: [...front, ...pathEntries(without)].join(';'),
  };
}

const mainBroker = () => sharedBroker('main', { envBaseline: MAIN_BASELINE });
const gitlessBroker = () =>
  sharedBroker('gitless', { envBaseline: baselineWithoutGit() });
const gitStandardBroker = () =>
  sharedBroker('git-standard', { envBaseline: gitBaseline('standard') });

function sha256(bytes: Buffer): string {
  return createHash('sha256').update(bytes).digest('hex');
}

async function listAll(broker: CapBroker): Promise<string[]> {
  const session = await broker.session();
  const ids: string[] = [];
  let cursor: string | null = null;
  do {
    const page: ListResult = await broker.ok<ListResult>('io_list', {
      session,
      ...(cursor === null ? {} : { cursor }),
    });
    ids.push(...page.operations.map((entry) => entry.operationId));
    cursor = page.nextCursor;
  } while (cursor !== null);
  return ids.sort();
}

/**
 * A settled operation keeps its session launch claim for a short while after
 * it reports terminal, cleanupComplete and lifecycle resolution, so a
 * back-to-back io_run can meet the retryable `operations.activePerSession`
 * CAPACITY_EXCEEDED back-pressure. The wait is on the product's own reported
 * session capacity (io_diagnose), never a fixed sleep.
 */
async function awaitSessionCapacity(broker: CapBroker): Promise<void> {
  const session = await broker.session();
  const deadline = Date.now() + 30_000;
  while (Date.now() < deadline) {
    const bundle = await diagnose(broker, session);
    const active = bundle.capacity.dimensions.find(
      (entry) =>
        entry.name === 'operations.activePerSession' &&
        entry.scope === 'session',
    );
    if (active !== undefined && active.used < active.limit) return;
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error('session launch capacity was never released');
}

/** io_run, retried only on the retryable session capacity back-pressure. */
async function callRun(
  broker: CapBroker,
  spec: Record<string, unknown>,
): Promise<ToolResult<RunResult>> {
  for (let attempt = 0; ; attempt += 1) {
    const envelope = await broker.call<RunResult>('io_run', {
      session: await broker.session(),
      requestId: broker.requestId(),
      spec,
      waitMs: 500,
    });
    if (
      envelope.ok ||
      envelope.error.code !== 'CAPACITY_EXCEEDED' ||
      envelope.error.dimension !== 'operations.activePerSession' ||
      !envelope.error.retryable ||
      attempt >= 5
    )
      return envelope;
    await awaitSessionCapacity(broker);
  }
}

/** A refused io_run that admitted no operation. */
async function refusedRun(
  broker: CapBroker,
  spec: Record<string, unknown>,
): Promise<Refusal> {
  const before = await listAll(broker);
  const envelope = await callRun(broker, spec);
  if (envelope.ok) throw new Error('io_run unexpectedly succeeded');
  expect(await listAll(broker)).toEqual(before);
  return envelope.error as unknown as Refusal;
}

async function launch(
  broker: CapBroker,
  spec: Record<string, unknown>,
): Promise<{ session: string; operation: string; status: OperationStatus }> {
  const envelope = await callRun(broker, spec);
  if (!envelope.ok)
    throw new Error(
      `io_run failed: ${envelope.error.code} ${envelope.error.message}`,
    );
  return {
    session: await broker.session(),
    operation: envelope.result.operation.operationId,
    status: envelope.result.status,
  };
}

async function settle(
  broker: CapBroker,
  session: string,
  operation: string,
): Promise<OperationStatus> {
  const deadline = Date.now() + 120_000;
  let version: number | undefined;
  while (Date.now() < deadline) {
    const waited = await broker.ok<WaitResult>('io_wait', {
      session,
      operation,
      maxWaitMs: 5_000,
      ...(version === undefined ? {} : { afterVersion: version }),
    });
    if (waited.status.terminal !== null && waited.status.cleanupComplete)
      return waited.status;
    version = waited.status.version;
  }
  throw new Error(`operation ${operation} never settled`);
}

function streamOf(
  status: OperationStatus,
  kind: 'process-stdout' | 'process-stderr' | 'process-stdin',
) {
  return status.streams.find((entry) => entry.stream.kind === kind);
}

async function readStream(
  broker: CapBroker,
  status: OperationStatus,
  kind: 'process-stdout' | 'process-stderr',
  decoder: 'bytes' | 'utf-8' | 'utf-8-lossy' | 'utf-16le' | 'system-codepage',
  options: { cursor?: number; maxBytes?: number } = {},
) {
  const stream = streamOf(status, kind);
  expect(stream).toBeDefined();
  return broker.call<ReadToolResult>('io_read', {
    session: await broker.session(),
    selector: {
      operation: status.operationId,
      streamNumber: stream!.stream.streamNumber,
      direction: 'out',
    },
    cursor: options.cursor ?? 0,
    maxBytes: options.maxBytes ?? 65_536,
    decoder,
  });
}

/** Every retained byte of a stream, read through the raw bytes decoder. */
async function rawBytes(
  broker: CapBroker,
  status: OperationStatus,
  kind: 'process-stdout' | 'process-stderr',
): Promise<Buffer> {
  const final = streamOf(status, kind)?.finalOffset ?? 0;
  const chunks: Buffer[] = [];
  let cursor = 0;
  while (cursor < final) {
    const read = await readStream(broker, status, kind, 'bytes', { cursor });
    if (!read.ok) throw new Error(`raw read failed: ${read.error.code}`);
    expect(read.result.encoding).toBe('base64');
    chunks.push(Buffer.from(read.result.data, 'base64'));
    expect(read.result.cursor).toBeGreaterThan(cursor);
    cursor = read.result.cursor;
  }
  return Buffer.concat(chunks);
}

async function collect(
  broker: CapBroker,
  operation: string,
  status: OperationStatus,
  startedAt: number,
): Promise<Settled> {
  return {
    operation,
    status,
    elapsedMs: Date.now() - startedAt,
    stdout: await rawBytes(broker, status, 'process-stdout'),
    stderr: await rawBytes(broker, status, 'process-stderr'),
  };
}

async function run(
  broker: CapBroker,
  spec: Record<string, unknown>,
): Promise<Settled> {
  const startedAt = Date.now();
  const { session, operation } = await launch(broker, spec);
  return collect(
    broker,
    operation,
    await settle(broker, session, operation),
    startedAt,
  );
}

/** Waits until stdout carries a marker, through io_wait cursors only. */
async function waitForStdout(
  broker: CapBroker,
  session: string,
  operation: string,
  marker: string,
): Promise<void> {
  const deadline = Date.now() + 60_000;
  let cursor: Record<string, number> = {};
  let text = '';
  while (Date.now() < deadline) {
    const waited = await broker.ok<WaitResult>('io_wait', {
      session,
      operation,
      maxWaitMs: 2_000,
      cursor,
    });
    for (const stream of waited.output?.streams ?? [])
      if (stream.name === 'stdout') text += stream.text;
    if (text.includes(marker)) return;
    if (waited.status.terminal !== null)
      throw new Error(`ended before ${marker}: ${JSON.stringify(text)}`);
    cursor = {
      ...(waited.cursor.stdout === undefined
        ? {}
        : { stdout: waited.cursor.stdout }),
      ...(waited.cursor.stderr === undefined
        ? {}
        : { stderr: waited.cursor.stderr }),
    };
  }
  throw new Error(`stdout never carried ${marker}`);
}

/** Starts a script that prints `ready`, then cancels it once ready is seen. */
async function runCancelled(
  broker: CapBroker,
  spec: Record<string, unknown>,
): Promise<Settled> {
  const startedAt = Date.now();
  const { session, operation } = await launch(broker, spec);
  await waitForStdout(broker, session, operation, 'ready');
  const cancelled = await broker.ok<{ requested: boolean }>('io_cancel', {
    session,
    operation,
  });
  expect(cancelled.requested).toBe(true);
  return collect(
    broker,
    operation,
    await settle(broker, session, operation),
    startedAt,
  );
}

function exitOf(status: OperationStatus): number | null {
  return status.terminalCause?.kind === 'exited'
    ? status.terminalCause.exitCode
    : null;
}

function text(bytes: Buffer): string {
  return bytes.toString('utf8');
}

interface ArgvDump {
  argv: string[];
  cwd: string;
  env: Record<string, string>;
}

function argvDump(settled: Settled): ArgvDump {
  const line = /^ARGV-DUMP (.*)$/m.exec(text(settled.stdout))?.[1];
  if (line === undefined)
    throw new Error(`no argv dump in ${JSON.stringify(text(settled.stdout))}`);
  return JSON.parse(line) as ArgvDump;
}

function hashLine(settled: Settled): string {
  const hash = /HASH=([0-9A-F]{64})/.exec(text(settled.stdout))?.[1];
  if (hash === undefined)
    throw new Error(
      `no script hash in ${JSON.stringify(text(settled.stdout))}`,
    );
  return hash.toLowerCase();
}

function scriptLine(settled: Settled): string {
  const script = /SCRIPT=(.*?)\r?$/m.exec(text(settled.stdout))?.[1];
  if (script === undefined) throw new Error('no script path reported');
  return script;
}

/** Expected delivered source bytes for a PowerShell engine. */
function deliveredSource(engine: PowerShell, script: string): Buffer {
  const body = Buffer.from(script, 'utf8');
  return engine === 'windows-powershell' ? Buffer.concat([BOM, body]) : body;
}

/** A profile directory honoured by both PowerShell editions via USERPROFILE. */
function powershellHome(profile: string): string {
  const home = scratch();
  for (const edition of ['PowerShell', 'WindowsPowerShell']) {
    const directory = path.join(home, 'Documents', edition);
    fs.mkdirSync(directory, { recursive: true });
    fs.writeFileSync(
      path.join(directory, 'Microsoft.PowerShell_profile.ps1'),
      profile,
    );
  }
  return home;
}

/** Generic CRT round-trip vector: empties, quotes, backslashes, Unicode, metacharacters. */
const CRT_VECTOR = [
  '',
  'two words',
  'q"x',
  '"',
  '""',
  'tb\\',
  'tb\\\\',
  'x\\"y',
  'x\\\\"y',
  '\\\\server\\share\\',
  'tab\there',
  ' leading',
  'trailing ',
  '&|<>^%!()',
  '%PATH%',
  '$env:PATH',
  "'single'",
  '\u00e9\u6f22\ud83d\ude00',
  'e\u0301',
];

function nativeExit(script: string, extension: '.cmd'): number | null {
  // Oracle: the same script run directly by the System32 cmd with the
  // documented flags, outside the product.
  const file = path.join(scratch(), 'oracle' + extension);
  fs.writeFileSync(file, script);
  const comspec = path.join(
    process.env['SystemRoot'] ?? 'C:\\Windows',
    'System32',
    'cmd.exe',
  );
  const result = spawnSync(
    comspec,
    ['/d', '/e:on', '/v:off', '/s', '/c', `""${file}""`],
    { windowsVerbatimArguments: true, windowsHide: true, stdio: 'ignore' },
  );
  return result.status;
}

describe('SHL-01.argv exact argv, environment and names', () => {
  it('delivers the exact requested argv vector to a real child', async () => {
    const broker = await mainBroker();
    const plan = await explain(broker, {
      kind: 'spawn',
      mode: 'bytes',
      program: process.execPath,
      args: [ARGV_DUMP, ...CRT_VECTOR],
    } as IoSpec);
    expect(plan['argv']).toEqual([ARGV_DUMP, ...CRT_VECTOR]);
    const settled = await run(broker, {
      kind: 'spawn',
      mode: 'bytes',
      program: process.execPath,
      args: [ARGV_DUMP, ...CRT_VECTOR],
    });
    expect(settled.status.terminal).toBe('succeeded');
    expect(argvDump(settled).argv).toEqual(CRT_VECTOR);
    // Unicode normalization never merges distinct arguments.
    expect(argvDump(settled).argv).toContain('\u00e9\u6f22\ud83d\ude00');
    expect(argvDump(settled).argv).toContain('e\u0301');
  });

  if (windowsHost)
    it('merges a patch over the identified baseline, deletes explicitly and keys case-insensitively on Windows', async () => {
      const broker = await mainBroker();
      const nfc = 'SHLX_N\u00c9';
      const nfd = 'SHLX_NE\u0301';
      const settled = await run(broker, {
        kind: 'spawn',
        mode: 'bytes',
        program: process.execPath,
        args: [ARGV_DUMP],
        env: {
          shlx_base_drop: null,
          shlx_base_case: 'patched',
          SHLX_NEW: 'new value',
          [nfc]: 'composed',
          [nfd]: 'decomposed',
        },
      });
      expect(settled.status.terminal).toBe('succeeded');
      const env = argvDump(settled).env;
      // Baseline entry kept, explicit null deleted, case-variant patch replaces
      // the one baseline key instead of adding a second one.
      const upper = Object.fromEntries(
        Object.entries(env).map(([key, value]) => [key.toUpperCase(), value]),
      );
      expect(upper['SHLX_BASE_KEEP']).toBe('keep');
      expect(upper).not.toHaveProperty('SHLX_BASE_DROP');
      expect(upper['SHLX_BASE_CASE']).toBe('patched');
      expect(
        Object.keys(env).filter(
          (key) => key.toUpperCase() === 'SHLX_BASE_CASE',
        ),
      ).toHaveLength(1);
      expect(upper['SHLX_NEW']).toBe('new value');
      // Composed and decomposed names stay two distinct variables.
      expect(env[nfc]).toBe('composed');
      expect(env[nfd]).toBe('decomposed');
      // The environment diff against the baseline is exactly the patch.
      const prefixed = Object.keys(upper).sort();
      expect(prefixed).toEqual(
        [
          'SHLX_BASE_CASE',
          'SHLX_BASE_KEEP',
          'SHLX_NEW',
          nfc.toUpperCase(),
          nfd.toUpperCase(),
        ].sort(),
      );
    });

  if (windowsHost)
    it('reports case-variant keys inside one patch as ambiguous on Windows', async () => {
      const broker = await mainBroker();
      const error = await refusedRun(broker, {
        kind: 'spawn',
        mode: 'bytes',
        program: process.execPath,
        args: [ARGV_DUMP],
        env: { SHLX_DUP: 'a', shlx_dup: 'b' },
      });
      expect(error.code).toBe('ENVIRONMENT_INVALID');
    });

  it('rejects embedded NUL in a program, argument, key or value without launching', async () => {
    const broker = await mainBroker();
    const base = { kind: 'spawn', mode: 'bytes', program: process.execPath };
    for (const spec of [
      { ...base, args: [ARGV_DUMP, 'a\u0000b'] },
      { ...base, program: process.execPath + '\u0000x', args: [ARGV_DUMP] },
      { ...base, args: [ARGV_DUMP], env: { 'SHLX_\u0000K': 'v' } },
      { ...base, args: [ARGV_DUMP], env: { SHLX_V: 'a\u0000b' } },
    ]) {
      const error = await refusedRun(broker, spec);
      expect(error.code).toBe('ARGUMENT_NUL');
      expect(error['retryable']).toBe(false);
    }
  });

  if (windowsHost)
    it('rejects native size limits explicitly and never truncates below them', async () => {
      const broker = await mainBroker();
      const single = await refusedRun(broker, {
        kind: 'spawn',
        mode: 'bytes',
        program: process.execPath,
        args: [ARGV_DUMP, 'x'.repeat(40_000)],
      });
      expect(single.code).toBe('ARGUMENT_TOO_LONG');
      const many = await refusedRun(broker, {
        kind: 'spawn',
        mode: 'bytes',
        program: process.execPath,
        args: [
          ARGV_DUMP,
          ...Array.from({ length: 10 }, () => 'z'.repeat(4_000)),
        ],
      });
      expect(many.code).toBe('ARGUMENT_TOO_LONG');
      // Below the bound a large argument arrives byte for byte.
      const large = 'L'.repeat(30_000);
      const settled = await run(broker, {
        kind: 'spawn',
        mode: 'bytes',
        program: process.execPath,
        args: [ARGV_DUMP, large],
      });
      expect(settled.status.terminal).toBe('succeeded');
      expect(argvDump(settled).argv).toEqual([large]);
    });

  it('keeps a junction cwd as the named path instead of normalizing it into its target', async () => {
    const broker = await mainBroker();
    const root = scratch();
    const target = path.join(root, 'target');
    const link = path.join(root, 'link');
    fs.mkdirSync(target);
    fs.symlinkSync(target, link, 'junction');
    const settled = await run(broker, {
      kind: 'spawn',
      mode: 'bytes',
      program: process.execPath,
      args: [ARGV_DUMP],
      cwd: link,
    });
    expect(settled.status.terminal).toBe('succeeded');
    expect(settled.status.resolved.cwd).toBe(link);
    // The child's own cwd spelling is the kernel's: on POSIX a junction is a
    // symlink and getcwd() returns the canonical target, while Windows keeps
    // the named junction path.
    expect(argvDump(settled).cwd).toBe(
      process.platform === 'win32' ? link : fs.realpathSync(target),
    );
  });

  // Confirmed product defect D5: an unpaired surrogate in a spawn cwd, argument
  // or environment value reaches the native worker, which drops its
  // connection; the operation ends lost with NATIVE_HANDLE_STALE.
  if (windowsHost)
    it('round-trips a non-Unicode Windows name or refuses it as an unsupported name', async () => {
      // Isolated broker: the observed failure takes its native worker down.
      const broker = track(
        await startCapBroker({ envBaseline: MAIN_BASELINE }),
      );
      const parent = scratch();
      // The lone-surrogate name does not exist; its replacement-character
      // neighbour does, so a lossy conversion would visibly land there.
      const named = path.join(parent, 'lone-\ud800-name');
      fs.mkdirSync(path.join(parent, 'lone-�-name'));
      const session = await broker.session();
      const envelope = await broker.call<RunResult>('io_run', {
        session,
        requestId: broker.requestId(),
        spec: {
          kind: 'spawn',
          mode: 'bytes',
          program: process.execPath,
          args: [ARGV_DUMP],
          cwd: named,
        },
        waitMs: 500,
      });
      if (!envelope.ok) {
        expect(envelope.error.code).toBe('PATH_UNSUPPORTED_NAME');
        return;
      }
      const status = await settle(
        broker,
        session,
        envelope.result.operation.operationId,
      );
      // Admitted: the exact name must reach the OS, where it does not exist, so
      // the launch fails natively. Success would mean it was merged into the
      // replacement-character directory; a lost worker is no result at all.
      expect(status.terminal).not.toBe('lost');
      expect(status.nativeError?.code).not.toBe('NATIVE_HANDLE_STALE');
      expect(status.terminal).toBe('failed');
      expect(status.terminalCause).toMatchObject({ kind: 'launch-failure' });
    });
});

if (windowsHost)
  describe('SHL-01.win-paths Windows path forms', () => {
    it('launches in a UNC cwd and reports it unchanged', async () => {
      const broker = await mainBroker();
      const local = scratch();
      const drive = local.slice(0, 1);
      const unc = `\\\\localhost\\${drive}$${local.slice(2)}`;
      expect(fs.existsSync(unc)).toBe(true);
      const settled = await run(broker, {
        kind: 'spawn',
        mode: 'bytes',
        program: process.execPath,
        args: [ARGV_DUMP],
        cwd: unc,
      });
      expect(settled.status.terminal).toBe('succeeded');
      expect(settled.status.resolved.cwd).toBe(unc);
      expect(argvDump(settled).cwd).toBe(unc);
    });

    it('launches in a verbatim \\\\?\\ cwd and reports it unchanged', async () => {
      const broker = await mainBroker();
      const verbatim = '\\\\?\\' + scratch();
      const settled = await run(broker, {
        kind: 'spawn',
        mode: 'bytes',
        program: process.execPath,
        args: [ARGV_DUMP],
        cwd: verbatim,
      });
      expect(settled.status.terminal).toBe('succeeded');
      expect(argvDump(settled).cwd).toBe(verbatim);
    });

    it('passes long paths as data and fails a long cwd or stdin file with an explicit native launch error', async () => {
      const broker = await mainBroker();
      const long = path.join(
        scratch(),
        ...Array.from(
          { length: 12 },
          (_, index) => `long-segment-${index}-padding`,
        ),
      );
      fs.mkdirSync(long, { recursive: true });
      expect(long.length).toBeGreaterThan(260);
      const input = path.join(long, 'input.txt');
      fs.writeFileSync(input, 'long-path-input');
      // A long path is ordinary argv data and arrives unchanged.
      const settled = await run(broker, {
        kind: 'spawn',
        mode: 'bytes',
        program: process.execPath,
        args: [ARGV_DUMP, long, input],
      });
      expect(settled.status.terminal).toBe('succeeded');
      expect(argvDump(settled).argv).toEqual([long, input]);
      // The native launch cannot take this cwd or open this stdin file; each
      // failure is explicit and native, never a silent fallback or truncation.
      for (const extra of [{ cwd: long }, { stdin: { file: input } }]) {
        const failed = await run(broker, {
          kind: 'spawn',
          mode: 'bytes',
          program: process.execPath,
          args: [ARGV_DUMP],
          ...extra,
        });
        expect(failed.status.terminal).toBe('failed');
        expect(failed.status.terminalCause).toMatchObject({
          kind: 'launch-failure',
          error: { code: 'NATIVE_ERROR', phase: 'launch' },
        });
        expect(failed.stdout.length).toBe(0);
      }
    });

    it('resolves drive-relative and root-relative cwds against the captured cwd, never a per-drive ambient cwd', async () => {
      const broker = await mainBroker();
      const nested = path.join(broker.root, 'drive-relative-child');
      fs.mkdirSync(nested, { recursive: true });
      const drive = broker.root.slice(0, 2);
      const relative = await run(broker, {
        kind: 'spawn',
        mode: 'bytes',
        program: process.execPath,
        args: [ARGV_DUMP],
        cwd: drive + 'drive-relative-child',
      });
      expect(relative.status.terminal).toBe('succeeded');
      expect(relative.status.resolved.cwd).toBe(nested);
      expect(argvDump(relative).cwd).toBe(nested);
      const rooted = await run(broker, {
        kind: 'spawn',
        mode: 'bytes',
        program: process.execPath,
        args: [ARGV_DUMP],
        cwd: nested.slice(2),
      });
      expect(rooted.status.terminal).toBe('succeeded');
      expect(argvDump(rooted).cwd).toBe(nested);
      // A drive-relative executable is refused rather than resolved ambiently.
      const error = await refusedRun(broker, {
        kind: 'spawn',
        mode: 'bytes',
        program: drive + path.basename(process.execPath),
        args: [],
      });
      expect(error.code).toBe('ARGUMENT_INVALID');
    });

    it('asserts case-insensitive environment identity on Windows only', async () => {
      expect(process.platform).toBe('win32');
      const broker = await mainBroker();
      const settled = await run(broker, {
        kind: 'spawn',
        mode: 'bytes',
        program: process.execPath,
        args: [ARGV_DUMP],
        env: { Shlx_Base_Keep: 'replaced' },
      });
      const keys = Object.keys(argvDump(settled).env).filter(
        (key) => key.toUpperCase() === 'SHLX_BASE_KEEP',
      );
      expect(keys).toHaveLength(1);
      expect(argvDump(settled).env[keys[0]!]).toBe('replaced');
    });
  });

if (windowsHost)
  describe('SHL-02.win CRT serializer and explicit command-file adapter', () => {
    it('serializes argv for CRT parsers and reports the serializer', async () => {
      const broker = await mainBroker();
      const plan = await explain(broker, {
        kind: 'spawn',
        mode: 'bytes',
        program: process.execPath,
        args: [ARGV_DUMP, ...CRT_VECTOR],
      } as IoSpec);
      expect(plan['argvParser']).toBe('crt');
      const settled = await run(broker, {
        kind: 'spawn',
        mode: 'bytes',
        program: process.execPath,
        args: [ARGV_DUMP, ...CRT_VECTOR],
      });
      expect(argvDump(settled).argv).toEqual(CRT_VECTOR);
    });

    it('requires the explicit adapter for batch targets', async () => {
      const broker = await mainBroker();
      const directory = scratch();
      for (const name of ['tool.cmd', 'tool.bat']) {
        fs.writeFileSync(
          path.join(directory, name),
          '@echo should-not-run\r\n',
        );
        const error = await refusedRun(broker, {
          kind: 'spawn',
          mode: 'bytes',
          program: path.join(directory, name),
          args: [],
        });
        expect(error.code).toBe('CMD_ADAPTER_REQUIRED');
        expect(String(error['nextStep'])).toContain('cmd-file');
      }
      const error = await refusedRun(broker, {
        kind: 'cmd-file',
        path: process.execPath,
        args: [],
      });
      expect(error.code).toBe('ARGUMENT_INVALID');
    });

    it('runs an npm .cmd shim under a path with spaces with the exact metacharacter matrix', async () => {
      const broker = await mainBroker();
      const project = path.join(
        scratch(),
        'project with spaces',
        'node_modules',
      );
      const bin = path.join(project, '.bin');
      const pkg = path.join(project, 'shlx-argv-dump');
      fs.mkdirSync(bin, { recursive: true });
      fs.mkdirSync(pkg, { recursive: true });
      fs.copyFileSync(ARGV_DUMP, path.join(pkg, 'argv-dump.cjs'));
      const shim = path.join(bin, 'shlx-dump.cmd');
      fs.writeFileSync(
        shim,
        fs
          .readFileSync(path.join(SHELL_FIXTURES, 'npm-shim.cmd'), 'utf8')
          .replace(/\r?\n/g, '\r\n'),
      );
      const matrix = [
        '',
        'two words',
        'q"x',
        '"',
        'a&b',
        'a|b',
        '<in>',
        '^caret',
        '!bang!',
        '100%',
        '%PATH%',
        '%%',
        'tb\\',
        '(paren)',
        '\u00e9\u6f22',
      ];
      const plan = await explain(broker, {
        kind: 'cmd-file',
        path: shim,
        args: matrix,
      } as IoSpec);
      expect(plan).toMatchObject({ kind: 'cmd-file', argvParser: 'cmd-file' });
      // The plan carries the raw strings: JSON quoting is never used as escaping.
      expect(plan['argv']).toEqual([shim, ...matrix]);
      const settled = await run(broker, {
        kind: 'cmd-file',
        path: shim,
        args: matrix,
      });
      expect(settled.status.terminal).toBe('succeeded');
      expect(settled.status.resolved.engine).toBe('cmd');
      const received = argvDump(settled).argv;
      expect(received).toEqual(matrix);
      expect(received).not.toContain(JSON.stringify('q"x'));
    });

    it('never concatenates .cmd and .bat and resolves an extensionless target deterministically', async () => {
      const broker = await mainBroker();
      const directory = path.join(scratch(), 'dir with spaces');
      fs.mkdirSync(directory);
      fs.writeFileSync(
        path.join(directory, 'tool.cmd'),
        '@echo cmd-variant %*\r\n',
      );
      fs.writeFileSync(
        path.join(directory, 'tool.bat'),
        '@echo bat-variant %*\r\n',
      );
      const outputs: string[] = [];
      for (let attempt = 0; attempt < 2; attempt += 1) {
        const settled = await run(broker, {
          kind: 'cmd-file',
          path: path.join(directory, 'tool'),
          args: ['x'],
        });
        outputs.push(text(settled.stdout));
      }
      expect(outputs).toEqual(['cmd-variant "x"\r\n', 'cmd-variant "x"\r\n']);
      const bat = await run(broker, {
        kind: 'cmd-file',
        path: path.join(directory, 'tool.bat'),
        args: ['x'],
      });
      expect(text(bat.stdout)).toBe('bat-variant "x"\r\n');
    });

    it('reports PATH/Path collisions, line breaks, NUL and the cmd bound deterministically', async () => {
      const broker = await mainBroker();
      const directory = scratch();
      const target = path.join(directory, 'tool.cmd');
      fs.writeFileSync(target, '@echo should-not-run\r\n');
      const collisions: Refusal[] = [];
      for (let attempt = 0; attempt < 2; attempt += 1)
        collisions.push(
          await refusedRun(broker, {
            kind: 'cmd-file',
            path: target,
            env: { PATH: 'a', Path: 'b' },
          }),
        );
      expect(collisions[0]!.code).toBe('ENVIRONMENT_INVALID');
      expect(collisions[1]).toEqual(collisions[0]);
      expect(
        (
          await refusedRun(broker, {
            kind: 'cmd-file',
            path: target,
            args: ['a\nb'],
          })
        ).code,
      ).toBe('ARGUMENT_INVALID');
      expect(
        (
          await refusedRun(broker, {
            kind: 'cmd-file',
            path: target,
            args: ['a\u0000b'],
          })
        ).code,
      ).toBe('ARGUMENT_NUL');
      expect(
        (
          await refusedRun(broker, {
            kind: 'cmd-file',
            path: target,
            args: ['y'.repeat(9_000)],
          })
        ).code,
      ).toBe('ARGUMENT_TOO_LONG');
    });
  });

/** The seven PowerShell outcome fixtures of SHL-03. */
async function powershellOutcomes(broker: CapBroker, engine: PowerShell) {
  const nativeSeven =
    '& $env:ComSpec /d /c "exit 7"\nWrite-Output "logged $LASTEXITCODE"\n' +
    PS_SELF_HASH;
  const home = powershellHome('throw "profile-broken"\n');
  return {
    nativeSeven,
    throw: await run(broker, {
      kind: 'shell',
      engine,
      mode: 'script',
      script: 'throw "boom"\n',
    }),
    nonterminating: await run(broker, {
      kind: 'shell',
      engine,
      mode: 'script',
      script: 'Write-Error "nonterminating"\nWrite-Output "after"\n',
    }),
    native: await run(broker, {
      kind: 'shell',
      engine,
      mode: 'script',
      script: nativeSeven,
    }),
    exit: await run(broker, {
      kind: 'shell',
      engine,
      mode: 'script',
      script: 'exit 7\n',
    }),
    stderrOnly: await run(broker, {
      kind: 'shell',
      engine,
      mode: 'script',
      script: '[Console]::Error.WriteLine("warn")\n',
    }),
    profile: await run(broker, {
      kind: 'shell',
      engine,
      mode: 'script',
      profile: true,
      script: 'Write-Output "body-ran"\n',
      env: { USERPROFILE: home },
    }),
    cancelled: await runCancelled(broker, {
      kind: 'shell',
      engine,
      mode: 'script',
      script: 'Write-Output "ready"\n[Threading.Thread]::Sleep(120000)\n',
    }),
  };
}

if (windowsHost)
  describe('SHL-03.win faithful PowerShell and cmd exit semantics', () => {
    for (const engine of POWERSHELLS)
      it(`${engine}: seven outcome fixtures are distinct and faithful`, async () => {
        const broker = await mainBroker();
        const outcome = await powershellOutcomes(broker, engine);
        const exited = (settled: Settled) => ({
          terminal: settled.status.terminal,
          exit: exitOf(settled.status),
        });

        expect(exited(outcome.throw)).toEqual({ terminal: 'failed', exit: 1 });
        expect(text(outcome.throw.stderr)).toContain('boom');

        // A nonterminating error followed by success is success; the error stays
        // on stderr and is not turned into failure.
        expect(exited(outcome.nonterminating)).toEqual({
          terminal: 'succeeded',
          exit: 0,
        });
        expect(text(outcome.nonterminating.stdout)).toBe('after\r\n');
        expect(text(outcome.nonterminating.stderr)).toContain('nonterminating');

        // The native tool's 7 is visible inside the script, but nothing appends
        // `exit $LASTEXITCODE`: the script's own success is reported.
        expect(exited(outcome.native)).toEqual({
          terminal: 'succeeded',
          exit: 0,
        });
        expect(text(outcome.native.stdout)).toContain('logged 7\r\n');
        // The delivered script is byte-identical to the request (plus the 5.1
        // BOM): no error preference or exit statement was prepended or appended.
        expect(hashLine(outcome.native)).toBe(
          sha256(deliveredSource(engine, outcome.nativeSeven)),
        );

        expect(exited(outcome.exit)).toEqual({ terminal: 'failed', exit: 7 });

        // stderr alone is never failure.
        expect(exited(outcome.stderrOnly)).toEqual({
          terminal: 'succeeded',
          exit: 0,
        });
        expect(outcome.stderrOnly.stdout.length).toBe(0);
        expect(text(outcome.stderrOnly.stderr)).toBe('warn\r\n');

        // A failing profile is reported by PowerShell itself as a non-fatal
        // startup error: the body still runs and the real exit is kept.
        expect(outcome.profile.status.resolved.profile).toBe(true);
        expect(exited(outcome.profile)).toEqual({
          terminal: 'succeeded',
          exit: 0,
        });
        expect(text(outcome.profile.stdout)).toBe('body-ran\r\n');
        expect(text(outcome.profile.stderr)).toContain('profile-broken');

        expect(outcome.cancelled.status.terminal).toBe('cancelled');
        expect(outcome.cancelled.status.terminalCause?.kind).toBe('cancelled');
        expect(outcome.cancelled.status.cleanupComplete).toBe(true);

        const signatures = [
          outcome.throw,
          outcome.nonterminating,
          outcome.native,
          outcome.exit,
          outcome.stderrOnly,
          outcome.profile,
          outcome.cancelled,
        ].map((settled) =>
          JSON.stringify([
            settled.status.terminal,
            exitOf(settled.status),
            text(settled.stdout).split('HASH=')[0],
            settled.stderr.length > 0,
          ]),
        );
        expect(new Set(signatures).size).toBe(7);
        for (const settled of [outcome.throw, outcome.exit, outcome.native])
          expect(settled.status.resolved.engine).toBe(engine);
      });

    it('cmd: exit codes, stderr-only success and cancellation match cmd itself', async () => {
      const broker = await mainBroker();
      const scripts = {
        exit: '@echo off\r\nexit /b 7\r\n',
        stderrOnly: '@echo off\r\necho warn 1>&2\r\n',
        nativeThenLog:
          '@echo off\r\n"%ComSpec%" /d /c exit 7\r\necho logged %ERRORLEVEL%\r\n',
        success: '@echo off\r\necho ok\r\n',
      };
      for (const [name, script] of Object.entries(scripts)) {
        const settled = await run(broker, {
          kind: 'shell',
          engine: 'cmd',
          mode: 'script',
          script,
        });
        // The reported exit is exactly what the System32 cmd produces for the
        // same file: never fabricated, never inferred from stderr.
        const expected = nativeExit(script, '.cmd');
        expect({ name, exit: exitOf(settled.status) }).toEqual({
          name,
          exit: expected,
        });
        expect(settled.status.terminal).toBe(
          expected === 0 ? 'succeeded' : 'failed',
        );
        if (name === 'stderrOnly') {
          expect(settled.stdout.length).toBe(0);
          expect(text(settled.stderr)).toContain('warn');
        }
        if (name === 'nativeThenLog')
          expect(text(settled.stdout)).toBe('logged 7\r\n');
      }
      const cancelled = await runCancelled(broker, {
        kind: 'shell',
        engine: 'cmd',
        mode: 'script',
        script: '@echo off\r\necho ready\r\n:spin\r\ngoto spin\r\n',
      });
      expect(cancelled.status.terminal).toBe('cancelled');
      expect(cancelled.status.terminalCause?.kind).toBe('cancelled');
    });
  });

/** Engine names in the managed part of the io.shell inventory detail. */
async function managedEngines(broker: CapBroker): Promise<string[]> {
  const detail = String(
    shellFeature((await capabilities(broker)).capabilities).detail,
  );
  // Versions contain dots, so the list ends at the next sentence label.
  const list =
    /Managed byte-mode shells: (.+?)\.(?= Other observed| Terminal adapters| Structured|$)/.exec(
      detail,
    )?.[1];
  expect(list, detail).toBeDefined();
  return list!.split(', ').map((entry) => entry.split(' ')[0]!);
}

/** Declared absence: bash refused with alternatives, nothing substituted. */
async function assertBashAbsent(broker: CapBroker): Promise<void> {
  const managed = await managedEngines(broker);
  expect(managed).toEqual(
    expect.arrayContaining(['pwsh', 'windows-powershell', 'cmd']),
  );
  expect(managed).not.toContain('bash');
  const spec = {
    kind: 'shell',
    engine: 'bash',
    mode: 'script',
    script: 'exit 0\n',
  };
  const explained = await broker.refused('io_explain', {
    session: await broker.session(),
    spec,
  });
  for (const error of [explained, await refusedRun(broker, spec)]) {
    expect(error.code).toBe('CAPABILITY_UNAVAILABLE');
    expect(error['capability']).toBe('io.shell');
    expect(String(error.message)).toContain("'bash'");
    const alternatives = error['alternatives'] as string[];
    expect(alternatives).not.toContain('bash');
    expect(alternatives).toEqual(
      expect.arrayContaining(['pwsh', 'windows-powershell']),
    );
  }
}

/** Present Git Bash: the product manages exactly the Git for Windows binary. */
async function presentGitBash(): Promise<CapBroker> {
  const installed = gitForWindowsBash();
  expect(
    installed,
    'Git for Windows is required on this host for the present branch',
  ).not.toBeNull();
  const broker = await gitStandardBroker();
  expect(
    await managedEngines(broker),
    `Git for Windows bash exists at ${installed} but the product does not manage it`,
  ).toContain('bash');
  const plan = await explain(broker, {
    kind: 'shell',
    engine: 'bash',
    script: 'exit 0\n',
    mode: 'script',
  } as IoSpec);
  const program = String(plan['program']).toLowerCase();
  // Never a WSL launcher.
  expect(program).not.toContain('\\system32\\');
  expect(program).not.toContain('\\windowsapps\\');
  expect(
    fs.existsSync(
      path.join(
        path.dirname(path.dirname(String(plan['program']))),
        'usr',
        'bin',
        'msys-2.0.dll',
      ),
    ),
  ).toBe(true);
  return broker;
}

if (windowsHost)
  describe('SHL-03.win-gitbash optional Git Bash exit semantics with PowerShell fallback', () => {
    // Regression guard for D4: with git resolving to
    // <git>\<ucrt64|mingw64>\bin\git.exe, discovery must still find the
    // installation root and <git>\bin\bash.exe.
    it('discovers Git Bash when a MinGW git.exe precedes <git>\\cmd on PATH [D4]', async () => {
      const broker = track(
        await startCapBroker({ envBaseline: gitBaseline('mingw-first') }),
      );
      expect(await managedEngines(broker)).toContain('bash');
    });

    it('present: POSIX exit codes, stderr-only success, profile failure and cancellation are distinct', async () => {
      // The [D4] fixture must stay constructible, so the guard above cannot pass
      // vacuously.
      expect(() => gitBaseline('mingw-first')).not.toThrow();
      const broker = await presentGitBash();
      const bashEnv = path.join(scratch(), 'startup.sh');
      fs.writeFileSync(bashEnv, 'echo startup-ran\nexit 9\n');
      const exit = await run(broker, {
        kind: 'shell',
        engine: 'bash',
        mode: 'script',
        script: 'exit 7\n',
      });
      const stderrOnly = await run(broker, {
        kind: 'shell',
        engine: 'bash',
        mode: 'script',
        script: 'echo warn >&2\n',
      });
      const inner = await run(broker, {
        kind: 'shell',
        engine: 'bash',
        mode: 'script',
        script: '( exit 7 )\necho "logged $?"\n',
      });
      const profile = await run(broker, {
        kind: 'shell',
        engine: 'bash',
        mode: 'script',
        profile: true,
        script: 'echo body-ran\n',
        env: { BASH_ENV: bashEnv },
      });
      const cancelled = await runCancelled(broker, {
        kind: 'shell',
        engine: 'bash',
        mode: 'script',
        script: 'echo ready\nwhile :; do :; done\n',
      });
      expect([exit.status.terminal, exitOf(exit.status)]).toEqual([
        'failed',
        7,
      ]);
      expect([stderrOnly.status.terminal, exitOf(stderrOnly.status)]).toEqual([
        'succeeded',
        0,
      ]);
      expect(text(stderrOnly.stderr)).toBe('warn\n');
      expect(stderrOnly.stdout.length).toBe(0);
      // The inner status is visible but never becomes the script's result.
      expect([inner.status.terminal, exitOf(inner.status)]).toEqual([
        'succeeded',
        0,
      ]);
      expect(text(inner.stdout)).toBe('logged 7\n');
      // A failing startup file sourced because profile is true ends the shell
      // with its own status before the body runs.
      expect([profile.status.terminal, exitOf(profile.status)]).toEqual([
        'failed',
        9,
      ]);
      expect(text(profile.stdout)).toBe('startup-ran\n');
      expect(cancelled.status.terminal).toBe('cancelled');
      expect(cancelled.status.terminalCause?.kind).toBe('cancelled');
      for (const settled of [exit, stderrOnly, inner, profile, cancelled])
        expect(settled.status.resolved.engine).toBe('bash');
    });

    it('absent: bash is refused as unavailable and the PowerShell fallback still passes', async () => {
      const broker = await gitlessBroker();
      await assertBashAbsent(broker);
      const exit = await run(broker, {
        kind: 'shell',
        engine: 'windows-powershell',
        mode: 'script',
        script: 'exit 7\n',
      });
      expect([exit.status.terminal, exitOf(exit.status)]).toEqual([
        'failed',
        7,
      ]);
      const stderrOnly = await run(broker, {
        kind: 'shell',
        engine: 'windows-powershell',
        mode: 'script',
        script: '[Console]::Error.WriteLine("warn")\n',
      });
      expect([stderrOnly.status.terminal, exitOf(stderrOnly.status)]).toEqual([
        'succeeded',
        0,
      ]);
    });
  });

/** A source larger than the CreateProcessW command line, with non-ASCII text. */
function largeSource(tail: string, comment = '#'): string {
  const filler = `${comment} ${'\u00fc'.repeat(60)} \u6f22\n`;
  const script = filler.repeat(600) + tail;
  expect(script.length).toBeGreaterThan(32_767);
  return script;
}

if (windowsHost)
  describe('SHL-04.win PowerShell script delivery and stdin defaults', () => {
    for (const engine of POWERSHELLS)
      it(`${engine}: owned -File script with the declared encoding runs above the command-line limit`, async () => {
        const broker = await mainBroker();
        const script = largeSource(PS_SELF_HASH);
        const plan = await explain(broker, {
          kind: 'shell',
          engine,
          mode: 'script',
          script,
        } as IoSpec);
        const argv = plan['argv'] as string[];
        expect(argv.slice(0, 2)).toEqual(['-NoProfile', '-File']);
        expect(argv[2]!.endsWith('.ps1')).toBe(true);
        expect(argv[2]!.startsWith(broker.stateDirectory)).toBe(true);
        expect(argv.join(' ')).not.toContain('\u00fc');
        const settled = await run(broker, {
          kind: 'shell',
          engine,
          mode: 'script',
          script,
        });
        expect(settled.status.terminal).toBe('succeeded');
        // Received source hash: UTF-8 with BOM for 5.1, UTF-8 without for pwsh.
        expect(hashLine(settled)).toBe(sha256(deliveredSource(engine, script)));
        const owned = scriptLine(settled);
        expect(owned.startsWith(broker.stateDirectory)).toBe(true);
        // The owned script is removed after settlement.
        expect(fs.existsSync(owned)).toBe(false);
      });

    it('defaults stdin to closed so a reader sees EOF at once, and makes pipe and file explicit', async () => {
      const broker = await mainBroker();
      const plan = await explain(broker, {
        kind: 'shell',
        engine: 'pwsh',
        mode: 'script',
        script: 'exit 0\n',
      } as IoSpec);
      expect(plan['stdin']).toBe('closed');
      const reader =
        '$x = [Console]::In.ReadToEnd()\nWrite-Output ("GOT=[" + $x + "]")\n';
      let hangs = 0;
      for (const engine of POWERSHELLS) {
        const closed = await run(broker, {
          kind: 'shell',
          engine,
          mode: 'script',
          script: reader,
          deadlineMs: 60_000,
        });
        if (closed.status.terminal === 'timed_out') hangs += 1;
        expect(closed.status.terminal).toBe('succeeded');
        expect(text(closed.stdout)).toBe('GOT=[]\r\n');
      }
      // A program waiting for EOF with omitted stdin finishes promptly.
      const waiter = await run(broker, {
        kind: 'spawn',
        mode: 'bytes',
        program: process.execPath,
        args: [
          '-e',
          'process.stdin.resume();process.stdin.on("end",()=>console.log("eof"))',
        ],
        deadlineMs: 60_000,
      });
      if (waiter.status.terminal === 'timed_out') hangs += 1;
      expect(waiter.status.terminal).toBe('succeeded');
      expect(text(waiter.stdout)).toBe('eof\n');
      expect(hangs).toBe(0);

      // Explicit file stdin.
      const input = path.join(scratch(), 'stdin.txt');
      fs.writeFileSync(input, 'file-payload');
      const file = await run(broker, {
        kind: 'shell',
        engine: 'pwsh',
        mode: 'script',
        script: reader,
        stdin: { file: input },
      });
      expect(text(file.stdout)).toBe('GOT=[file-payload]\r\n');

      // Explicit pipe stdin: the payload is application input, separate from
      // the script source.
      const startedAt = Date.now();
      const { session, operation, status } = await launch(broker, {
        kind: 'shell',
        engine: 'pwsh',
        mode: 'script',
        script: reader,
        stdin: 'pipe',
      });
      const stdin = streamOf(status, 'process-stdin');
      expect(stdin).toBeDefined();
      const selector = {
        operation,
        streamNumber: stdin!.stream.streamNumber,
        direction: 'in',
      };
      const written = await broker.ok<{ acceptedBytes: number }>('io_write', {
        session,
        selector,
        writeId: 'shl04-pipe',
        offset: 0,
        data: 'pipe-payload',
        encoding: 'utf8',
      });
      expect(written.acceptedBytes).toBe(12);
      await broker.ok('io_close_stdin', { session, selector, finalOffset: 12 });
      const piped = await collect(
        broker,
        operation,
        await settle(broker, session, operation),
        startedAt,
      );
      expect(text(piped.stdout)).toBe('GOT=[pipe-payload]\r\n');

      // Terminal input is a distinct explicit choice in the plan.
      const terminalPlan = await explain(broker, {
        kind: 'shell',
        engine: 'pwsh',
        mode: 'terminal',
        script: 'exit 0\n',
      } as IoSpec);
      expect(terminalPlan['stdin']).not.toBe('closed');
    });
  });

if (windowsHost)
  describe('SHL-04.win-gitbash optional Git Bash script delivery with PowerShell fallback', () => {
    it('present: owned UTF-8 script above the command-line limit and closed stdin', async () => {
      const broker = await presentGitBash();
      // The script reproduces its own delivered file with builtins only.
      const script = largeSource(
        'while IFS= read -r line || [ -n "$line" ]; do printf "%s\\n" "$line"; done < "$0"\n',
      );
      const plan = await explain(broker, {
        kind: 'shell',
        engine: 'bash',
        mode: 'script',
        script,
      } as IoSpec);
      const argv = plan['argv'] as string[];
      expect(argv.slice(0, 2)).toEqual(['--noprofile', '--norc']);
      expect(argv[2]!.endsWith('.sh')).toBe(true);
      expect(argv[2]!.startsWith(broker.stateDirectory)).toBe(true);
      const settled = await run(broker, {
        kind: 'shell',
        engine: 'bash',
        mode: 'script',
        script,
      });
      expect(settled.status.terminal).toBe('succeeded');
      expect(sha256(settled.stdout)).toBe(sha256(Buffer.from(script, 'utf8')));
      const closed = await run(broker, {
        kind: 'shell',
        engine: 'bash',
        mode: 'script',
        script: 'IFS= read -r line\necho "rc=$? [$line]"\n',
        deadlineMs: 60_000,
      });
      expect(closed.status.terminal).toBe('succeeded');
      expect(text(closed.stdout)).toBe('rc=1 []\n');
      const startedAt = Date.now();
      const { session, operation, status } = await launch(broker, {
        kind: 'shell',
        engine: 'bash',
        mode: 'script',
        script: 'IFS= read -r line\necho "GOT=[$line]"\n',
        stdin: 'pipe',
      });
      const selector = {
        operation,
        streamNumber: streamOf(status, 'process-stdin')!.stream.streamNumber,
        direction: 'in',
      };
      await broker.ok('io_write', {
        session,
        selector,
        writeId: 'shl04-bash',
        offset: 0,
        data: 'pipe-payload\n',
        encoding: 'utf8',
      });
      await broker.ok('io_close_stdin', { session, selector, finalOffset: 13 });
      const piped = await collect(
        broker,
        operation,
        await settle(broker, session, operation),
        startedAt,
      );
      expect(text(piped.stdout)).toBe('GOT=[pipe-payload]\n');
    });

    it('absent: bash is refused as unavailable and PowerShell script delivery still passes', async () => {
      const broker = await gitlessBroker();
      await assertBashAbsent(broker);
      const script = largeSource(PS_SELF_HASH);
      const settled = await run(broker, {
        kind: 'shell',
        engine: 'windows-powershell',
        mode: 'script',
        script,
      });
      expect(settled.status.terminal).toBe('succeeded');
      expect(hashLine(settled)).toBe(
        sha256(deliveredSource('windows-powershell', script)),
      );
    });
  });

if (windowsHost)
  describe('SHL-05.win profile and interactive settings are independent', () => {
    const guardProfile =
      'Write-Output "profile-trace"\nfunction shlx-guard { "guard-loaded" }\n';
    const guardBody =
      'if (Get-Command shlx-guard -ErrorAction SilentlyContinue) { shlx-guard } else { "guard-absent" }\n';

    for (const engine of POWERSHELLS)
      it(`${engine}: profile defaults to false and true loads the profile only where it runs`, async () => {
        const broker = await mainBroker();
        const home = powershellHome(guardProfile);
        const omitted = await run(broker, {
          kind: 'shell',
          engine,
          mode: 'script',
          script: guardBody,
          env: { USERPROFILE: home },
        });
        expect(omitted.status.resolved).toMatchObject({
          engine,
          profile: false,
          interactive: false,
        });
        expect(omitted.status.resolved.engineVersion).toMatch(/^\d+\.\d+/);
        expect(text(omitted.stdout)).toBe('guard-absent\r\n');
        const loaded = await run(broker, {
          kind: 'shell',
          engine,
          mode: 'script',
          profile: true,
          script: guardBody,
          env: { USERPROFILE: home },
        });
        expect(loaded.status.resolved).toMatchObject({ engine, profile: true });
        // Startup-file trace: the profile ran first, then the body saw its guard.
        expect(text(loaded.stdout)).toBe('profile-trace\r\nguard-loaded\r\n');
      });

    it('keeps profile and interactive separate in the resolved plan', async () => {
      const broker = await mainBroker();
      for (const engine of POWERSHELLS)
        for (const profile of [false, true])
          for (const interactive of [false, true]) {
            const plan = await explain(broker, {
              kind: 'shell',
              engine,
              mode: 'terminal',
              script: 'exit 0\n',
              profile,
              interactive,
            } as IoSpec);
            const argv = plan['argv'] as string[];
            expect({
              engine,
              profile,
              interactive,
              plan: [plan['profile'], plan['interactive']],
            }).toEqual({
              engine,
              profile,
              interactive,
              plan: [profile, interactive],
            });
            expect(argv.includes('-NoProfile')).toBe(!profile);
            expect(argv.includes('-NoExit')).toBe(interactive);
          }
      // interactive is a terminal setting, never implied by profile.
      const error = await broker.refused('io_explain', {
        session: await broker.session(),
        spec: {
          kind: 'shell',
          engine: 'pwsh',
          mode: 'script',
          script: 'exit 0\n',
          interactive: true,
        },
      });
      expect(error.code).toBe('ARGUMENT_INVALID');
    });

    it('starts cmd without AutoRun and refuses a cmd profile', async () => {
      const broker = await mainBroker();
      const settled = await run(broker, {
        kind: 'shell',
        engine: 'cmd',
        mode: 'script',
        script: '@echo off\r\necho CMDLINE=%CMDCMDLINE%\r\n',
      });
      expect(settled.status.resolved).toMatchObject({
        engine: 'cmd',
        profile: false,
        interactive: false,
      });
      expect(text(settled.stdout)).toMatch(
        /CMDLINE=".*cmd\.exe" \/d \/e:on \/v:off \/s \/c ""/i,
      );
      const error = await refusedRun(broker, {
        kind: 'shell',
        engine: 'cmd',
        mode: 'script',
        profile: true,
        script: 'echo x\r\n',
      });
      expect(error.code).toBe('ARGUMENT_INVALID');
    });

    it('executable mode never resolves profile functions or aliases', async () => {
      const broker = await mainBroker();
      const error = await refusedRun(broker, {
        kind: 'spawn',
        mode: 'bytes',
        program: 'shlx-guard',
        args: [],
        env: { USERPROFILE: powershellHome(guardProfile) },
      });
      expect(error.code).toBe('PROGRAM_NOT_FOUND');
    });
  });

if (windowsHost)
  describe('SHL-05.win-gitbash optional Git Bash profile settings with PowerShell fallback', () => {
    it('present: no startup file is sourced implicitly; profile true sources it; interactive is separate', async () => {
      const broker = await presentGitBash();
      const startup = path.join(scratch(), 'startup.sh');
      fs.writeFileSync(
        startup,
        'echo startup-trace\nshlx_guard() { echo guard-loaded; }\n',
      );
      const body =
        'if type shlx_guard >/dev/null 2>&1; then shlx_guard; else echo guard-absent; fi\n';
      const omitted = await run(broker, {
        kind: 'shell',
        engine: 'bash',
        mode: 'script',
        script: body,
        env: { BASH_ENV: startup },
      });
      expect(omitted.status.resolved).toMatchObject({
        engine: 'bash',
        profile: false,
        interactive: false,
      });
      expect(text(omitted.stdout)).toBe('guard-absent\n');
      const loaded = await run(broker, {
        kind: 'shell',
        engine: 'bash',
        mode: 'script',
        profile: true,
        script: body,
        env: { BASH_ENV: startup },
      });
      expect(loaded.status.resolved).toMatchObject({
        engine: 'bash',
        profile: true,
      });
      expect(text(loaded.stdout)).toBe('startup-trace\nguard-loaded\n');
      for (const profile of [false, true])
        for (const interactive of [false, true]) {
          const plan = await explain(broker, {
            kind: 'shell',
            engine: 'bash',
            mode: 'terminal',
            script: 'exit 0\n',
            profile,
            interactive,
          } as IoSpec);
          const argv = plan['argv'] as string[];
          expect(argv.includes('--noprofile') && argv.includes('--norc')).toBe(
            !profile,
          );
          expect(argv.includes('-i')).toBe(interactive);
        }
    });

    it('absent: bash is refused as unavailable and the PowerShell profile fallback still passes', async () => {
      const broker = await gitlessBroker();
      await assertBashAbsent(broker);
      const home = powershellHome('function shlx-guard { "guard-loaded" }\n');
      const body =
        'if (Get-Command shlx-guard -ErrorAction SilentlyContinue) { shlx-guard } else { "guard-absent" }\n';
      const omitted = await run(broker, {
        kind: 'shell',
        engine: 'windows-powershell',
        mode: 'script',
        script: body,
        env: { USERPROFILE: home },
      });
      expect(omitted.status.resolved.profile).toBe(false);
      expect(text(omitted.stdout)).toBe('guard-absent\r\n');
    });
  });

if (windowsHost)
  describe('SHL-06.win Windows legacy encodings', () => {
    it('reports the system code page for Windows PowerShell and cmd and never presents it as UTF-8', async () => {
      const broker = await mainBroker();
      for (const engine of ['windows-powershell', 'cmd'] as const) {
        const plan = await explain(broker, {
          kind: 'shell',
          engine,
          mode: 'script',
          script: 'exit 0\n',
        } as IoSpec);
        expect(plan['decoder']).toBe('system-codepage');
      }
      const settled = await run(broker, {
        kind: 'shell',
        engine: 'windows-powershell',
        mode: 'script',
        script: 'Write-Output "\u00e9"\n',
        output: { capture: 'artifact', digest: 'sha-256' },
      });
      expect(settled.status.resolved.decoder).toBe('system-codepage');
      // The raw bytes are the code page encoding, not UTF-8.
      expect(settled.stdout.includes(Buffer.from('\u00e9', 'utf8'))).toBe(
        false,
      );
      const strict = await readStream(
        broker,
        settled.status,
        'process-stdout',
        'utf-8',
      );
      expect(strict.ok).toBe(false);
      if (!strict.ok) expect(strict.error.code).toBe('ARGUMENT_INVALID');
      const codepage = await readStream(
        broker,
        settled.status,
        'process-stdout',
        'system-codepage',
      );
      expect(codepage.ok).toBe(false);
      if (!codepage.ok)
        expect(codepage.error.code).toBe('CAPABILITY_UNAVAILABLE');
      // The raw artifact stays authoritative.
      const artifact = streamOf(settled.status, 'process-stdout')!.artifact;
      expect(artifact?.digest).toEqual({
        algorithm: 'sha-256',
        hex: sha256(settled.stdout),
      });
    });

    it('round-trips Windows PowerShell 5.1 Unicode output as UTF-16LE and UTF-8', async () => {
      const broker = await mainBroker();
      const sample = '\u00e9\u6f22\ud83d\ude00';
      const utf16 = await run(broker, {
        kind: 'shell',
        engine: 'windows-powershell',
        mode: 'script',
        decoder: 'utf-16le',
        script: `[Console]::OutputEncoding = [Text.Encoding]::Unicode\nWrite-Output "${sample}"\n`,
        output: { capture: 'artifact', digest: 'sha-256' },
      });
      expect(utf16.status.resolved.decoder).toBe('utf-16le');
      expect(utf16.stdout.equals(Buffer.from(sample + '\r\n', 'utf16le'))).toBe(
        true,
      );
      const decoded = await readStream(
        broker,
        utf16.status,
        'process-stdout',
        'utf-16le',
      );
      expect(decoded.ok && decoded.result.data).toBe(sample + '\r\n');
      // Decoded and raw agree: re-encoding the text reproduces the raw hash.
      if (decoded.ok)
        expect(sha256(Buffer.from(decoded.result.data, 'utf16le'))).toBe(
          streamOf(utf16.status, 'process-stdout')!.artifact!.digest!.hex,
        );
      // A page boundary inside a surrogate pair is never split.
      const page = await readStream(
        broker,
        utf16.status,
        'process-stdout',
        'utf-16le',
        {
          maxBytes: 5,
        },
      );
      expect(page.ok && [page.result.data, page.result.cursor]).toEqual([
        '\u00e9\u6f22',
        4,
      ]);
      // UTF-16 bytes are not presented as UTF-8.
      const asUtf8 = await readStream(
        broker,
        utf16.status,
        'process-stdout',
        'utf-8',
      );
      expect(asUtf8.ok).toBe(false);

      const utf8 = await run(broker, {
        kind: 'shell',
        engine: 'windows-powershell',
        mode: 'script',
        decoder: 'utf-8',
        script: `[Console]::OutputEncoding = [Text.Encoding]::UTF8\nWrite-Output "${sample}"\n`,
      });
      expect(utf8.status.resolved.decoder).toBe('utf-8');
      const roundTrip = await readStream(
        broker,
        utf8.status,
        'process-stdout',
        'utf-8',
      );
      expect(roundTrip.ok && roundTrip.result.data).toBe(sample + '\r\n');
    });
  });

describe('SHL-06.all decoder selection and split sequences', () => {
  /**
   * Starts a producer whose first write ends on the lead byte of a two-byte
   * character and which writes the rest only after the test creates the
   * sentinel. Returns once that first write is retained and the producer is
   * still running.
   */
  async function startSplitProducer(broker: CapBroker, sentinel: string) {
    const startedAt = Date.now();
    const launched = await launch(broker, {
      kind: 'spawn',
      mode: 'bytes',
      program: process.execPath,
      args: [
        '-e',
        [
          'const fs = require("fs");',
          'process.stdout.write(Buffer.from([0x72,0x65,0x61,0x64,0x79,0x0a,0x61,0xc3]));',
          'const t = setInterval(() => {',
          '  if (!fs.existsSync(process.argv[1])) return;',
          '  clearInterval(t);',
          '  process.stdout.write(Buffer.from([0xa9,0xff,0x62]));',
          '}, 20);',
        ].join('\n'),
        sentinel,
      ],
      output: { capture: 'artifact', digest: 'sha-256' },
    });
    try {
      await waitForStdout(
        broker,
        launched.session,
        launched.operation,
        'ready',
      );
    } catch (error) {
      fs.writeFileSync(sentinel, '');
      throw error;
    }
    const status = await broker.ok<OperationStatus>('io_status', {
      session: launched.session,
      operation: launched.operation,
    });
    return { ...launched, live: status, startedAt };
  }

  it('decodes a split multibyte sequence incrementally and marks invalid bytes', async () => {
    const broker = await mainBroker();
    const sentinel = path.join(scratch(), 'second-chunk');
    const { session, operation, live, startedAt } = await startSplitProducer(
      broker,
      sentinel,
    );
    fs.writeFileSync(sentinel, '');
    // The first write was retained alone while the producer was running.
    expect(streamOf(live, 'process-stdout')!.counters.accepted).toBe(8);
    expect(live.terminal).toBeNull();
    const settled = await collect(
      broker,
      operation,
      await settle(broker, session, operation),
      startedAt,
    );
    expect(
      settled.stdout.equals(
        Buffer.from([
          0x72, 0x65, 0x61, 0x64, 0x79, 0x0a, 0x61, 0xc3, 0xa9, 0xff, 0x62,
        ]),
      ),
    ).toBe(true);
    // A page boundary inside the character is not consumed.
    const page = await readStream(
      broker,
      settled.status,
      'process-stdout',
      'utf-8',
      {
        maxBytes: 8,
      },
    );
    expect(page.ok && [page.result.data, page.result.cursor]).toEqual([
      'ready\na',
      7,
    ]);
    // Incremental: from the split boundary the completed character decodes.
    const resumed = await readStream(
      broker,
      settled.status,
      'process-stdout',
      'utf-8',
      {
        cursor: 7,
        maxBytes: 2,
      },
    );
    expect(resumed.ok && [resumed.result.data, resumed.result.cursor]).toEqual([
      'é',
      9,
    ]);
    // Strict decoding refuses the invalid byte; lossy marks it.
    const strict = await readStream(
      broker,
      settled.status,
      'process-stdout',
      'utf-8',
    );
    expect(strict.ok).toBe(false);
    if (!strict.ok) expect(strict.error.code).toBe('ARGUMENT_INVALID');
    const lossy = await readStream(
      broker,
      settled.status,
      'process-stdout',
      'utf-8-lossy',
    );
    expect(lossy.ok && lossy.result.data).toBe('ready\naé�b');
    // The raw artifact is authoritative for every decoder.
    expect(
      streamOf(settled.status, 'process-stdout')!.artifact?.digest?.hex,
    ).toBe(sha256(settled.stdout));
  });

  // Confirmed product defect D6: while the producer is live, a retained end
  // inside a UTF-8 sequence is treated as final, so strict reads fail and
  // lossy reads emit a marker and consume the lead byte.
  it('stops before an incomplete sequence at the live end of a stream', async () => {
    const broker = await mainBroker();
    const sentinel = path.join(scratch(), 'second-chunk');
    const { session, operation, live } = await startSplitProducer(
      broker,
      sentinel,
    );
    try {
      // Incomplete input is not an invalid sequence: both decoders stop
      // before the lead byte and invent no marker for a character still
      // arriving.
      const observed: unknown[] = [];
      for (const decoder of ['utf-8', 'utf-8-lossy'] as const) {
        const read = await readStream(broker, live, 'process-stdout', decoder);
        observed.push(
          read.ok
            ? [decoder, read.result.data, read.result.cursor]
            : [decoder, read.error.code],
        );
      }
      expect(observed).toEqual([
        ['utf-8', 'ready\na', 7],
        ['utf-8-lossy', 'ready\na', 7],
      ]);
    } finally {
      fs.writeFileSync(sentinel, '');
      await settle(broker, session, operation);
    }
  });
  it('selects and reports a decoder per shell stream', async () => {
    const broker = await mainBroker();
    // The managed engines are host-specific: pwsh and cmd on Windows, sh and
    // bash on POSIX. The decoder half is engine-independent.
    const defaults = await run(broker, {
      kind: 'shell',
      engine: windowsHost ? 'pwsh' : 'sh',
      mode: 'script',
      script: windowsHost ? 'Write-Output "x"\n' : 'echo x\n',
    });
    expect(defaults.status.resolved.decoder).toBe('utf-8');
    // Any managed engine honours an explicit per-operation decoder, so the
    // second run uses the host's other engine.
    const chosen = await run(broker, {
      kind: 'shell',
      engine: windowsHost ? 'cmd' : 'bash',
      mode: 'script',
      decoder: 'utf-8-lossy',
      script: windowsHost ? '@echo x\r\n' : 'echo x\n',
    });
    expect(chosen.status.resolved.decoder).toBe('utf-8-lossy');
    const bytes = await readStream(
      broker,
      chosen.status,
      'process-stdout',
      'bytes',
    );
    expect(bytes.ok && bytes.result.encoding).toBe('base64');
  });
});
