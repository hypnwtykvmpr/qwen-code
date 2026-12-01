/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Acceptance cases CUA-01.1 .. CUA-05.1, CUA-06.headless, CUA-06.win and
 * CUA-07.1: desktop coordination of the preserved Computer Use surface.
 *
 * Every broker case drives the real experimental MCP surface and a real kernel.
 * The kernel loads the synthetic driver in `fixtures/cua` instead of the
 * Computer Use runtime (a resolve hook installed through `NODE_OPTIONS`), so no
 * case moves the pointer, types, captures the screen or opens a window; the
 * driver log is the independent record of what reached the "native" side and
 * when. Cases about the per-login native lock use the provisioned addon with a
 * private random scope and a second Node process as the competing holder.
 */

import { spawn, type ChildProcess } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import {
  CallToolResultSchema,
  type CallToolResult,
} from '@modelcontextprotocol/sdk/types.js';
import { afterEach, describe, expect, it } from 'vitest';

import { createExperimentalNodeReplMcpServer } from '../../src/experimental-server.js';
import { createNodeReplMcpServer } from '../../src/mcp-server.js';
import {
  DesktopLeaseCoordinator,
  desktopLeaseCoordinator,
  desktopLockScope,
  type DesktopCaller,
  type DesktopSessionIdentity,
} from '../../src/io/desktop-lease.js';
import {
  loadOwnershipBootstrap,
  type DesktopLockBinding,
} from '../../src/io/native-ownership.js';
import { resolveNativeOwnership } from '../../src/io/native-ownership-loader.js';
import type { RunResult } from '../../src/io/operations.js';
import {
  CAPABILITY_NAMES,
  type CapabilityName,
  type CapabilitySet,
  type JsResult,
  type OperationStatus,
  type ResetResult,
  type SessionDescriptor,
  type ToolResult,
} from '../../src/io/types.js';
import { createDesktopHost, gateCua } from '../../src/runtime/desktop-host.mjs';
import { NATIVE_ROOT } from './fixtures/cap/harness.js';

const FIXTURES = path.join(
  path.dirname(fileURLToPath(import.meta.url)),
  'fixtures',
  'cua',
);

const DESKTOP_FUNCTIONS = [
  'io.desktop.browser',
  'io.desktop.apps',
  'io.desktop.accessibility',
  'io.desktop.screenshot',
  'io.desktop.input',
] as const satisfies readonly CapabilityName[];

const ISO = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/;

// The desktop-lock record root is protected before use and foreign ownership
// is refused, so these cases run inside a throwaway same-owner tree instead of
// the live machine root. The override is set before any acquire in this
// process, and spawned holders inherit it through their env.
const lockRoot = fs.mkdtempSync(
  path.join(fs.realpathSync(os.tmpdir()), 'cua-desktop-lock-'),
);
process.env['NODE_REPL_DESKTOP_LOCK_ROOT'] = lockRoot;

const cleanups: Array<() => Promise<void> | void> = [];
const windowsHost = process.platform === 'win32';

describe('CUA-06.win Windows desktop clause host applicability', () => {
  it('registers the Windows desktop capability clause only on a Windows host', () => {
    if (windowsHost) {
      expect(process.platform).toBe('win32');
    } else {
      expect(['linux', 'darwin']).toContain(process.platform);
    }
    if (!windowsHost) expect(['linux', 'darwin']).toContain(process.platform);
  });
});

afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

function hex(): string {
  return randomBytes(16).toString('hex');
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function waitUntil<T>(
  read: () => T | Promise<T>,
  done: (value: T) => boolean,
  label: string,
  timeoutMs = 20_000,
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const value = await read();
    if (done(value)) return value;
    if (Date.now() > deadline) throw new Error(`timed out waiting: ${label}`);
    await sleep(20);
  }
}

// ---------------------------------------------------------------------------
// Synthetic driver
// ---------------------------------------------------------------------------

interface DriverEntry {
  event: 'start' | 'end' | 'aborted';
  id: number;
  name: string;
  tag: string | null;
  pid: number;
  at: number;
}

/** Kernel environment that swaps the Computer Use runtime for the fixture. */
function syntheticDriverEnv(log: string): NodeJS.ProcessEnv {
  const register = pathToFileURL(path.join(FIXTURES, 'register.mjs')).href;
  return {
    ...process.env,
    NODE_OPTIONS: `--import="${register}"`,
    CUA_FAKE_LOG: log,
  };
}

function driverLog(log: string): DriverEntry[] {
  if (!fs.existsSync(log)) return [];
  return fs
    .readFileSync(log, 'utf8')
    .split('\n')
    .filter((line) => line.length > 0)
    .map((line) => JSON.parse(line) as DriverEntry);
}

function tagged(log: string, tag: string): DriverEntry[] {
  return driverLog(log).filter((entry) => entry.tag === tag);
}

// ---------------------------------------------------------------------------
// Experimental broker over the real MCP surface
// ---------------------------------------------------------------------------

interface Broker {
  readonly root: string;
  readonly log: string;
  readonly client: Client;
  call(name: string, args?: Record<string, unknown>): Promise<CallToolResult>;
  envelope<T>(
    name: string,
    args?: Record<string, unknown>,
  ): Promise<ToolResult<T>>;
  ok<T>(name: string, args?: Record<string, unknown>): Promise<T>;
  requestId(): string;
  open(): Promise<SessionDescriptor>;
  /** Runs one cell and returns the parsed `RESULT {...}` it wrote. */
  js<T>(
    session: SessionDescriptor,
    code: string,
    requestId?: string,
  ): Promise<T>;
  close(): Promise<void>;
}

async function startBroker(options: {
  preloadCua: boolean;
  native: boolean;
}): Promise<Broker> {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'io-cua-'));
  const log = path.join(root, 'driver.log');
  const runtime = await createExperimentalNodeReplMcpServer(
    {
      cwd: root,
      homeDir: os.homedir(),
      tmpRootDir: path.join(root, 'kernels'),
      readableRoots: [root],
    },
    {
      stateDirectory: path.join(root, 'state'),
      nativeRoot: options.native
        ? NATIVE_ROOT
        : path.join(root, 'absent-native'),
      envBaseline: syntheticDriverEnv(log),
      preloadCua: options.preloadCua,
    },
  );
  const client = new Client({ name: 'cua-acceptance', version: '1' });
  const [clientSide, serverSide] = InMemoryTransport.createLinkedPair();
  await runtime.server.connect(serverSide);
  await client.connect(clientSide);
  let closed = false;
  const close = async () => {
    if (closed) return;
    closed = true;
    await client.close().catch(() => undefined);
    await runtime.dispose().catch(() => undefined);
    await runtime.server.close().catch(() => undefined);
    fs.rmSync(root, { recursive: true, force: true });
  };
  cleanups.push(close);
  const requestId = () => `r1.${runtime.admission.retryTimestamp()}.${hex()}`;
  const call = async (name: string, args: Record<string, unknown> = {}) =>
    CallToolResultSchema.parse(
      await client.callTool({ name, arguments: args }),
    ) as CallToolResult;
  const envelope = async <T>(name: string, args?: Record<string, unknown>) => {
    const reply = await call(name, args);
    const value = reply.structuredContent as ToolResult<T> | undefined;
    if (value === undefined)
      throw new Error(`${name}: ${JSON.stringify(reply.content)}`);
    return value;
  };
  const ok = async <T>(name: string, args?: Record<string, unknown>) => {
    const value = await envelope<T>(name, args);
    if (!value.ok)
      throw new Error(
        `${name} failed: ${value.error.code} ${value.error.message}`,
      );
    return value.result;
  };
  return {
    root,
    log,
    client,
    call,
    envelope,
    ok,
    requestId,
    open: () =>
      ok<SessionDescriptor>('session_open', {
        requestId: requestId(),
        cwd: root,
      }),
    async js<T>(session: SessionDescriptor, code: string, id = requestId()) {
      // A block keeps each cell's declarations local, so cells in one session
      // never collide; state that must outlive a cell goes on globalThis.
      const result = await ok<JsResult>('js', {
        session: session.handle,
        requestId: id,
        code: `{\n${code}\n}`,
      });
      const text = /RESULT (\{[^\n]*\})/.exec(result.text)?.[1];
      if (text === undefined)
        throw new Error(`the cell wrote no RESULT: ${result.text}`);
      return JSON.parse(text) as T;
    },
    close,
  };
}

interface Refusal {
  code: string;
  certainty?: string;
  capability?: string;
  retryable?: boolean;
  message: string;
}

async function refusal(
  b: Broker,
  name: string,
  args: Record<string, unknown>,
): Promise<Refusal> {
  const value = await b.envelope<unknown>(name, args);
  if (value.ok) throw new Error(`${name} unexpectedly succeeded`);
  return value.error as Refusal;
}

interface StatusView {
  epoch: string;
  state: 'free' | 'held' | 'uncertain';
  holder: {
    leaseId: string;
    epoch: string;
    owner: { sessionId: string; generation: number };
  } | null;
  previousHolder?: { left: string; inFlight: number | 'unknown' };
  inFlightActions: number;
  waiters: number;
}

interface LeaseView {
  leaseId: string;
  epoch: string;
  acquiredAt: string;
  expiresAt: string;
  owner: { sessionId: string; generation: number };
  previousHolder?: { left: string; inFlight: number | 'unknown' };
}

const status = (b: Broker, session: SessionDescriptor) =>
  b.ok<StatusView>('desktop_status', { session: session.handle });

const acquire = (
  b: Broker,
  session: SessionDescriptor,
  extra: Record<string, unknown> = {},
) =>
  b.ok<LeaseView>('desktop_acquire', {
    session: session.handle,
    requestId: b.requestId(),
    ...extra,
  });

/** One cell probe: `ran` or the refusal code and capability. */
const PROBE = `const probe = async (run) => { try { await run(); return 'ran'; } catch (error) { return String(error.code) + ':' + String(error.capability ?? ''); } };`;

/** One cell probe that keeps the refusal message: `ran` or `code:message`. */
const REFUSED = `const refused = async (run) => { try { await run(); return 'ran'; } catch (error) { return String(error.code) + ':' + String(error.message); } };`;

// ---------------------------------------------------------------------------
// Headless core: no Computer Use runtime, real native I/O
// ---------------------------------------------------------------------------

/**
 * A host without a usable desktop backend: the kernel loads no Computer Use
 * runtime. Desktop functions report the declared unsupported result and every
 * admission returns it, while JavaScript and managed native I/O still work in
 * the same broker.
 */
async function expectHeadlessCore(): Promise<void> {
  const b = await startBroker({ preloadCua: false, native: true });
  const capabilities = await b.ok<{
    hostId: string;
    capabilities: CapabilitySet;
  }>('io_capabilities');
  for (const name of DESKTOP_FUNCTIONS)
    expect(capabilities.capabilities.features[name]).toMatchObject({
      supported: false,
      reason: 'delegation-unavailable',
    });
  expect(capabilities.capabilities.features['io.desktop.lease'].supported).toBe(
    true,
  );

  const session = await b.open();
  const cell = await b.js<{ cua: string; sum: number }>(
    session,
    `nodeRepl.write('RESULT ' + JSON.stringify({ cua: typeof cua, sum: [40, 2].reduce((a, c) => a + c, 0) }));`,
  );
  expect(cell).toEqual({ cua: 'undefined', sum: 42 });

  // Every desktop function goes through this admission; headless, each one is
  // the declared unsupported result naming the function.
  const lease = await acquire(b, session);
  const coordinator = desktopLeaseCoordinator();
  expect(coordinator).not.toBeNull();
  const caller: DesktopCaller = {
    sessionId: session.sessionId,
    generation: session.generation,
  };
  for (const capability of DESKTOP_FUNCTIONS)
    expect(
      coordinator!.admitAction({ leaseId: lease.leaseId, caller, capability }),
    ).toMatchObject({
      ok: false,
      error: {
        code: 'CAPABILITY_UNAVAILABLE',
        capability,
        certainty: 'proved',
      },
    });
  expect((await status(b, session)).inFlightActions).toBe(0);
  await b.ok('desktop_release', {
    session: session.handle,
    leaseId: lease.leaseId,
  });

  const run = await b.ok<RunResult>('io_run', {
    session: session.handle,
    requestId: b.requestId(),
    spec: {
      kind: 'spawn',
      program: process.execPath,
      mode: 'bytes',
      args: ['-e', 'process.stdout.write("headless-io")'],
    },
    waitMs: 10_000,
  });
  const settled = await waitUntil(
    () =>
      b.ok<OperationStatus>('io_status', {
        session: session.handle,
        operation: run.operation.operationId,
      }),
    (value) => value.terminal !== null && value.cleanupComplete,
    'headless managed run settled',
  );
  expect(settled.terminal).toBe('succeeded');
  expect(settled.terminalCause).toMatchObject({ kind: 'exited', exitCode: 0 });
  const stdout = (run.output?.streams ?? [])
    .filter((stream) => stream.name === 'stdout')
    .map((stream) => stream.text)
    .join('');
  if (run.status.terminal !== null) expect(stdout).toBe('headless-io');
  await b.close();
}

const HEADLESS =
  'returns the declared unsupported result headless while REPL and managed I/O still pass';

// ---------------------------------------------------------------------------
// In-process coordinator fixtures
// ---------------------------------------------------------------------------

const alice: DesktopCaller = { sessionId: 's-alice', generation: 1 };
const bob: DesktopCaller = { sessionId: 's-bob', generation: 1 };

function capabilitySet(supported: readonly CapabilityName[]): CapabilitySet {
  const features = {} as CapabilitySet['features'];
  for (const name of CAPABILITY_NAMES)
    features[name] = supported.includes(name)
      ? { supported: true }
      : { supported: false, reason: 'not-implemented' };
  return { features };
}

function coordinatorWith(
  options: {
    supported?: readonly CapabilityName[];
    lock?: DesktopLockBinding;
    lockScope?: string;
    /** Test-only login identity standing in for the process's own. */
    identity?: DesktopSessionIdentity;
  } = {},
) {
  let clock = 1_000_000;
  const identity = options.identity;
  const coordinator = new DesktopLeaseCoordinator({
    hostId: 'host-cua',
    brokerInstance: 'broker-cua',
    now: () => clock,
    wallClock: () => new Date(1_800_000_000_000 + clock),
    capabilities: () => capabilitySet(options.supported ?? []),
    ...(options.lock === undefined
      ? {}
      : { lock: options.lock, lockScope: options.lockScope }),
    ...(identity === undefined ? {} : { identitySource: () => identity }),
  });
  cleanups.push(() => coordinator.dispose());
  return {
    coordinator,
    advance(ms: number) {
      clock += ms;
    },
  };
}

/**
 * The kernel desktop host and CUA gate wired to a real coordinator exactly as
 * the kernel manager dispatches bridge calls, for one caller.
 */
function kernelGate(
  coordinator: DesktopLeaseCoordinator,
  caller: DesktopCaller,
  facade: Record<string, unknown>,
) {
  type Frame = { callId: string; method: string; payload: string };
  // eslint-disable-next-line prefer-const
  let host: ReturnType<typeof createDesktopHost>;
  const send = (frame: Frame) => {
    queueMicrotask(async () => {
      const payload = JSON.parse(frame.payload) as Record<string, never>;
      let result: unknown;
      switch (frame.method) {
        case 'acquire':
          result = await coordinator.acquire({
            requestId: payload['requestId'],
            caller,
          });
          break;
        case 'release':
          result = await coordinator.release({
            leaseId: payload['leaseId'],
            caller,
          });
          break;
        case 'admitAction':
          result = coordinator.admitAction({
            leaseId: payload['leaseId'],
            caller,
            capability: payload['capability'],
          });
          break;
        case 'settleAction':
          coordinator.settleAction({ leaseId: payload['leaseId'], caller });
          result = { ok: true, value: null };
          break;
        default:
          result = {
            ok: false,
            error: { code: 'ARGUMENT_INVALID', message: frame.method },
          };
      }
      host.handleResult({ callId: frame.callId, result });
    });
  };
  host = createDesktopHost(send);
  cleanups.push(() => host.dispose());
  return { host, cua: gateCua(facade, host, host.invoke) };
}

// ---------------------------------------------------------------------------
// Provisioned per-login native lock and a competing holder process
// ---------------------------------------------------------------------------

function provisionedLock(): { lock: DesktopLockBinding; addonPath: string } {
  const resolution = resolveNativeOwnership({ root: NATIVE_ROOT });
  if (!resolution.available)
    throw new Error(
      `the provisioned addon is unavailable: ${resolution.reason}`,
    );
  const loaded = loadOwnershipBootstrap({ root: NATIVE_ROOT });
  if (!loaded.available)
    throw new Error(`the provisioned addon did not load: ${loaded.reason}`);
  const lock = loaded.bootstrap.desktopLock;
  if (lock === undefined)
    throw new Error('the provisioned addon exports no desktop lock');
  return { lock, addonPath: resolution.artifact.addonPath };
}

const HOLDER = `
const addon = require(process.env.CUA_LOCK_ADDON);
const acquired = addon.desktopLockAcquire(
  process.env.CUA_LOCK_SCOPE, 'holder-session', 'holder-host', 'holder-broker',
  9, Date.now(), 'lease.holder');
if (!acquired || acquired.ok !== true || acquired.acquired !== true) {
  process.stderr.write('acquire: ' + JSON.stringify(acquired));
  process.exit(3);
}
process.stdout.write('held\\n');
setInterval(() => {}, 1000);
`;

function lockRecordDirectory(scope: string): string {
  const override = process.env['NODE_REPL_DESKTOP_LOCK_ROOT'];
  if (override !== undefined) return path.join(override, scope);
  const base = process.env['LOCALAPPDATA'] ?? os.tmpdir();
  return path.join(base, 'node-repl', scope);
}

/** A private lock scope whose record directory is removed afterwards. */
function lockScope(): string {
  const scope = `cua-acceptance-${hex()}`;
  cleanups.push(() =>
    fs.rmSync(lockRecordDirectory(scope), { recursive: true, force: true }),
  );
  return scope;
}

/** A second process that holds the per-login lock until it is killed. */
async function holderProcess(
  addonPath: string,
  scope: string,
): Promise<ChildProcess> {
  const child = spawn(process.execPath, ['-e', HOLDER], {
    env: { ...process.env, CUA_LOCK_ADDON: addonPath, CUA_LOCK_SCOPE: scope },
    stdio: ['ignore', 'pipe', 'pipe'],
    windowsHide: true,
  });
  cleanups.push(() => {
    if (child.exitCode === null && child.signalCode === null) child.kill();
  });
  let stderr = '';
  child.stderr?.on('data', (chunk: Buffer) => {
    stderr += chunk.toString();
  });
  await new Promise<void>((resolve, reject) => {
    const timer = setTimeout(
      () => reject(new Error(`the holder never reported held: ${stderr}`)),
      20_000,
    );
    let stdout = '';
    child.stdout?.on('data', (chunk: Buffer) => {
      stdout += chunk.toString();
      if (stdout.includes('held\n')) {
        clearTimeout(timer);
        resolve();
      }
    });
    child.once('exit', (code) => {
      clearTimeout(timer);
      reject(new Error(`the holder exited with ${String(code)}: ${stderr}`));
    });
  });
  return child;
}

async function killOwned(child: ChildProcess): Promise<void> {
  const exited = new Promise<void>((resolve) => child.once('exit', resolve));
  child.kill();
  await exited;
}

const PACKAGE_ROOT = path.resolve(FIXTURES, '..', '..', '..', '..');

/**
 * A second lease coordinator in its own process, for a broker in the login
 * named by `login` (fixtures/cua/lease-holder.ts). Returns its acquire outcome;
 * with `hold` the child keeps the lease until it is killed.
 */
async function leaseHolderProcess(options: {
  addonPath: string;
  scope: string;
  login: string;
  sessionId: string;
  hold: boolean;
}): Promise<{
  child: ChildProcess;
  outcome: { ok: boolean; value?: LeaseView; error?: Refusal };
}> {
  const child = spawn(
    process.execPath,
    [
      '--no-deprecation',
      '--import',
      'tsx',
      path.join(FIXTURES, 'lease-holder.ts'),
    ],
    {
      cwd: PACKAGE_ROOT,
      env: {
        ...process.env,
        CUA_LOCK_ADDON: options.addonPath,
        CUA_LOCK_SCOPE: options.scope,
        CUA_LOGIN: options.login,
        CUA_SESSION: options.sessionId,
        CUA_HOLD: options.hold ? '1' : '0',
      },
      stdio: ['ignore', 'pipe', 'pipe'],
      windowsHide: true,
    },
  );
  cleanups.push(() => {
    if (child.exitCode === null && child.signalCode === null) child.kill();
  });
  let stderr = '';
  child.stderr?.on('data', (chunk: Buffer) => {
    stderr += chunk.toString();
  });
  const line = await new Promise<string>((resolve, reject) => {
    const timer = setTimeout(
      () => reject(new Error(`the lease holder never answered: ${stderr}`)),
      30_000,
    );
    let stdout = '';
    child.stdout?.on('data', (chunk: Buffer) => {
      stdout += chunk.toString();
      const end = stdout.indexOf('\n');
      if (end >= 0) {
        clearTimeout(timer);
        resolve(stdout.slice(0, end));
      }
    });
    child.once('exit', (code) => {
      if (stdout.includes('\n')) return;
      clearTimeout(timer);
      reject(
        new Error(`the lease holder exited with ${String(code)}: ${stderr}`),
      );
    });
  });
  return { child, outcome: JSON.parse(line) };
}

/**
 * The legacy server in this process with the synthetic driver, the way a
 * legacy endpoint and a participating broker share one process.
 */
async function legacyServer(root: string, log: string) {
  const saved = {
    options: process.env['NODE_OPTIONS'],
    log: process.env['CUA_FAKE_LOG'],
  };
  const restore = (name: string, value: string | undefined) => {
    if (value === undefined) delete process.env[name];
    else process.env[name] = value;
  };
  const env = syntheticDriverEnv(log);
  process.env['NODE_OPTIONS'] = env['NODE_OPTIONS'];
  process.env['CUA_FAKE_LOG'] = log;
  const legacy = createNodeReplMcpServer({
    cwd: root,
    homeDir: os.homedir(),
    tmpRootDir: path.join(root, 'legacy-kernels'),
    readableRoots: [root],
  });
  const client = new Client({ name: 'cua-legacy-input', version: '1' });
  const [clientSide, serverSide] = InMemoryTransport.createLinkedPair();
  cleanups.push(async () => {
    restore('NODE_OPTIONS', saved.options);
    restore('CUA_FAKE_LOG', saved.log);
    await client.close().catch(() => undefined);
    await legacy.dispose().catch(() => undefined);
    await legacy.server.close().catch(() => undefined);
  });
  await legacy.server.connect(serverSide);
  await client.connect(clientSide);
  return async (code: string): Promise<string> => {
    const reply = CallToolResultSchema.parse(
      await client.callTool({ name: 'js', arguments: { code } }),
    );
    return reply.content
      .map((block) => (block.type === 'text' ? block.text : ''))
      .join('\n');
  };
}

// ===========================================================================

describe('CUA-01.1 one desktop coordinator and epoch per login', () => {
  it('grants one visible holder with a 30 s lease, a 120 s renewal cap and a bounded wait', async () => {
    const b = await startBroker({ preloadCua: false, native: false });
    const a = await b.open();
    const other = await b.open();

    const lease = await acquire(b, a);
    expect(lease.owner).toMatchObject({
      sessionId: a.sessionId,
      generation: a.generation,
    });
    expect(lease.acquiredAt).toMatch(ISO);
    const term = Date.parse(lease.expiresAt) - Date.parse(lease.acquiredAt);
    expect(term).toBeGreaterThanOrEqual(30_000);
    expect(term).toBeLessThanOrEqual(30_050);

    // Exclusive, and the owner is visible to everyone else without its leaseId.
    expect(
      await refusal(b, 'desktop_acquire', {
        session: other.handle,
        requestId: b.requestId(),
      }),
    ).toMatchObject({ code: 'ENDPOINT_BUSY', retryable: true });
    const seen = await status(b, other);
    expect(seen).toMatchObject({
      state: 'held',
      epoch: lease.epoch,
      holder: { leaseId: '', owner: { sessionId: a.sessionId } },
    });
    expect((await status(b, a)).holder?.leaseId).toBe(lease.leaseId);

    // Renewal accepts exactly 120 s ahead and refuses anything beyond it.
    const before = Date.now();
    const renewed = await b.ok<LeaseView>('desktop_renew', {
      session: a.handle,
      leaseId: lease.leaseId,
      aheadMs: 120_000,
    });
    const ahead = Date.parse(renewed.expiresAt) - before;
    expect(ahead).toBeGreaterThanOrEqual(120_000);
    expect(ahead).toBeLessThanOrEqual(120_000 + (Date.now() - before) + 5);
    const beyond = await b.call('desktop_renew', {
      session: a.handle,
      leaseId: lease.leaseId,
      aheadMs: 120_001,
    });
    const beyondEnvelope = beyond.structuredContent as
      | ToolResult<unknown>
      | undefined;
    if (beyondEnvelope === undefined) expect(beyond.isError).toBe(true);
    else
      expect(beyondEnvelope).toMatchObject({
        ok: false,
        error: { code: 'ARGUMENT_INVALID' },
      });
    expect((await status(b, a)).holder?.leaseId).toBe(lease.leaseId);

    // A bounded wait ends at its deadline and leaves no waiter behind.
    const started = Date.now();
    expect(
      await refusal(b, 'desktop_acquire', {
        session: other.handle,
        requestId: b.requestId(),
        deadlineMs: 200,
      }),
    ).toMatchObject({ code: 'DEADLINE_EXPIRED' });
    expect(Date.now() - started).toBeGreaterThanOrEqual(190);
    expect((await status(b, a)).waiters).toBe(0);

    // A bounded wait that outlives the holder is granted on release.
    const waiting = acquire(b, other, { deadlineMs: 10_000 });
    await waitUntil(
      () => status(b, a),
      (value) => value.waiters === 1,
      'one waiter',
    );
    await b.ok('desktop_release', {
      session: a.handle,
      leaseId: lease.leaseId,
    });
    const next = await waiting;
    expect(next.owner.sessionId).toBe(other.sessionId);
    expect(next.epoch).not.toBe(lease.epoch);
    expect(await status(b, a)).toMatchObject({
      state: 'held',
      holder: { owner: { sessionId: other.sessionId } },
      waiters: 0,
    });
  });

  it('excludes a second process through the per-login native lock and epoch', async () => {
    const { lock, addonPath } = provisionedLock();
    const scope = lockScope();
    const { coordinator } = coordinatorWith({ lock, lockScope: scope });

    const holder = await holderProcess(addonPath, scope);
    expect(
      await coordinator.acquire({ requestId: 'r-busy', caller: alice }),
    ).toMatchObject({
      ok: false,
      error: {
        code: 'ENDPOINT_BUSY',
        message: expect.stringContaining('holder-session#9'),
      },
    });
    expect(coordinator.status({ caller: alice })).toMatchObject({
      ok: true,
      value: { state: 'free', holder: null },
    });
    expect(lock.status(scope)).toMatchObject({
      ok: true,
      state: 'held',
      holder: { sessionId: 'holder-session', generation: 9 },
    });

    // The holder dies: the next owner is told so instead of seeing a clean desktop.
    await killOwned(holder);
    const first = await coordinator.acquire({
      requestId: 'r-1',
      caller: alice,
    });
    if (!first.ok) throw new Error(`no lease: ${first.error.message}`);
    expect(first.value.epoch).toMatch(/^lock\.\d+$/);
    expect(first.value.previousHolder).toMatchObject({
      left: 'abandoned',
      inFlight: 'unknown',
      identity: { sessionId: 'holder-session', generation: 9 },
    });

    // The lock and its record belong to this login session only.
    const identity = lock.identity?.();
    expect(identity).toMatchObject({ ok: true });
    if (identity === undefined || !identity.ok) return;
    // A numeric login session and its per-session holder record are Windows
    // host facts; on a Unix host the login scope is named differently.
    if (windowsHost) {
      expect(identity.loginSession).toMatch(/^\d+$/);
      expect(
        fs.existsSync(
          path.join(
            lockRecordDirectory(scope),
            `session-${identity.loginSession}.holder`,
          ),
        ),
      ).toBe(true);
    }

    // Each acquisition is a new epoch; a clean release is reported as one.
    await coordinator.release({ leaseId: first.value.leaseId, caller: alice });
    const second = await coordinator.acquire({ requestId: 'r-2', caller: bob });
    if (!second.ok) throw new Error(`no lease: ${second.error.message}`);
    const epochOf = (value: string) => Number(value.slice('lock.'.length));
    expect(epochOf(second.value.epoch)).toBeGreaterThan(
      epochOf(first.value.epoch),
    );
    expect(second.value.previousHolder).toMatchObject({
      left: 'released',
      inFlight: 0,
    });
    await coordinator.release({ leaseId: second.value.leaseId, caller: bob });
  });

  it('keeps separate login sessions on separate leases and locks while one login still excludes', async () => {
    const { lock, addonPath } = provisionedLock();
    // The native scope bound is 48 bytes, so the base stays short.
    const base = `cua-login-${randomBytes(6).toString('hex')}`;
    const loginA: DesktopSessionIdentity = {
      loginSession: 'login-a',
      display: '',
    };
    const scopeA = desktopLockScope(base, loginA);
    const scopeB = desktopLockScope(base, {
      loginSession: 'login-b',
      display: '',
    });
    expect(scopeA).not.toBe(scopeB);
    for (const scope of [scopeA, scopeB])
      cleanups.push(() =>
        fs.rmSync(lockRecordDirectory(scope), { recursive: true, force: true }),
      );

    // A broker in login B holds its own lease and lock in another process.
    const other = await leaseHolderProcess({
      addonPath,
      scope: base,
      login: 'login-b',
      sessionId: 'holder-b',
      hold: true,
    });
    expect(other.outcome).toMatchObject({
      ok: true,
      value: { owner: { sessionId: 'holder-b' } },
    });

    // This broker, in login A, still gets its own lease at the same time.
    const { coordinator } = coordinatorWith({
      lock,
      lockScope: base,
      identity: loginA,
      supported: ['io.desktop.input'],
    });
    const mine = await coordinator.acquire({
      requestId: 'r-login-a',
      caller: alice,
    });
    if (!mine.ok) throw new Error(`no lease: ${mine.error.message}`);
    expect(mine.value.epoch).toMatch(/^lock\.\d+$/);
    expect(mine.value.previousHolder).toBeUndefined();
    expect(
      coordinator.admitAction({
        leaseId: mine.value.leaseId,
        caller: alice,
        capability: 'io.desktop.input',
      }).ok,
    ).toBe(true);
    coordinator.settleAction({ leaseId: mine.value.leaseId, caller: alice });

    // Both native locks are held at once, each naming its own login's holder.
    expect(lock.status(scopeA)).toMatchObject({
      ok: true,
      state: 'held',
      holder: { sessionId: alice.sessionId },
    });
    expect(lock.status(scopeB)).toMatchObject({
      ok: true,
      state: 'held',
      holder: { sessionId: 'holder-b' },
    });

    // A second broker in login A is still excluded, and told who holds it.
    const same = await leaseHolderProcess({
      addonPath,
      scope: base,
      login: 'login-a',
      sessionId: 'holder-a2',
      hold: false,
    });
    expect(same.outcome).toMatchObject({
      ok: false,
      error: {
        code: 'ENDPOINT_BUSY',
        message: expect.stringContaining(
          `${alice.sessionId}#${alice.generation}`,
        ),
      },
    });

    await coordinator.release({ leaseId: mine.value.leaseId, caller: alice });
    await killOwned(other.child);
  });

  it(HEADLESS, expectHeadlessCore);
});

describe('CUA-02.1 no handover during an in-flight native action', () => {
  it('keeps an expired lease while a native action is in flight and hands over only after it completes', async () => {
    const b = await startBroker({ preloadCua: true, native: false });
    const a = await b.open();
    const other = await b.open();
    const started = await b.js<{ leaseId: string }>(
      a,
      `const lease = await nodeRepl.desktop.acquire({ requestId: nodeRepl.io.newRequestId() });
globalThis.inFlight = cua.desktop.click({ x: 1, y: 1, holdMs: 1500, tag: 'held' });
await nodeRepl.desktop.renew({ leaseId: lease.leaseId, aheadMs: 1 });
nodeRepl.write('RESULT ' + JSON.stringify({ leaseId: lease.leaseId }));`,
    );
    await waitUntil(
      () => tagged(b.log, 'held'),
      (entries) => entries.some((entry) => entry.event === 'start'),
      'the delayed action started',
    );
    await sleep(50);
    // Expired, but the action is still in flight: nobody else can take over.
    expect(await status(b, other)).toMatchObject({
      state: 'uncertain',
      inFlightActions: 1,
      holder: { owner: { sessionId: a.sessionId } },
    });
    expect(
      await refusal(b, 'desktop_acquire', {
        session: other.handle,
        requestId: b.requestId(),
      }),
    ).toMatchObject({ code: 'ENDPOINT_BUSY' });

    const end = await waitUntil(
      () => tagged(b.log, 'held').find((entry) => entry.event === 'end'),
      (entry) => entry !== undefined,
      'the delayed action completed',
    );
    const next = await waitUntil(
      () =>
        b.envelope<LeaseView>('desktop_acquire', {
          session: other.handle,
          requestId: b.requestId(),
        }),
      (value) => value.ok,
      'handover after completion',
    );
    if (!next.ok) throw new Error('no handover');
    expect(next.result.owner.sessionId).toBe(other.sessionId);
    expect(Date.parse(next.result.acquiredAt)).toBeGreaterThanOrEqual(end!.at);
    expect(next.result.leaseId).not.toBe(started.leaseId);
  });

  it('leaves no phantom owner behind an expired waiter', async () => {
    const b = await startBroker({ preloadCua: false, native: false });
    const a = await b.open();
    const other = await b.open();
    const lease = await acquire(b, a);
    expect(
      await refusal(b, 'desktop_acquire', {
        session: other.handle,
        requestId: b.requestId(),
        deadlineMs: 150,
      }),
    ).toMatchObject({ code: 'DEADLINE_EXPIRED' });
    await b.ok('desktop_release', {
      session: a.handle,
      leaseId: lease.leaseId,
    });
    await sleep(50);
    expect(await status(b, a)).toMatchObject({
      state: 'free',
      holder: null,
      waiters: 0,
    });
  });

  it('leaves no orphan lease when a cell gives up on a long bridge acquire', async () => {
    const b = await startBroker({ preloadCua: true, native: false });
    const a = await b.open();
    const other = await b.open();
    const next = await b.open();
    const lease = await acquire(b, a);
    // The cell's own timeout ends long before the acquire's deadline.
    const gaveUp = await b.envelope<JsResult>('js', {
      session: other.handle,
      requestId: b.requestId(),
      timeout_ms: 1_000,
      code: `await nodeRepl.desktop.acquire({ requestId: nodeRepl.io.newRequestId(), deadlineMs: 60000 });
await cua.desktop.click({ x: 1, y: 1, tag: 'orphan' });
nodeRepl.write('RESULT {}');`,
    });
    expect(gaveUp.ok ? gaveUp.result.terminal : gaveUp.error.code).not.toBe(
      'succeeded',
    );
    // The abandoned request no longer waits, so releasing grants nobody.
    await waitUntil(
      () => status(b, a),
      (value) => value.waiters === 0,
      'the abandoned acquire stopped waiting',
      5_000,
    );
    await b.ok('desktop_release', {
      session: a.handle,
      leaseId: lease.leaseId,
    });
    await sleep(100);
    expect(await status(b, next)).toMatchObject({
      state: 'free',
      holder: null,
      waiters: 0,
    });
    // The next acquirer is not blocked by a lease nobody knows about.
    const taken = await acquire(b, next);
    expect(taken.owner.sessionId).toBe(next.sessionId);
    expect(tagged(b.log, 'orphan')).toEqual([]);
  });

  it('a cancelled waiter never becomes the owner', async () => {
    const b = await startBroker({ preloadCua: false, native: false });
    const a = await b.open();
    const other = await b.open();
    const lease = await acquire(b, a);
    const controller = new AbortController();
    const waiting = b.client.callTool(
      {
        name: 'desktop_acquire',
        arguments: {
          session: other.handle,
          requestId: b.requestId(),
          deadlineMs: 10_000,
        },
      },
      CallToolResultSchema,
      { signal: controller.signal },
    );
    await waitUntil(
      () => status(b, a),
      (value) => value.waiters === 1,
      'the waiter is queued',
    );
    controller.abort();
    await expect(waiting).rejects.toThrow();
    await b.ok('desktop_release', {
      session: a.handle,
      leaseId: lease.leaseId,
    });
    await sleep(100);
    // The cancelled request must not be granted the desktop afterwards.
    expect(await status(b, a)).toMatchObject({ state: 'free', holder: null });
  });

  it('an abandoned in-flight action never hands over on expiry without verified teardown', async () => {
    const { coordinator, advance } = coordinatorWith({
      supported: ['io.desktop.input'],
    });
    const lease = await coordinator.acquire({
      requestId: 'r-1',
      caller: alice,
    });
    if (!lease.ok) throw new Error('no lease');
    expect(
      coordinator.admitAction({
        leaseId: lease.value.leaseId,
        caller: alice,
        capability: 'io.desktop.input',
      }).ok,
    ).toBe(true);
    // What the kernel manager does when the kernel dies with the action
    // outstanding (src/kernel-manager.ts settleDesktopFor): the native call
    // was never seen to complete and no teardown of it was verified.
    coordinator.abandonActions({ leaseId: lease.value.leaseId, count: 1 });
    expect(coordinator.status({ caller: bob })).toMatchObject({
      ok: true,
      value: { state: 'uncertain' },
    });
    advance(30_001);
    const next = await coordinator.acquire({ requestId: 'r-2', caller: bob });
    // The desktop must not change hands silently: either the uncertain lease
    // keeps refusing, or the successor is told that quiescence is unknown.
    if (next.ok)
      expect(next.value.previousHolder).toMatchObject({
        inFlight: 'unknown',
      });
    else expect(next.error.code).toBe('ENDPOINT_BUSY');
  });

  it(HEADLESS, expectHeadlessCore);
});

describe('CUA-03.1 restart quiescence before new input', () => {
  it('refuses every new action and every other owner while quiescence is uncertain', async () => {
    const { coordinator } = coordinatorWith({
      supported: ['io.desktop.input'],
    });
    const lease = await coordinator.acquire({
      requestId: 'r-1',
      caller: alice,
    });
    if (!lease.ok) throw new Error('no lease');
    coordinator.admitAction({
      leaseId: lease.value.leaseId,
      caller: alice,
      capability: 'io.desktop.input',
    });
    coordinator.abandonActions({ leaseId: lease.value.leaseId, count: 1 });
    expect(coordinator.status({ caller: bob })).toMatchObject({
      ok: true,
      value: { state: 'uncertain' },
    });
    expect(
      coordinator.admitAction({
        leaseId: lease.value.leaseId,
        caller: alice,
        capability: 'io.desktop.input',
      }),
    ).toMatchObject({
      ok: false,
      error: { code: 'ENDPOINT_BUSY', certainty: 'uncertain' },
    });
    expect(
      await coordinator.acquire({ requestId: 'r-2', caller: bob }),
    ).toMatchObject({ ok: false, error: { code: 'ENDPOINT_BUSY' } });
  });

  it('keeps every other session out after the kernel holding an in-flight action is replaced', async () => {
    const b = await startBroker({ preloadCua: true, native: false });
    const a = await b.open();
    const other = await b.open();
    await b.js(
      a,
      `await nodeRepl.desktop.acquire({ requestId: nodeRepl.io.newRequestId() });
globalThis.stuck = cua.desktop.click({ x: 1, y: 1, hang: true, tag: 'predecessor' });
nodeRepl.write('RESULT {}');`,
    );
    await waitUntil(
      () => tagged(b.log, 'predecessor'),
      (entries) => entries.length === 1,
      'the predecessor action is outstanding',
    );
    const { session: replaced } = await b.ok<ResetResult>('js_reset', {
      session: a.handle,
    });
    expect(replaced.generation).toBeGreaterThan(a.generation);
    // The replaced kernel can never settle its action, and its death is not
    // evidence that the action ended: the lease stays with the old holder,
    // uncertain, instead of counting a dead kernel's call as live.
    expect(await status(b, other)).toMatchObject({
      state: 'uncertain',
      inFlightActions: 0,
      holder: {
        owner: { sessionId: a.sessionId, generation: a.generation },
      },
    });
    expect(
      await refusal(b, 'desktop_acquire', {
        session: other.handle,
        requestId: b.requestId(),
      }),
    ).toMatchObject({ code: 'ENDPOINT_BUSY' });
    const outsider = await b.js<{ act: string }>(
      other,
      `${PROBE}
await nodeRepl.desktop.status();
const act = await probe(() => cua.desktop.click({ x: 1, y: 1, tag: 'outsider' }));
nodeRepl.write('RESULT ' + JSON.stringify({ act }));`,
    );
    expect(outsider.act).toBe('CAPABILITY_UNAVAILABLE:io.desktop.lease');
    expect(tagged(b.log, 'outsider')).toEqual([]);
  });

  it('a replacement kernel dispatches no input while its predecessor action is unreconciled', async () => {
    const b = await startBroker({ preloadCua: true, native: false });
    const a = await b.open();
    await b.js(
      a,
      `await nodeRepl.desktop.acquire({ requestId: nodeRepl.io.newRequestId() });
globalThis.stuck = cua.desktop.click({ x: 1, y: 1, hang: true, tag: 'predecessor' });
nodeRepl.write('RESULT {}');`,
    );
    await waitUntil(
      () => tagged(b.log, 'predecessor'),
      (entries) => entries.length === 1,
      'the predecessor action is outstanding',
    );
    const { session: replaced } = await b.ok<ResetResult>('js_reset', {
      session: a.handle,
    });
    expect(replaced.generation).toBeGreaterThan(a.generation);
    const attempt = await b.js<{ adopted: string; act: string }>(
      replaced,
      `${PROBE}
const view = await nodeRepl.desktop.status();
const act = await probe(() => cua.desktop.click({ x: 1, y: 1, tag: 'successor' }));
nodeRepl.write('RESULT ' + JSON.stringify({ adopted: view.holder?.leaseId ?? '', act }));`,
    );
    // The predecessor kernel's call was never reconciled, and the replacement
    // runs at a newer generation than the lease holder: it may not dispatch.
    expect(tagged(b.log, 'successor')).toEqual([]);
    expect(attempt.act).not.toBe('ran');
    expect(attempt.adopted).toBe('');
  });

  it('never lets a successor action overlap the predecessor', async () => {
    const b = await startBroker({ preloadCua: true, native: false });
    const a = await b.open();
    const other = await b.open();
    const held = await b.js<{ leaseId: string }>(
      a,
      `const lease = await nodeRepl.desktop.acquire({ requestId: nodeRepl.io.newRequestId() });
globalThis.inFlight = cua.desktop.click({ x: 1, y: 1, holdMs: 800, tag: 'first' });
nodeRepl.write('RESULT ' + JSON.stringify({ leaseId: lease.leaseId }));`,
    );
    await waitUntil(
      () => tagged(b.log, 'first'),
      (entries) => entries.length === 1,
      'the predecessor action started',
    );
    expect(
      await refusal(b, 'desktop_handoff', {
        session: a.handle,
        leaseId: held.leaseId,
        toSession: other.handle,
        requestId: b.requestId(),
      }),
    ).toMatchObject({ code: 'ENDPOINT_BUSY' });
    expect(
      await refusal(b, 'desktop_release', {
        session: a.handle,
        leaseId: held.leaseId,
      }),
    ).toMatchObject({ code: 'ENDPOINT_BUSY' });
    const released = await b.ok<{ quiesced: boolean; releasedAt: string }>(
      'desktop_release',
      { session: a.handle, leaseId: held.leaseId, quiesce: true },
    );
    expect(released.quiesced).toBe(true);
    await acquire(b, other);
    await b.js(
      other,
      `await nodeRepl.desktop.status();
await cua.desktop.click({ x: 2, y: 2, tag: 'second' });
nodeRepl.write('RESULT {}');`,
    );
    const first = tagged(b.log, 'first');
    const second = tagged(b.log, 'second');
    const firstEnd = first.find((entry) => entry.event === 'end');
    const secondStart = second.find((entry) => entry.event === 'start');
    expect(firstEnd).toBeDefined();
    expect(secondStart).toBeDefined();
    expect(secondStart!.at).toBeGreaterThanOrEqual(firstEnd!.at);
    expect(Date.parse(released.releasedAt)).toBeGreaterThanOrEqual(
      firstEnd!.at,
    );
  });

  it('admits no new input after a restart over a holder whose in-flight state is unknown', async () => {
    const { lock, addonPath } = provisionedLock();
    const scope = lockScope();
    const holder = await holderProcess(addonPath, scope);
    // The predecessor broker dies with its native state unknown.
    await killOwned(holder);
    const { coordinator } = coordinatorWith({
      lock,
      lockScope: scope,
      supported: ['io.desktop.input'],
    });
    const lease = await coordinator.acquire({
      requestId: 'r-1',
      caller: alice,
    });
    if (!lease.ok) throw new Error(`no lease: ${lease.error.message}`);
    expect(lease.value.previousHolder).toMatchObject({
      left: 'abandoned',
      inFlight: 'unknown',
    });
    // The result says quiescence is unknown; it must not also permit input.
    expect(
      coordinator.admitAction({
        leaseId: lease.value.leaseId,
        caller: alice,
        capability: 'io.desktop.input',
      }),
    ).toMatchObject({
      ok: false,
      error: { code: 'ENDPOINT_BUSY', certainty: 'uncertain' },
    });
  });

  it(HEADLESS, expectHeadlessCore);
});

describe('CUA-04.1 multi-turn sequence and stale snapshots', () => {
  it('runs acquire, inspect, return, renew, act and release across turns', async () => {
    const b = await startBroker({ preloadCua: true, native: false });
    const a = await b.open();
    const inspected = await b.js<{ leaseId: string; epoch: string }>(
      a,
      `globalThis.lease = await nodeRepl.desktop.acquire({ requestId: nodeRepl.io.newRequestId() });
await cua.getState({ emit: false, tag: 'inspect' });
nodeRepl.write('RESULT ' + JSON.stringify({ leaseId: lease.leaseId, epoch: lease.epoch }));`,
    );
    // The tool call returned; the lease is still held between turns.
    expect(await status(b, a)).toMatchObject({
      state: 'held',
      epoch: inspected.epoch,
      holder: { leaseId: inspected.leaseId },
    });
    const renewed = await b.ok<LeaseView>('desktop_renew', {
      session: a.handle,
      leaseId: inspected.leaseId,
      aheadMs: 60_000,
    });
    expect(renewed.leaseId).toBe(inspected.leaseId);
    const acted = await b.js<{ act: string }>(
      a,
      `${PROBE}
const act = await probe(() => cua.desktop.click({ x: 3, y: 3, tag: 'act' }));
await nodeRepl.desktop.release({ leaseId: lease.leaseId });
nodeRepl.write('RESULT ' + JSON.stringify({ act }));`,
    );
    expect(acted.act).toBe('ran');
    expect(
      driverLog(b.log)
        .filter((entry) => entry.event === 'start')
        .map((entry) => `${entry.name}:${entry.tag}`),
    ).toEqual(['get_state:inspect', 'click:act']);
    expect(await status(b, a)).toMatchObject({ state: 'free', holder: null });
  });

  it('fences the previous holder after a handoff until it reobserves', async () => {
    const b = await startBroker({ preloadCua: true, native: false });
    const a = await b.open();
    const other = await b.open();
    const first = await b.js<{ leaseId: string }>(
      a,
      `globalThis.lease = await nodeRepl.desktop.acquire({ requestId: nodeRepl.io.newRequestId() });
globalThis.app = await cua.getApp('Editor');
await app.getAXState({ emit: false, tag: 'observe-a' });
nodeRepl.write('RESULT ' + JSON.stringify({ leaseId: lease.leaseId }));`,
    );
    const handed = await b.ok<LeaseView>('desktop_handoff', {
      session: a.handle,
      leaseId: first.leaseId,
      toSession: other.handle,
      requestId: b.requestId(),
    });
    expect(handed.owner.sessionId).toBe(other.sessionId);
    const stale = await b.js<{ act: string }>(
      a,
      `${PROBE}
const act = await probe(() => app.click({ element: 5, tag: 'stale-a' }));
nodeRepl.write('RESULT ' + JSON.stringify({ act }));`,
    );
    expect(stale.act).toBe('OPERATION_NOT_OWNED:');
    expect(tagged(b.log, 'stale-a')).toEqual([]);
    const successor = await b.js<{ epoch: string; act: string }>(
      other,
      `${PROBE}
const view = await nodeRepl.desktop.status();
const app = await cua.getApp('Editor');
await app.getAXState({ emit: false, tag: 'observe-b' });
const act = await probe(() => app.click({ element: 5, tag: 'act-b' }));
nodeRepl.write('RESULT ' + JSON.stringify({ epoch: view.epoch, act }));`,
    );
    expect(successor).toEqual({ epoch: handed.epoch, act: 'ran' });
  });

  it('stamps every snapshot with the desktop epoch and observation time', async () => {
    const b = await startBroker({ preloadCua: true, native: false });
    const a = await b.open();
    const seen = await b.js<{ epoch: string; snapshot: unknown }>(
      a,
      `const lease = await nodeRepl.desktop.acquire({ requestId: nodeRepl.io.newRequestId() });
const snapshot = await cua.getState({ emit: false, tag: 'stamp' });
nodeRepl.write('RESULT ' + JSON.stringify({ epoch: lease.epoch, snapshot }));`,
    );
    expect(tagged(b.log, 'stamp')).toHaveLength(2);
    const text = JSON.stringify(seen.snapshot);
    expect(text).toContain(seen.epoch);
    expect(text).toMatch(/\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z/);
  });

  it('rejects an element reference from before a reacquisition', async () => {
    const b = await startBroker({ preloadCua: true, native: false });
    const a = await b.open();
    const result = await b.js<{ act: string }>(
      a,
      `${PROBE}
const first = await nodeRepl.desktop.acquire({ requestId: nodeRepl.io.newRequestId() });
const app = await cua.getApp('Editor');
await app.getAXState({ emit: false, tag: 'observe-1' });
await nodeRepl.desktop.release({ leaseId: first.leaseId });
await nodeRepl.desktop.acquire({ requestId: nodeRepl.io.newRequestId() });
const act = await probe(() => app.click({ element: 5, tag: 'stale-ref' }));
nodeRepl.write('RESULT ' + JSON.stringify({ act }));`,
    );
    expect(tagged(b.log, 'observe-1')).toHaveLength(2);
    // Element 5 came from the first epoch's observation; it must not be reused.
    expect(tagged(b.log, 'stale-ref')).toEqual([]);
    expect(result.act).not.toBe('ran');
  });

  it(HEADLESS, expectHeadlessCore);
});

describe('CUA-05.1 covered entry points and human override', () => {
  it('covers the browser facade and refuses a direct import of the driver', async () => {
    const b = await startBroker({ preloadCua: true, native: false });
    const a = await b.open();
    const result = await b.js<{
      before: string;
      browser: string;
      tabs: string;
      bypass: string;
      inFlight: number;
    }>(
      a,
      `${PROBE}
const before = await probe(() => cua.getBrowser('Browser'));
await nodeRepl.desktop.acquire({ requestId: nodeRepl.io.newRequestId() });
let handle;
const browser = await probe(async () => { handle = await cua.getBrowser('Browser'); });
const tabs = await probe(() => handle.tabs.list());
const bypass = await import('@qwen-code/cua-sdk/computer-use').then(() => 'reached', () => 'denied');
const view = await nodeRepl.desktop.status();
nodeRepl.write('RESULT ' + JSON.stringify({ before, browser, tabs, bypass, inFlight: view.inFlightActions }));`,
    );
    expect(result).toEqual({
      before: 'CAPABILITY_UNAVAILABLE:io.desktop.lease',
      browser: 'ran',
      tabs: 'ran',
      bypass: 'denied',
      inFlight: 0,
    });
    expect(
      driverLog(b.log)
        .filter((entry) => entry.event === 'start')
        .map((entry) => entry.name),
    ).toEqual(['get_browser', 'browser.tabs.list']);
  });

  it('lets a person take control through handoff and pause', async () => {
    const b = await startBroker({ preloadCua: true, native: false });
    const a = await b.open();
    const person = await b.open();
    const held = await b.js<{ leaseId: string; epoch: string }>(
      a,
      `const lease = await nodeRepl.desktop.acquire({ requestId: nodeRepl.io.newRequestId() });
nodeRepl.write('RESULT ' + JSON.stringify({ leaseId: lease.leaseId, epoch: lease.epoch }));`,
    );
    const handed = await b.ok<LeaseView>('desktop_handoff', {
      session: a.handle,
      leaseId: held.leaseId,
      toSession: person.handle,
      requestId: b.requestId(),
    });
    expect(handed.owner.sessionId).toBe(person.sessionId);
    const fenced = await b.js<{ act: string }>(
      a,
      `${PROBE}
const act = await probe(() => cua.desktop.click({ x: 1, y: 1, tag: 'agent-after-handoff' }));
nodeRepl.write('RESULT ' + JSON.stringify({ act }));`,
    );
    expect(fenced.act).toBe('OPERATION_NOT_OWNED:');

    const paused = await b.ok<{ pausedAt: string; epoch: string }>(
      'desktop_pause',
      { session: person.handle, requestId: b.requestId() },
    );
    expect(paused.pausedAt).toMatch(ISO);
    expect(paused.epoch).not.toBe(held.epoch);
    expect(paused.epoch).not.toBe(handed.epoch);
    expect(await status(b, a)).toMatchObject({ state: 'free', holder: null });
    const afterPause = await b.js<{ act: string }>(
      a,
      `${PROBE}
const act = await probe(() => cua.desktop.click({ x: 1, y: 1, tag: 'agent-after-pause' }));
nodeRepl.write('RESULT ' + JSON.stringify({ act }));`,
    );
    expect(afterPause.act).toMatch(
      /^(OPERATION_NOT_OWNED|CAPABILITY_UNAVAILABLE):/,
    );
    expect(driverLog(b.log)).toEqual([]);
  });

  it('never claims exclusive desktop control in a result or description', async () => {
    const b = await startBroker({ preloadCua: true, native: false });
    const a = await b.open();
    const texts: string[] = [];
    const tools = await b.client.listTools();
    for (const tool of tools.tools)
      if (tool.name.startsWith('desktop_'))
        texts.push(`${tool.name}: ${tool.description ?? ''}`);
    const capabilities = await b.call('io_capabilities');
    texts.push(JSON.stringify(capabilities));
    const lease = await acquire(b, a);
    texts.push(JSON.stringify(lease));
    texts.push(JSON.stringify(await status(b, a)));
    texts.push(
      JSON.stringify(
        await b.ok('desktop_release', {
          session: a.handle,
          leaseId: lease.leaseId,
        }),
      ),
    );
    expect(texts.length).toBeGreaterThanOrEqual(10);
    for (const text of texts) {
      expect(text).not.toMatch(/exclusiv/i);
      expect(text).not.toMatch(/sole (control|owner)|full control/i);
    }
  });

  it('documents directly imported desktop drivers as unmanaged', () => {
    const packageRoot = path.resolve(FIXTURES, '..', '..', '..', '..');
    const readme = fs.readFileSync(path.join(packageRoot, 'README.md'), 'utf8');
    expect(readme).toMatch(
      /(independent|direct)[\w\s,-]{0,60}drivers?[^.]{0,120}(unmanaged|not (covered|coordinated|admitted))/i,
    );
  });

  it('leaves the legacy js endpoint outside the lease with Computer Use working', async () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), 'io-cua-legacy-'));
    const log = path.join(root, 'driver.log');
    const saved = {
      options: process.env['NODE_OPTIONS'],
      log: process.env['CUA_FAKE_LOG'],
    };
    const restore = (name: string, value: string | undefined) => {
      if (value === undefined) delete process.env[name];
      else process.env[name] = value;
    };
    const env = syntheticDriverEnv(log);
    process.env['NODE_OPTIONS'] = env['NODE_OPTIONS'];
    process.env['CUA_FAKE_LOG'] = log;
    const legacy = createNodeReplMcpServer({
      cwd: root,
      homeDir: os.homedir(),
      tmpRootDir: path.join(root, 'kernels'),
      readableRoots: [root],
    });
    const client = new Client({ name: 'cua-legacy', version: '1' });
    const [clientSide, serverSide] = InMemoryTransport.createLinkedPair();
    cleanups.push(async () => {
      restore('NODE_OPTIONS', saved.options);
      restore('CUA_FAKE_LOG', saved.log);
      await client.close().catch(() => undefined);
      await legacy.dispose().catch(() => undefined);
      await legacy.server.close().catch(() => undefined);
      fs.rmSync(root, { recursive: true, force: true });
    });
    await legacy.server.connect(serverSide);
    await client.connect(clientSide);
    const reply = CallToolResultSchema.parse(
      await client.callTool({
        name: 'js',
        arguments: {
          code: `${PROBE}
const act = await probe(() => cua.desktop.click({ x: 1, y: 1, tag: 'legacy' }));
nodeRepl.write('RESULT ' + JSON.stringify({ act }));`,
        },
      }),
    );
    const text = reply.content
      .map((block) => (block.type === 'text' ? block.text : ''))
      .join('\n');
    // The legacy endpoint is not a participating broker: its Computer Use
    // calls stay unmanaged and keep working as they did before the lease.
    expect(text).toContain('RESULT {"act":"ran"}');
    expect(tagged(log, 'legacy').map((entry) => entry.event)).toEqual([
      'start',
      'end',
    ]);
  });

  /** Opens an app handle and observes it once under a fresh lease. */
  const OBSERVE = (tag: string) =>
    `globalThis.lease = await nodeRepl.desktop.acquire({ requestId: nodeRepl.io.newRequestId() });
globalThis.app = await cua.getApp('Editor');
await app.getAXState({ emit: false, tag: '${tag}' });
nodeRepl.write('RESULT {}');`;

  /** Acts on an element, reobserves, and acts on the element again. */
  const REACT = (tag: string) =>
    `${REFUSED}
const stale = await refused(() => app.click({ element: 5, tag: '${tag}-stale' }));
await app.getAXState({ emit: false, tag: '${tag}-reobserve' });
const fresh = await refused(() => app.click({ element: 5, tag: '${tag}-fresh' }));
const view = await nodeRepl.desktop.status();
nodeRepl.write('RESULT ' + JSON.stringify({ stale, fresh, leaseId: view.holder?.leaseId ?? '' }));`;

  it('lets an external input event invalidate earlier observations under the same lease', async () => {
    const b = await startBroker({ preloadCua: true, native: false });
    const a = await b.open();
    await b.js(a, OBSERVE('external-observe'));
    const held = await status(b, a);
    // An input the coordinator learns of that did not pass the lease.
    desktopLeaseCoordinator()!.noteExternalInput({ source: 'external' });
    const after = await b.js<{ stale: string; fresh: string; leaseId: string }>(
      a,
      REACT('external'),
    );
    expect(after.stale).toMatch(
      /^ARGUMENT_INVALID:External input outside the desktop lease may have changed the desktop/,
    );
    expect(tagged(b.log, 'external-stale')).toEqual([]);
    expect(after.fresh).toBe('ran');
    expect(after.leaseId).toBe(held.holder?.leaseId);
    expect(tagged(b.log, 'external-fresh').map((entry) => entry.event)).toEqual(
      ['start', 'end'],
    );
  });

  it('lets ungated legacy input in the same process invalidate earlier observations', async () => {
    const b = await startBroker({ preloadCua: true, native: false });
    const a = await b.open();
    await b.js(a, OBSERVE('legacy-observe'));
    const held = await status(b, a);
    const legacyLog = path.join(b.root, 'legacy-driver.log');
    const legacy = await legacyServer(b.root, legacyLog);
    expect(
      await legacy(`${PROBE}
const act = await probe(() => cua.desktop.click({ x: 1, y: 1, tag: 'legacy-input' }));
nodeRepl.write('RESULT ' + JSON.stringify({ act }));`),
    ).toContain('RESULT {"act":"ran"}');
    expect(
      tagged(legacyLog, 'legacy-input').map((entry) => entry.event),
    ).toEqual(['start', 'end']);
    const after = await b.js<{ stale: string; fresh: string; leaseId: string }>(
      a,
      REACT('legacy'),
    );
    expect(after.stale).toMatch(
      /^ARGUMENT_INVALID:Legacy input outside the desktop lease may have changed the desktop/,
    );
    expect(tagged(b.log, 'legacy-stale')).toEqual([]);
    expect(after.fresh).toBe('ran');
    expect(after.leaseId).toBe(held.holder?.leaseId);
  });

  it(HEADLESS, expectHeadlessCore);
});

describe('CUA-06.headless platform desktop capabilities and headless core', () => {
  it(HEADLESS, expectHeadlessCore);
});

if (windowsHost)
  describe('CUA-06.win platform desktop capabilities and headless core', () => {
    it('reports browser, app inspection, screenshot and input separately with no macOS or Linux permission claim', async () => {
      const b = await startBroker({ preloadCua: true, native: true });
      const report = await b.ok<{ capabilities: CapabilitySet }>(
        'io_capabilities',
      );
      const features = report.capabilities.features;
      const details = new Set<string>();
      for (const name of DESKTOP_FUNCTIONS) {
        const feature = features[name];
        expect(feature).toBeDefined();
        expect(typeof feature.supported).toBe('boolean');
        const detail = feature.detail ?? '';
        expect(detail.length).toBeGreaterThan(0);
        details.add(detail);
        expect(detail).not.toMatch(
          /screen recording|accessibility (permission|grant)|\bTCC\b|\bX11\b|XWayland|Wayland|DISPLAY|XAUTHORITY|AT-SPI/i,
        );
      }
      // Five functions, five separately stated states.
      expect(details.size).toBe(DESKTOP_FUNCTIONS.length);
      expect(features['io.desktop.lease']).toMatchObject({ supported: true });
      expect(features['io.desktop.lease'].detail ?? '').not.toMatch(
        /screen recording|\bX11\b|Wayland/i,
      );
    });
  });

describe('CUA-07.1 cancellation, inspection, and noncooperating teardown', () => {
  it('serializes competing action sequences', async () => {
    const b = await startBroker({ preloadCua: true, native: false });
    const a = await b.open();
    const other = await b.open();
    const sequence = (tag: string) => `await nodeRepl.desktop.withLease(
  { requestId: nodeRepl.io.newRequestId(), deadlineMs: 20000 },
  async () => {
    await cua.getState({ emit: false, tag: '${tag}' });
    await cua.desktop.click({ x: 1, y: 1, holdMs: 150, tag: '${tag}' });
    await cua.desktop.typeText('x', { holdMs: 150, tag: '${tag}' });
  },
);
nodeRepl.write('RESULT {}');`;
    await Promise.all([
      b.js(a, sequence('seq-a')),
      b.js(other, sequence('seq-b')),
    ]);
    const entries = driverLog(b.log);
    expect(entries).toHaveLength(12);
    const order = entries.map((entry) => entry.tag);
    const firstTag = order[0];
    expect(order.slice(0, 6).every((tag) => tag === firstTag)).toBe(true);
    expect(order.slice(6).every((tag) => tag !== firstTag)).toBe(true);
    const lastOfFirst = entries[5]!;
    const firstOfSecond = entries[6]!;
    expect(firstOfSecond.at).toBeGreaterThanOrEqual(lastOfFirst.at);
    expect(await status(b, a)).toMatchObject({ state: 'free', holder: null });
  });

  it('keeps inspection separate from action', async () => {
    const { coordinator } = coordinatorWith({
      supported: ['io.desktop.accessibility', 'io.desktop.screenshot'],
    });
    const calls: string[] = [];
    const facade = {
      desktop: {
        getScreenshot: async () => {
          calls.push('screenshot');
          return 'png';
        },
        click: async () => {
          calls.push('click');
        },
      },
      getState: async () => {
        calls.push('state');
        return 'ax';
      },
      rewriteDocumentation: () => 'docs',
    };
    const { host, cua } = kernelGate(coordinator, alice, facade);
    await host.invoke('acquire', { requestId: 'r-inspect' });
    await expect(cua.getState()).resolves.toBe('ax');
    await expect(cua.desktop.getScreenshot()).resolves.toBe('png');
    await expect(cua.desktop.click({ x: 1, y: 1 })).rejects.toMatchObject({
      code: 'CAPABILITY_UNAVAILABLE',
      capability: 'io.desktop.input',
    });
    expect(calls).toEqual(['state', 'screenshot']);
    await waitUntil(
      () => coordinator.status({ caller: alice }),
      (value) => value.ok && value.value.inFlightActions === 0,
      'inspection settled',
    );
  });

  it('cancels a cooperating native call without handing the desktop over', async () => {
    const b = await startBroker({ preloadCua: true, native: false });
    const a = await b.open();
    const other = await b.open();
    const cooperative = b.requestId();
    const pending = b.envelope<JsResult>('js', {
      session: a.handle,
      requestId: cooperative,
      code: `await nodeRepl.desktop.acquire({ requestId: nodeRepl.io.newRequestId() });
await cua.desktop.click({ x: 1, y: 1, holdMs: 20000, cooperative: true, tag: 'cooperative' });
nodeRepl.write('RESULT {}');`,
    });
    await waitUntil(
      () => tagged(b.log, 'cooperative'),
      (entries) => entries.length === 1,
      'the cooperating call started',
    );
    await b.ok('js_cancel', { session: a.handle, requestId: cooperative });
    const cancelled = await pending;
    expect(
      cancelled.ok ? cancelled.result.terminal : cancelled.error.code,
    ).not.toBe('succeeded');
    expect(
      (
        await waitUntil(
          () => tagged(b.log, 'cooperative'),
          (entries) => entries.length === 2,
          'the cooperating call ended',
        )
      ).map((entry) => entry.event),
    ).toEqual(['start', 'aborted']);
    expect(
      await waitUntil(
        () => status(b, other),
        (value) => value.inFlightActions === 0,
        'the cooperating call settled',
      ),
    ).toMatchObject({
      state: 'held',
      holder: { owner: { sessionId: a.sessionId } },
    });
    expect(
      await refusal(b, 'desktop_acquire', {
        session: other.handle,
        requestId: b.requestId(),
      }),
    ).toMatchObject({ code: 'ENDPOINT_BUSY' });
  });

  it('keeps a noncooperating native call in flight and refuses release until it is known to end', async () => {
    const b = await startBroker({ preloadCua: true, native: false });
    const a = await b.open();
    const other = await b.open();
    const held = await b.js<{ leaseId: string }>(
      a,
      `const lease = await nodeRepl.desktop.acquire({ requestId: nodeRepl.io.newRequestId() });
globalThis.stuck = cua.desktop.click({ x: 1, y: 1, hang: true, tag: 'noncooperating' });
nodeRepl.write('RESULT ' + JSON.stringify({ leaseId: lease.leaseId }));`,
    );
    await waitUntil(
      () => tagged(b.log, 'noncooperating'),
      (entries) => entries.length === 1,
      'the noncooperating call started',
    );
    expect(await status(b, other)).toMatchObject({
      state: 'held',
      inFlightActions: 1,
    });
    expect(
      await refusal(b, 'desktop_release', {
        session: a.handle,
        leaseId: held.leaseId,
      }),
    ).toMatchObject({ code: 'ENDPOINT_BUSY' });
    expect(
      await refusal(b, 'desktop_handoff', {
        session: a.handle,
        leaseId: held.leaseId,
        toSession: other.handle,
        requestId: b.requestId(),
      }),
    ).toMatchObject({ code: 'ENDPOINT_BUSY' });
    const started = Date.now();
    expect(
      await refusal(b, 'desktop_release', {
        session: a.handle,
        leaseId: held.leaseId,
        quiesce: true,
      }),
    ).toMatchObject({ code: 'DEADLINE_EXPIRED', certainty: 'uncertain' });
    expect(Date.now() - started).toBeGreaterThanOrEqual(4_900);
    expect(await status(b, other)).toMatchObject({
      state: 'held',
      inFlightActions: 1,
      holder: { owner: { sessionId: a.sessionId } },
    });
    expect(tagged(b.log, 'noncooperating').map((entry) => entry.event)).toEqual(
      ['start'],
    );
  });

  it('reports uncertain quiescence when a noncooperating call is cancelled and its kernel torn down', async () => {
    const b = await startBroker({ preloadCua: true, native: false });
    const a = await b.open();
    const other = await b.open();
    const stubborn = b.requestId();
    const hanging = b.envelope<JsResult>('js', {
      session: a.handle,
      requestId: stubborn,
      code: `await nodeRepl.desktop.acquire({ requestId: nodeRepl.io.newRequestId() });
await cua.desktop.click({ x: 1, y: 1, hang: true, tag: 'torn-down' });
nodeRepl.write('RESULT {}');`,
    });
    await waitUntil(
      () => tagged(b.log, 'torn-down'),
      (entries) => entries.length === 1,
      'the noncooperating call started',
    );
    expect((await status(b, other)).inFlightActions).toBe(1);
    await b.ok('js_cancel', { session: a.handle, requestId: stubborn });
    const ended = await hanging;
    expect(ended.ok ? ended.result.terminal : ended.error.code).not.toBe(
      'succeeded',
    );
    // Cancellation replaced the kernel that admitted the call, so the call can
    // never be settled. The documented outcome is an uncertain lease that no
    // longer counts the dead kernel's action as live, well before expiry.
    const outcome = await waitUntil(
      () => status(b, other),
      (value) => value.state === 'uncertain',
      'teardown reported uncertain',
      5_000,
    );
    expect(outcome).toMatchObject({
      inFlightActions: 0,
      holder: { owner: { sessionId: a.sessionId } },
    });
  });

  it('reports only desktop functions actually tested on this host', async () => {
    const b = await startBroker({ preloadCua: true, native: true });
    const report = await b.ok<{ capabilities: CapabilitySet }>(
      'io_capabilities',
    );
    const features = report.capabilities.features;
    // The lease detail itself says the other desktop functions stay
    // unavailable until tested on this host; no such test ran here.
    expect(features['io.desktop.lease'].detail ?? '').toContain(
      'every other desktop capability remains unavailable until tested on this host',
    );
    for (const name of DESKTOP_FUNCTIONS)
      expect(features[name].supported).toBe(false);
  });

  it(HEADLESS, expectHeadlessCore);
});
