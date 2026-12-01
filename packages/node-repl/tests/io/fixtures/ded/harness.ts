/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Shared harness for the DED acceptance clauses (deduplication, retention and
 * clock skew).
 *
 * Every case drives the real MCP tool surface of the experimental broker: the
 * same server object, tool handlers, durable admission service and native
 * execution the CLI starts. The harness adds only what those clauses need and
 * the broker does not expose as a seam:
 *
 * - a controllable clock. The durable admission service samples `Date.now` and
 *   `performance.now`, so the harness offsets both. Large moves are walked in
 *   steps shorter than the session idle expiry and touch the owning session at
 *   every step; a call is then held still at one exact millisecond so that
 *   boundary assertions are exact.
 * - reopen on the same state directory, for restart clauses.
 * - a launch counter that is a real external effect: each program appends one
 *   byte to a marker file.
 */

import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { randomBytes } from 'node:crypto';
import { fileURLToPath } from 'node:url';
import { heldSink, type HeldSink } from '../held-sink.js';

import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';

import { createExperimentalNodeReplMcpServer } from '../../../../src/experimental-server.js';
import { createDefaultLimits } from '../../../../src/io/limits.js';
import type { ListResult } from '../../../../src/io/operations.js';
import type { DiagnosticBundle } from '../../../../src/io/types.js';
import type {
  CapabilitiesResult,
  IoSpec,
  LimitSet,
  OperationStatus,
  SessionDescriptor,
  ToolResult,
} from '../../../../src/io/types.js';

/** Provisioned native artifacts; a development root wins over the build. */
export const NATIVE_ROOT: string =
  process.env['NATIVE_IO_DEVELOPMENT_ROOT'] ??
  path.resolve(
    path.dirname(fileURLToPath(import.meta.url)),
    '..',
    '..',
    '..',
    '..',
    'dist',
    'native',
  );

type Runtime = Awaited<ReturnType<typeof createExperimentalNodeReplMcpServer>>;

const realDateNow = Date.now.bind(Date);
const realPerfNow = performance.now.bind(performance);
let wallShift = 0;
let perfShift = 0;
let held: { readonly date: number; readonly perf: number } | null = null;
let patched = false;

function installClock(): void {
  if (patched) return;
  patched = true;
  Date.now = () => (held === null ? realDateNow() + wallShift : held.date);
  performance.now = () =>
    held === null ? realPerfNow() + perfShift : held.perf;
}

/** Restores the unpatched clock and resets the offset. */
export function restoreClock(): void {
  if (!patched) return;
  held = null;
  wallShift = 0;
  perfShift = 0;
  Date.now = realDateNow;
  performance.now = realPerfNow;
  patched = false;
}

/** The admission facts `io_diagnose` publishes through the real tool. */
export interface DedDiagnostics {
  readonly admissions: number;
  readonly pinned: number;
  readonly pending: number;
  readonly cap: number;
  /** Logical reservation capacity in use, by dimension name. */
  readonly reservations: Readonly<Record<string, number>>;
}

export interface Refusal {
  readonly code: string;
  readonly phase: string;
  readonly message: string;
  readonly dimension?: string;
  readonly retryable?: boolean;
  readonly certainty?: string;
}

export interface DedBrokerOptions {
  /** Defaults to the reviewed defaults. */
  readonly limits?: LimitSet;
  /** Runs once on the fresh state directory before the broker opens it. */
  readonly beforeOpen?: (stateDirectory: string) => void;
}

export interface DedBroker {
  readonly root: string;
  readonly stateDirectory: string;
  readonly tools: readonly string[];
  call<T>(name: string, args?: Record<string, unknown>): Promise<ToolResult<T>>;
  ok<T>(name: string, args?: Record<string, unknown>): Promise<T>;
  refused(name: string, args?: Record<string, unknown>): Promise<Refusal>;
  capabilities(): Promise<CapabilitiesResult>;
  retryTimestamp(): Promise<number>;
  diagnostics(): Promise<DedDiagnostics>;
  requestId(stamp?: number): Promise<string>;
  session(): Promise<string>;
  run(
    spec: IoSpec,
    requestId: string,
    options?: { waitMs?: number; session?: string },
  ): Promise<{ operation: OperationStatus; requestId: string }>;
  status(operation: string, session?: string): Promise<OperationStatus>;
  /** Waits for the requested state with a real condition, never a fixed sleep. */
  waitStatus(
    operation: string,
    predicate: (status: OperationStatus) => boolean,
    label: string,
    session?: string,
  ): Promise<OperationStatus>;
  /** Waits for an idle journal and the expected unresolved-record count. */
  settleAdmission(expectedPinned: number): Promise<DedDiagnostics>;
  /** Waits until the pinned record count returns to `expected`. */
  waitPinned(expected: number): Promise<number>;
  /**
   * io_lookup, retried while the admission commit for that identity is still
   * pending (the documented retryable state) and never for any other error.
   */
  lookup(requestId: string): Promise<unknown>;
  list(session?: string, cursor?: string): Promise<ListResult>;
  /** Walks the clock to `target`, touching the session at every step. */
  advanceTo(target: number, session?: string): Promise<void>;
  /** One clock move with no session walk: forward jumps move both surfaces. */
  jumpBy(deltaMs: number): void;
  jumpTo(target: number): void;
  /**
   * Rolls the wall clock back without touching continuous time, which is what a
   * real clock rollback does to a broker that measures elapsed time monotonically.
   */
  rollbackWall(deltaMs: number): void;
  /** Holds retryTimestamp at `target` exactly; returns the achieved offset. */
  holdAt(target: number): Promise<number>;
  /** Releases the hold and lets the clock run again. */
  release(): void;
  markerBytes(): number;
  /** Closes the transport and runtime, then reopens on the same state. */
  restart(): Promise<void>;
  close(): Promise<void>;
}

const STEP_MS = 20 * 60 * 1000;
const TICK_MS = 25;
const STARTUP_TIMEOUT_MS = 60_000;

async function connect(runtime: Runtime): Promise<Client> {
  const client = new Client({ name: 'ded-acceptance', version: '1' });
  const [clientSide, serverSide] = InMemoryTransport.createLinkedPair();
  await runtime.server.connect(serverSide);
  await client.connect(clientSide);
  return client;
}

export async function startDedBroker(
  options: DedBrokerOptions = {},
): Promise<DedBroker> {
  installClock();
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'io-ded-'));
  const stateDirectory = path.join(root, 'state');
  const marker = path.join(root, 'launches.log');
  const limits = options.limits ?? createDefaultLimits();

  options.beforeOpen?.(stateDirectory);
  const open = async (): Promise<Runtime> =>
    createExperimentalNodeReplMcpServer(
      {
        cwd: root,
        homeDir: os.homedir(),
        tmpRootDir: path.join(root, 'kernels'),
        readableRoots: [root],
      },
      { stateDirectory, nativeRoot: NATIVE_ROOT, preloadCua: false, limits },
    );

  let runtime = await open();
  let client = await connect(runtime);
  let handle: string | null = null;
  let toolNames: readonly string[] = [];

  const call = async <T>(
    name: string,
    args: Record<string, unknown> = {},
  ): Promise<ToolResult<T>> => {
    const reply = await client.callTool({ name, arguments: args });
    const envelope = reply.structuredContent as ToolResult<T> | undefined;
    if (envelope === undefined || typeof envelope !== 'object')
      throw new Error(`${name} returned no structured envelope`);
    return envelope;
  };

  const ok = async <T>(
    name: string,
    args: Record<string, unknown> = {},
  ): Promise<T> => {
    const envelope = await call<T>(name, args);
    if (!envelope.ok)
      throw new Error(
        `${name} failed: ${envelope.error.code} ${envelope.error.message}`,
      );
    return envelope.result;
  };

  const refused = async (
    name: string,
    args: Record<string, unknown> = {},
  ): Promise<Refusal> => {
    const envelope = await call(name, args);
    if (envelope.ok) throw new Error(`${name} unexpectedly succeeded`);
    return envelope.error as unknown as Refusal;
  };

  const retryTimestamp = async (): Promise<number> =>
    (await ok<CapabilitiesResult>('io_capabilities')).retryTimestamp;

  const broker: DedBroker = {
    root,
    stateDirectory,
    get tools() {
      return toolNames;
    },
    call,
    ok,
    refused,
    capabilities: () => ok<CapabilitiesResult>('io_capabilities'),
    retryTimestamp,
    async diagnostics() {
      const bundle = await ok<DiagnosticBundle>('io_diagnose');
      const pending = bundle.coverage?.admissionPending;
      if (pending === undefined)
        throw new Error('io_diagnose omitted admission pending coverage');
      const reservations: Record<string, number> = {};
      for (const dimension of bundle.capacity.dimensions)
        reservations[dimension.name] = dimension.used;
      return {
        admissions: bundle.records.admissions,
        pinned: bundle.records.pinned,
        pending,
        cap: bundle.records.cap,
        reservations,
      };
    },
    async requestId(stamp?: number) {
      const at = stamp ?? (await retryTimestamp());
      return `r1.${at}.${randomBytes(16).toString('hex')}`;
    },
    async session(): Promise<string> {
      if (handle !== null) return handle;
      const opened = await ok<SessionDescriptor>('session_open', {
        requestId: await broker.requestId(),
        cwd: root,
      });
      handle = opened.handle;
      return handle;
    },
    async run(spec, requestId, runOptions = {}) {
      const session = runOptions.session ?? (await broker.session());
      const result = await ok<{ operation: OperationStatus }>('io_run', {
        session,
        requestId,
        spec,
        waitMs: runOptions.waitMs ?? 3_000,
      });
      return { operation: result.operation, requestId };
    },
    async status(operation, session) {
      const owner = session ?? (await broker.session());
      return ok<OperationStatus>('io_status', { session: owner, operation });
    },
    async waitStatus(operation, predicate, label, session) {
      const deadline = realDateNow() + STARTUP_TIMEOUT_MS;
      let last: OperationStatus | null = null;
      while (realDateNow() < deadline) {
        last = await broker.status(operation, session);
        if (predicate(last)) return last;
        await new Promise((resolve) => setTimeout(resolve, TICK_MS));
      }
      throw new Error(
        `${label} was not reached; last state ${String(last?.state)} cleanup ${String(last?.cleanupComplete)}`,
      );
    },
    async settleAdmission(expectedPinned) {
      const deadline = realDateNow() + STARTUP_TIMEOUT_MS;
      let current = await broker.diagnostics();
      while (current.pending !== 0 || current.pinned !== expectedPinned) {
        if (realDateNow() >= deadline)
          throw new Error(
            `admission records never settled: ${current.pending} pending, ${current.pinned} pinned, expected ${expectedPinned}`,
          );
        await new Promise((resolve) => setTimeout(resolve, TICK_MS));
        current = await broker.diagnostics();
      }
      return current;
    },
    async waitPinned(expected) {
      const deadline = realDateNow() + STARTUP_TIMEOUT_MS;
      let current = (await broker.diagnostics()).pinned;
      while (current !== expected && realDateNow() < deadline) {
        await new Promise((resolve) => setTimeout(resolve, TICK_MS));
        current = (await broker.diagnostics()).pinned;
      }
      return current;
    },
    async lookup(requestId) {
      for (let attempt = 0; attempt < 200; attempt += 1) {
        const envelope = await call<unknown>('io_lookup', { requestId });
        if (envelope.ok) return envelope.result;
        if (envelope.error.retryable !== true || attempt === 199)
          throw new Error(
            `io_lookup failed: ${envelope.error.code} ${envelope.error.message}`,
          );
        await new Promise((resolve) => setTimeout(resolve, TICK_MS));
      }
      throw new Error('io_lookup never settled');
    },
    async list(session, cursor) {
      const owner = session ?? (await broker.session());
      return ok<ListResult>('io_list', {
        session: owner,
        ...(cursor === undefined ? {} : { cursor }),
      });
    },
    async advanceTo(target, session) {
      const owner = session ?? (await broker.session());
      const step = (delta: number): void => {
        wallShift += delta;
        perfShift += delta;
      };
      while (runtime.admission.retryTimestamp() + STEP_MS < target) {
        step(STEP_MS);
        const touched = await call<SessionDescriptor>('session_resume', {
          session: owner,
        });
        if (!touched.ok)
          throw new Error(
            `session touch refused at ${String(target)}: ${touched.error.code}`,
          );
      }
      step(target - runtime.admission.retryTimestamp());
      const final = await call<SessionDescriptor>('session_resume', {
        session: owner,
      });
      if (!final.ok) {
        throw new Error(
          `session touch refused: ${final.error.code} at target ${String(target)} retry ${String(runtime.admission.retryTimestamp())}`,
        );
      }
    },
    jumpBy(deltaMs) {
      wallShift += deltaMs;
      perfShift += deltaMs;
    },
    jumpTo(target) {
      const delta = target - (realPerfNow() + perfShift);
      wallShift += delta;
      perfShift += delta;
    },
    rollbackWall(deltaMs) {
      wallShift -= deltaMs;
    },
    async holdAt(target) {
      for (let attempt = 0; attempt < 8; attempt += 1) {
        const current = runtime.admission.retryTimestamp();
        if (current === target) break;
        perfShift += target - current;
        wallShift += target - current;
      }
      held = { date: Date.now(), perf: performance.now() };
      return runtime.admission.retryTimestamp() - target;
    },
    release() {
      if (held !== null) {
        wallShift += held.date - (realDateNow() + wallShift);
        perfShift += held.perf - (realPerfNow() + perfShift);
        held = null;
      }
    },
    markerBytes: () => (fs.existsSync(marker) ? fs.statSync(marker).size : 0),
    async restart() {
      held = null;
      if (handle !== null) {
        await call('session_close', { session: handle }).catch(() => undefined);
        handle = null;
      }
      await client.close().catch(() => undefined);
      // Pending native cleanup retains the installation journal; retry the
      // disposal rather than reopening a state directory this broker owns.
      for (let attempt = 0; ; attempt += 1) {
        try {
          await runtime.dispose();
          break;
        } catch (error) {
          if (attempt >= 299) throw error;
          await new Promise((resolve) => setTimeout(resolve, 100));
        }
      }
      await runtime.server.close().catch(() => undefined);
      runtime = await open();
      client = await connect(runtime);
    },
    async close() {
      held = null;
      if (handle !== null) {
        await call('session_close', { session: handle }).catch(() => undefined);
        handle = null;
      }
      await client.close().catch(() => undefined);
      await runtime.dispose().catch(() => undefined);
      await runtime.server.close().catch(() => undefined);
      restoreClock();
      fs.rmSync(root, {
        recursive: true,
        force: true,
        maxRetries: 5,
        retryDelay: 100,
      });
    },
  };

  const listed = await client.listTools();
  toolNames = listed.tools.map((tool) => tool.name);
  return broker;
}

/** A spawn that appends one byte per launch: the external side-effect count. */
export function markerSpec(broker: DedBroker): IoSpec {
  const marker = path.join(broker.root, 'launches.log');
  return {
    kind: 'spawn',
    program: process.execPath,
    mode: 'bytes',
    args: [
      '-e',
      `require('node:fs').appendFileSync(${JSON.stringify(marker)}, 'x')`,
    ],
  };
}

/** A spawn that stays alive until its own deadline, for pinned-record cases. */
export function longRunningSpec(ms = 30_000): IoSpec {
  return {
    kind: 'spawn',
    program: process.execPath,
    mode: 'bytes',
    args: ['-e', `setTimeout(()=>{}, ${ms})`],
  };
}

/**
 * A spawn whose output tee targets a named pipe nobody drains. The child exits
 * while the capture's tee write is still pending, so cleanup genuinely cannot
 * complete until the pipe is drained.
 */
export function blockedTeeSpec(pipePath: string): IoSpec {
  return {
    kind: 'spawn',
    program: process.execPath,
    mode: 'bytes',
    args: ['-e', "process.stdout.write('x'.repeat(4*1024*1024))"],
    output: { tee: [{ sink: 'file', path: pipePath, overwrite: true }] },
  };
}

/**
 * A tee sink that blocks until it is released: a Windows named pipe or a real
 * Unix FIFO. A plain temp file would accept everything and prove nothing.
 */
export async function heldTeaSink(): Promise<HeldSink> {
  return heldSink();
}

export function temporaryRoot(prefix: string): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}
