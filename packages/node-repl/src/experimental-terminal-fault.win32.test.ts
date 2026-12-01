import { execFileSync } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { afterAll, beforeAll, expect, it } from 'vitest';
import { createExperimentalNodeReplMcpServer } from './experimental-server.js';
import { sessionHandle } from './sessions/registry.js';
import type {
  DiagnosticBundle,
  OperationStatus,
  SessionDescriptor,
} from './io/types.js';
import type { RunResult } from './io/operations.js';

const FAULT_MARKER = 'node-repl-terminal-fault-injection';
const FAULT_SWITCH = 'NODE_REPL_TERMINAL_FAULT';

const packageRoot = path.resolve(
  path.dirname(fileURLToPath(import.meta.url)),
  '..',
);
const productRoot = process.env['NATIVE_IO_DEVELOPMENT_ROOT'];
if (productRoot === undefined) {
  throw new Error(
    'NATIVE_IO_DEVELOPMENT_ROOT is required; the win32 vitest globalSetup must provision it.',
  );
}
const targetDirectory = `win32-${process.arch}`;

let faultParent: string;
let faultNative: string;

beforeAll(async () => {
  faultParent = await mkdtemp(path.join(os.tmpdir(), 'terminal-fault-'));
  faultNative = path.join(faultParent, 'native');
  execFileSync(
    process.execPath,
    [
      path.join(packageRoot, 'scripts', 'provision-terminal-fault-worker.mjs'),
      '--parent',
      faultNative,
    ],
    { cwd: packageRoot, stdio: 'inherit' },
  );
}, 600_000);

afterAll(async () => {
  await rm(faultParent, { recursive: true, force: true }).catch(
    () => undefined,
  );
});

interface Envelope<T> {
  readonly ok: boolean;
  readonly result?: T;
  readonly error?: { code?: string; message?: string };
}

interface Refusal {
  readonly status: OperationStatus;
  /** Null when the native partition is still undecided: never a fabricated zero. */
  readonly cleanupPending: number | null;
}

async function workerBytes(root: string): Promise<Buffer> {
  const manifest = JSON.parse(
    await readFile(path.join(root, 'native-io.manifest.json'), 'utf8'),
  ) as { worker?: { file?: string } };
  const name = manifest.worker?.file;
  if (typeof name !== 'string') throw new Error('manifest has no worker file');
  return readFile(path.join(root, name));
}

async function runRefusedTerminal(
  environment: Record<string, string>,
  waitForProvedCleanup: boolean,
): Promise<Refusal> {
  const root = await mkdtemp(path.join(os.tmpdir(), 'terminal-refusal-'));
  for (const [key, value] of Object.entries(environment))
    process.env[key] = value;
  const runtime = await createExperimentalNodeReplMcpServer(
    {
      cwd: root,
      homeDir: root,
      tmpRootDir: path.join(root, 'kernels'),
      readableRoots: [root],
    },
    {
      stateDirectory: path.join(root, 'state'),
      nativeRoot: faultNative,
      preloadCua: false,
    },
  );
  const client = new Client({ name: 'terminal-refusal-probe', version: '1' });
  const [a, b] = InMemoryTransport.createLinkedPair();
  async function raw<T>(
    name: string,
    args: Record<string, unknown>,
  ): Promise<Envelope<T>> {
    const reply = await client.callTool({ name, arguments: args });
    return reply.structuredContent as unknown as Envelope<T>;
  }
  async function call<T>(
    name: string,
    args: Record<string, unknown>,
  ): Promise<T> {
    const envelope = await raw<T>(name, args);
    if (!envelope.ok) throw new Error(`${name}: ${JSON.stringify(envelope)}`);
    return envelope.result as T;
  }
  const requestId = () =>
    `r1.${runtime.admission.retryTimestamp()}.${randomBytes(16).toString('hex')}`;
  const sleep = (ms: number) =>
    new Promise((resolve) => setTimeout(resolve, ms));
  try {
    await runtime.server.connect(b);
    await client.connect(a);
    const descriptor = await call<SessionDescriptor>('session_open', {
      requestId: requestId(),
      cwd: root,
    });
    const session = sessionHandle(
      descriptor.sessionId,
      descriptor.generation,
      descriptor,
    );
    const envelope = await raw<RunResult>('io_run', {
      session,
      requestId: requestId(),
      waitMs: 1,
      spec: {
        kind: 'spawn',
        program: process.execPath,
        args: ['-e', 'setInterval(() => {}, 1000)'],
        cwd: root,
        env: {},
        stdin: 'pipe',
        mode: 'terminal',
        terminal: { cols: 80, rows: 24 },
        output: { capture: 'artifact' },
        lifetime: 'session',
      },
    });
    let operationId = envelope.result?.operation.operationId;
    if (operationId === undefined) {
      const listed = await call<{ operations: OperationStatus[] }>('io_list', {
        session,
      });
      operationId = listed.operations[0]?.operationId;
    }
    if (operationId === undefined) throw new Error('no operation was retained');
    const deadline = performance.now() + 40_000;
    let status = await call<OperationStatus>('io_status', {
      session,
      operation: operationId,
    });
    while (status.terminal === null) {
      if (performance.now() > deadline)
        throw new Error(
          `operation never terminated: ${JSON.stringify(status)}`,
        );
      await sleep(50);
      status = await call<OperationStatus>('io_status', {
        session,
        operation: operationId,
      });
    }
    if (waitForProvedCleanup) {
      const settleDeadline = performance.now() + 20_000;
      while (
        !(
          status.cleanupComplete === true &&
          status.cleanupCertainty === 'proved'
        )
      ) {
        if (performance.now() > settleDeadline)
          throw new Error(`cleanup never settled: ${JSON.stringify(status)}`);
        await sleep(50);
        status = await call<OperationStatus>('io_status', {
          session,
          operation: operationId,
        });
      }
    }
    await call('session_close', { session });
    let cleanupPending: number | null = null;
    const cleanupDeadline = performance.now() + 30_000;
    for (;;) {
      const envelope = await raw<DiagnosticBundle>('io_diagnose', {});
      if (!envelope.ok)
        throw new Error(`io_diagnose: ${JSON.stringify(envelope)}`);
      cleanupPending = (envelope.result as DiagnosticBundle).native
        .cleanupPending;
      if (cleanupPending === 0) break;
      // A native partition that is not yet decided reports null, not zero: it
      // is the condition this loop waits for, never a reason to abandon the
      // wait.
      if (performance.now() > cleanupDeadline) break;
      await sleep(100);
    }
    return { status, cleanupPending };
  } finally {
    await client.close();
    await runtime.dispose().catch(() => undefined);
    await runtime.server.close().catch(() => undefined);
    for (const key of Object.keys(environment)) delete process.env[key];
    await rm(root, { recursive: true, force: true }).catch(() => undefined);
  }
}

it('fails console creation and reports NATIVE_CONSOLE_FAILED with proved cleanup', async () => {
  const refusal = await runRefusedTerminal(
    { [FAULT_SWITCH]: 'create-failure' },
    true,
  );
  expect(refusal.status.terminal).toBe('failed');
  expect(refusal.status.terminalCause).toMatchObject({
    kind: 'launch-failure',
    error: {
      code: 'NATIVE_CONSOLE_FAILED',
      phase: 'launch',
      retryable: false,
      certainty: 'proved',
      message: FAULT_MARKER,
    },
  });
  expect(refusal.status.cleanupCertainty).toBe('proved');
  expect(refusal.status.cleanupScope).toBe('job');
  expect(refusal.cleanupPending).toBe(0);
}, 120_000);

it('expires a held console creation and reports an uncertain launch failure', async () => {
  const refusal = await runRefusedTerminal(
    { [FAULT_SWITCH]: 'hold', NODE_REPL_TERMINAL_FAULT_HOLD_MS: '12000' },
    false,
  );
  expect(refusal.status.terminal).toBe('failed');
  expect(refusal.status.terminalCause).toMatchObject({
    kind: 'launch-failure',
    error: {
      code: 'NATIVE_ERROR',
      phase: 'launch',
      retryable: true,
      certainty: 'uncertain',
    },
  });
  expect(refusal.cleanupPending).toBe(0);
}, 180_000);

it('keeps the fault seam out of the product worker', async () => {
  const product = await workerBytes(path.join(productRoot, targetDirectory));
  const staged = await workerBytes(path.join(faultNative, targetDirectory));
  expect(product.includes(FAULT_MARKER)).toBe(false);
  expect(product.includes(FAULT_SWITCH)).toBe(false);
  expect(staged.includes(FAULT_MARKER)).toBe(true);
  expect(staged.includes(FAULT_SWITCH)).toBe(true);
  expect(staged.equals(product)).toBe(false);
}, 60_000);
