/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Shared broker harness for the CAP acceptance clauses.
 *
 * Every case drives the real MCP tool surface of the experimental broker: the
 * same server object, tool handlers, admission service, endpoint registries and
 * native execution the CLI starts. Nothing here substitutes a product fact.
 */

import { randomBytes } from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { createExperimentalNodeReplMcpServer } from '../../../../src/experimental-server.js';
import { createDefaultLimits } from '../../../../src/io/limits.js';
import type { ListResult } from '../../../../src/io/operations.js';
import type { OutputStoreProbes } from '../../../../src/io/output/store.js';
import type {
  CapabilitiesResult,
  DiagnosticBundle,
  IoSpec,
  JsResult,
  LimitSet,
  SessionDescriptor,
  ToolResult,
} from '../../../../src/io/types.js';

/**
 * Provisioned native artifacts, resolved once. Running from source leaves the
 * default loader root inside `src`, where no build publishes artifacts, so the
 * server is told where the build put its addon and worker. A development root
 * provisioned by the test runner wins over the package build.
 */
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

export interface CapBroker {
  readonly runtime: Runtime;
  readonly client: Client;
  /** Tool names the server actually advertises. */
  readonly tools: readonly string[];
  readonly root: string;
  readonly stateDirectory: string;
  call<T>(name: string, args?: Record<string, unknown>): Promise<ToolResult<T>>;
  /** The successful result; fails the case when the call is refused. */
  ok<T>(name: string, args?: Record<string, unknown>): Promise<T>;
  /**
   * The successful result, retried while the product answers a retryable
   * envelope (an accept whose connection has not arrived, an admission commit
   * still in flight). A real client retries the same request identity; the
   * bound is wall clock, not one attempt.
   */
  okRetrying<T>(
    name: string,
    args?: Record<string, unknown>,
    options?: { readonly deadlineMs?: number },
  ): Promise<T>;
  /** The failed envelope; fails the case when the call succeeds. */
  refused(
    name: string,
    args?: Record<string, unknown>,
  ): Promise<Record<string, unknown> & { code: string; message: string }>;
  requestId(): string;
  session(): Promise<string>;
  cell(code: string): Promise<JsResult>;
  close(): Promise<void>;
}

export interface CapBrokerOptions {
  /** Reuse a directory from a previous broker (same-installation restart). */
  readonly root?: string;
  /** Reuse an installation state directory (same-installation restart). */
  readonly stateDirectory?: string;
  /** Defaults to the provisioned artifacts; `false` starts without native I/O. */
  readonly native?: boolean;
  /** Replaces the observed environment baseline; used for inventory fixtures. */
  readonly envBaseline?: NodeJS.ProcessEnv;
  readonly limits?: LimitSet;
  /** Development output-store probes; never reachable from the MCP surface. */
  readonly probes?: OutputStoreProbes;
  /** Development native frame trace; never reachable from the MCP surface. */
  readonly nativeTrace?: (event: Record<string, unknown>) => void;
}

function reject(message: string): never {
  throw new Error(message);
}

/**
 * The product clamps every explicit wait to `operations.runWaitMaxMs` (one
 * second by default), so a load-starved operation cannot be observed inside a
 * case's own window. Acceptance cases are not about that clamp: give the whole
 * suite the load-robust bound they already ask for in `maxWaitMs`.
 */
const loadRobustLimits: LimitSet = (() => {
  const base = createDefaultLimits();
  return {
    ...base,
    operations: { ...base.operations, runWaitMaxMs: 30_000 },
  };
})();

export async function startCapBroker(
  options: CapBrokerOptions = {},
): Promise<CapBroker> {
  const nativeRoot = NATIVE_ROOT;
  const root =
    options.root ?? fs.mkdtempSync(path.join(os.tmpdir(), 'io-cap-'));
  const stateDirectory = options.stateDirectory ?? path.join(root, 'state');
  const runtime = await createExperimentalNodeReplMcpServer(
    {
      cwd: root,
      homeDir: os.homedir(),
      tmpRootDir: path.join(root, 'kernels'),
      readableRoots: [root],
    },
    {
      stateDirectory,
      ...(options.native === false ? {} : { nativeRoot }),
      preloadCua: false,
      ...(options.envBaseline === undefined
        ? {}
        : { envBaseline: options.envBaseline }),
      limits: options.limits ?? loadRobustLimits,
      ...(options.probes === undefined ? {} : { storeProbes: options.probes }),
      ...(options.nativeTrace === undefined
        ? {}
        : { nativeTrace: options.nativeTrace }),
    },
  );
  const client = new Client({ name: 'cap-acceptance', version: '1' });
  const [clientSide, serverSide] = InMemoryTransport.createLinkedPair();
  await runtime.server.connect(serverSide);
  await client.connect(clientSide);
  const listed = await client.listTools();
  const tools = listed.tools.map((tool) => tool.name);

  const call = async <T>(
    name: string,
    args: Record<string, unknown> = {},
  ): Promise<ToolResult<T>> => {
    const reply = await client.callTool({ name, arguments: args });
    const envelope = reply.structuredContent as ToolResult<T> | undefined;
    if (envelope === undefined || typeof envelope !== 'object')
      reject(`${name} returned no structured envelope`);
    return envelope;
  };

  let handle: string | null = null;
  const broker: CapBroker = {
    runtime,
    client,
    tools,
    root,
    stateDirectory,
    call,
    async ok<T>(name: string, args?: Record<string, unknown>): Promise<T> {
      const envelope = await call<T>(name, args);
      if (!envelope.ok)
        reject(
          `${name} failed: ${envelope.error.code} ${envelope.error.message}`,
        );
      return envelope.result;
    },
    async okRetrying<T>(
      name: string,
      args: Record<string, unknown> = {},
      options: { readonly deadlineMs?: number } = {},
    ): Promise<T> {
      const deadline = Date.now() + (options.deadlineMs ?? 30_000);
      for (;;) {
        const envelope = await call<T>(name, args);
        if (envelope.ok) return envelope.result;
        if (envelope.error.retryable !== true || Date.now() >= deadline) {
          reject(
            `${name} failed: ${envelope.error.code} ${envelope.error.message}`,
          );
        }
        await new Promise((resolve) => setTimeout(resolve, 25));
      }
    },
    async refused(name, args) {
      const envelope = await call(name, args);
      if (envelope.ok) reject(`${name} unexpectedly succeeded`);
      return envelope.error as unknown as Record<string, unknown> & {
        code: string;
        message: string;
      };
    },
    requestId: () =>
      'r1.' +
      runtime.admission.retryTimestamp() +
      '.' +
      randomBytes(16).toString('hex'),
    async session(): Promise<string> {
      if (handle !== null) return handle;
      const opened = await broker.ok<SessionDescriptor>('session_open', {
        requestId: broker.requestId(),
        cwd: root,
      });
      const openedHandle = opened.handle;
      handle = openedHandle;
      return openedHandle;
    },
    async cell(code: string): Promise<JsResult> {
      const session = await broker.session();
      return broker.ok<JsResult>('js', {
        session,
        requestId: broker.requestId(),
        code,
      });
    },
    async close(): Promise<void> {
      await client.close().catch(() => undefined);
      // Disposal is retryable: it refuses to close the drain store while a
      // resource owner is still pending, and skipping the retry leaves that
      // store's FileHandles to the garbage-collection finaliser, which is an
      // error on current Node. Bound the retry and keep going either way.
      for (let attempt = 0; attempt < 40; attempt += 1) {
        try {
          await runtime.dispose();
          break;
        } catch {
          await new Promise((resolve) => setTimeout(resolve, 25));
        }
      }
      await runtime.server.close().catch(() => undefined);
      try {
        fs.rmSync(root, { recursive: true, force: true });
      } catch {
        // A native owner can still hold a path on Windows; the temp root can
        // wait for the operating system's own cleanup rather than leak others.
      }
    },
  };
  return broker;
}

/** Run a cell and read the single `RESULT <json>` marker it printed. */
export async function cellJson<T>(broker: CapBroker, code: string): Promise<T> {
  const result = await broker.cell(code);
  const marker = /RESULT (\{[^\n]*\})/.exec(result.text)?.[1];
  if (marker === undefined) {
    const text = result.text ?? '';
    const head = text.slice(0, 1_500);
    const tail = text.length > 2_500 ? text.slice(-2_500) : text;
    reject(
      [
        'the cell printed no RESULT marker',
        `terminal=${result.terminal}`,
        `stderrBytes=${result.stderrBytes}`,
        `stdoutBytes=${result.stdoutBytes}`,
        `truncated=${String(result.truncated)}`,
        `textHead=\n${head}`,
        `textTail=\n${tail}`,
      ].join('; '),
    );
  }
  return JSON.parse(marker) as T;
}

export function capabilities(broker: CapBroker): Promise<CapabilitiesResult> {
  return broker.ok<CapabilitiesResult>('io_capabilities');
}

export function diagnose(
  broker: CapBroker,
  session?: string,
): Promise<DiagnosticBundle> {
  return broker.ok<DiagnosticBundle>(
    'io_diagnose',
    session === undefined ? {} : { session },
  );
}

export async function explain(
  broker: CapBroker,
  spec: IoSpec,
): Promise<Record<string, unknown>> {
  const session = await broker.session();
  return broker.ok<Record<string, unknown>>('io_explain', { session, spec });
}

export async function inventory(broker: CapBroker): Promise<ListResult> {
  const session = await broker.session();
  return broker.ok<ListResult>('io_list', { session });
}
