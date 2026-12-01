/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * FG-6 hub fixtures.
 *
 * `startForwardingHub` models the deployment IDN-01 describes: many downstream
 * clients behind ONE hub that holds ONE upstream MCP session to the broker. The
 * hub forwards each `tools/call` upstream and returns the reply only to the
 * originating downstream client, so the broker can never tell the clients apart
 * and isolation can only come from the explicit session handles.
 *
 * `startSplitHub` is a different fixture for restart and recovery evidence: two
 * broker instances over one installation state directory. It is never cited for
 * IDN-01, because it does not collapse identities behind a single upstream
 * session.
 */

import { randomBytes } from 'node:crypto';
import { fileURLToPath } from 'node:url';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { Server } from '@modelcontextprotocol/sdk/server/index.js';
import {
  CallToolRequestSchema,
  ListToolsRequestSchema,
} from '@modelcontextprotocol/sdk/types.js';
import { createExperimentalNodeReplMcpServer } from '../../../../src/experimental-server.js';
import type {
  LimitSet,
  SessionDescriptor,
  ToolResult,
} from '../../../../src/io/types.js';

type Runtime = Awaited<ReturnType<typeof createExperimentalNodeReplMcpServer>>;

/** Per-downstream fault hooks; every hook defaults to off. */
export interface DownstreamFaults {
  /** Consume one call upstream but never answer it. */
  dropNextReply: boolean;
  /** Delay each forwarded reply by this many milliseconds. */
  delayMs: number;
  /** Disconnect this downstream once, as a dropped link would. */
  disconnected: boolean;
}

export interface Downstream {
  readonly label: string;
  readonly client: Client;
  readonly faults: DownstreamFaults;
  call<T>(name: string, args?: Record<string, unknown>): Promise<ToolResult<T>>;
  disconnect(): Promise<void>;
}

export interface ForwardingHub {
  readonly runtime: Runtime;
  readonly upstream: Client;
  readonly root: string;
  readonly stateDirectory: string;
  readonly downstream: readonly Downstream[];
  /** One downstream by label. */
  byLabel(label: string): Downstream;
  /** Session handle opened for one downstream label. */
  session(label: string): Promise<string>;
  requestId(): string;
  dispose(): Promise<void>;
}

const NATIVE_ROOT: string =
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

function fail(message: string): never {
  throw new Error(message);
}

async function startBroker(
  root: string,
  stateDirectory: string,
  limits?: LimitSet,
  controlEnabled = false,
) {
  return createExperimentalNodeReplMcpServer(
    {
      cwd: root,
      homeDir: os.homedir(),
      tmpRootDir: path.join(root, 'kernels'),
      readableRoots: [root],
    },
    {
      stateDirectory,
      nativeRoot: NATIVE_ROOT,
      preloadCua: false,
      controlEnabled,
      ...(limits === undefined ? {} : { limits }),
    },
  );
}

/** Connect one SDK Client to one broker runtime. */
async function connectClient(runtime: Runtime, name: string): Promise<Client> {
  const client = new Client({ name, version: '1' });
  const [clientSide, serverSide] = InMemoryTransport.createLinkedPair();
  await runtime.server.connect(serverSide);
  await client.connect(clientSide);
  return client;
}

/**
 * One hub, one upstream session, N downstream clients.
 *
 * Each downstream is a low-level MCP Server that forwards tool discovery and
 * calls to the single upstream client and answers only its own caller.
 */
export async function startForwardingHub(
  options: {
    labels?: readonly string[];
    limits?: LimitSet;
    /** Host the drain control endpoint so the shared CLI can reach the broker. */
    controlEnabled?: boolean;
  } = {},
): Promise<ForwardingHub> {
  const labels = options.labels ?? ['a', 'b'];
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'io-hub-'));
  const stateDirectory = path.join(root, 'state');
  const runtime = await startBroker(
    root,
    stateDirectory,
    options.limits,
    options.controlEnabled === true,
  );
  const upstream = await connectClient(runtime, 'hub-upstream');
  const disposed: boolean[] = [];

  const downstream: Downstream[] = [];
  const sessions = new Map<string, string>();
  for (const label of labels) {
    const faults: DownstreamFaults = {
      dropNextReply: false,
      delayMs: 0,
      disconnected: false,
    };
    const server = new Server(
      { name: `hub-downstream-${label}`, version: '1' },
      { capabilities: { tools: {} } },
    );
    server.setRequestHandler(ListToolsRequestSchema, async () =>
      upstream.listTools(),
    );
    server.setRequestHandler(CallToolRequestSchema, async (request) => {
      const reply = await upstream.callTool({
        name: request.params.name,
        arguments: request.params.arguments ?? {},
      });
      if (faults.delayMs > 0)
        await new Promise((resolve) => setTimeout(resolve, faults.delayMs));
      if (faults.dropNextReply) {
        // The broker already executed the call; this downstream never sees a
        // reply, which is exactly the lost-reply condition RCV describes.
        faults.dropNextReply = false;
        return new Promise<never>(() => undefined);
      }
      return reply as unknown as Awaited<ReturnType<typeof upstream.callTool>>;
    });
    const client = new Client({ name: `hub-client-${label}`, version: '1' });
    const [clientSide, serverSide] = InMemoryTransport.createLinkedPair();
    await server.connect(serverSide);
    await client.connect(clientSide);
    downstream.push({
      label,
      client,
      faults,
      async call<T>(name: string, args: Record<string, unknown> = {}) {
        const reply = await client.callTool({ name, arguments: args });
        const envelope = reply.structuredContent as ToolResult<T> | undefined;
        if (envelope === undefined || typeof envelope !== 'object')
          fail(`${label}:${name} returned no structured envelope`);
        return envelope;
      },
      async disconnect() {
        faults.disconnected = true;
        await client.close().catch(() => undefined);
      },
    });
  }

  const hub: ForwardingHub = {
    runtime,
    upstream,
    root,
    stateDirectory,
    downstream,
    byLabel(label: string) {
      const found = downstream.find((entry) => entry.label === label);
      if (found === undefined) fail(`no downstream ${label}`);
      return found;
    },
    async session(label: string): Promise<string> {
      const existing = sessions.get(label);
      if (existing !== undefined) return existing;
      const opened = await hub
        .byLabel(label)
        .call<SessionDescriptor>('session_open', {
          requestId: hub.requestId(),
          cwd: root,
        });
      if (!opened.ok)
        fail(`${label} session_open failed: ${opened.error.code}`);
      sessions.set(label, opened.result.handle);
      return opened.result.handle;
    },
    requestId: () =>
      'r1.' +
      runtime.admission.retryTimestamp() +
      '.' +
      randomBytes(16).toString('hex'),
    async dispose() {
      if (disposed[0] === true) return;
      disposed[0] = true;
      for (const entry of downstream)
        await entry.client.close().catch(() => undefined);
      await upstream.close().catch(() => undefined);
      await runtime.dispose().catch(() => undefined);
      await runtime.server.close().catch(() => undefined);
      fs.rmSync(root, { recursive: true, force: true });
    },
  };
  return hub;
}

export interface SplitHub {
  readonly root: string;
  readonly stateDirectory: string;
  /** The currently running broker and its client. */
  current(): { runtime: Runtime; client: Client };
  /** Dispose the running broker and start a fresh one on the same installation. */
  restart(): Promise<{ runtime: Runtime; client: Client }>;
  requestId(): string;
  dispose(): Promise<void>;
}

/**
 * Sequential brokers over ONE installation state directory.
 *
 * Restart and recovery evidence only (RCV, DED restart). Both brokers never run
 * at once: the installation journal is exclusive. Never cited for IDN-01.
 */
export async function startSplitHub(): Promise<SplitHub> {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'io-split-'));
  const stateDirectory = path.join(root, 'state');
  let running: { runtime: Runtime; client: Client } | null = null;
  let generation = 0;
  const start = async () => {
    const runtime = await startBroker(root, stateDirectory);
    generation += 1;
    const client = await connectClient(runtime, `split-${generation}`);
    running = { runtime, client };
    return running;
  };
  await start();
  const split: SplitHub = {
    root,
    stateDirectory,
    current() {
      if (running === null) fail('no running broker');
      return running;
    },
    async restart() {
      if (running !== null) {
        await running.client.close().catch(() => undefined);
        // Pending native cleanup retains the installation journal; retry the
        // disposal rather than reopening a state directory this broker owns.
        for (let attempt = 0; ; attempt += 1) {
          try {
            await running.runtime.dispose();
            break;
          } catch (error) {
            if (attempt >= 299) throw error;
            await new Promise((resolve) => setTimeout(resolve, 100));
          }
        }
        await running.runtime.server.close().catch(() => undefined);
        running = null;
      }
      return start();
    },
    requestId: () =>
      'r1.' +
      split.current().runtime.admission.retryTimestamp() +
      '.' +
      randomBytes(16).toString('hex'),
    async dispose() {
      if (running !== null) {
        await running.client.close().catch(() => undefined);
        await running.runtime.dispose().catch(() => undefined);
        await running.runtime.server.close().catch(() => undefined);
        running = null;
      }
      fs.rmSync(root, { recursive: true, force: true });
    },
  };
  return split;
}
