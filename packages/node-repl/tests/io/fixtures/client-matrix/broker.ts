/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Client-matrix broker fixture.
 *
 * Starts the real experimental broker (the same server object, tool handlers,
 * response-clock transport and native execution the CLI starts) and records
 * every message the broker puts on the wire, exactly as encoded after the
 * response clock stamped it. Two client shapes are offered:
 *
 * - `client`: the MCP SDK client, for ordinary tool calls;
 * - `raw`: a bare JSON-RPC peer for pre-dispatch errors, notifications and
 *   lost requests, which the SDK client never lets a caller produce.
 *
 * Nothing here substitutes a product fact; it only observes the wire.
 */

import { randomBytes } from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import {
  LATEST_PROTOCOL_VERSION,
  type CallToolResult,
  type JSONRPCMessage,
} from '@modelcontextprotocol/sdk/types.js';
import { createExperimentalNodeReplMcpServer } from '../../../../src/experimental-server.js';
import type {
  LimitSet,
  SessionDescriptor,
  ToolResult,
} from '../../../../src/io/types.js';
import { NATIVE_ROOT } from '../cap/harness.js';

type Runtime = Awaited<ReturnType<typeof createExperimentalNodeReplMcpServer>>;

/** Request `_meta` key that lets the fixture find the id of its own call. */
const CALL_MARK = 'client-matrix/call';

/**
 * A Unix bundle is reachable only from the root explicitly declared by
 * `NATIVE_IO_DEVELOPMENT_ROOT`; a packaged target is qualified on its own. A
 * case that presents a rewritten copy of the provisioned bundle is presenting a
 * development bundle, so the fixture declares that copy for as long as the
 * broker is open and restores the previous declaration on close.
 */
const inheritedDevelopmentRoot = process.env['NATIVE_IO_DEVELOPMENT_ROOT'];
const declaredDevelopmentRoots: string[] = [];

function declareDevelopmentRoot(root: string): void {
  declaredDevelopmentRoots.push(root);
  process.env['NATIVE_IO_DEVELOPMENT_ROOT'] = root;
}

function releaseDevelopmentRoot(root: string): void {
  const index = declaredDevelopmentRoots.lastIndexOf(root);
  if (index >= 0) declaredDevelopmentRoots.splice(index, 1);
  const current = declaredDevelopmentRoots.at(-1);
  if (current === undefined) {
    if (inheritedDevelopmentRoot === undefined)
      delete process.env['NATIVE_IO_DEVELOPMENT_ROOT'];
    else process.env['NATIVE_IO_DEVELOPMENT_ROOT'] = inheritedDevelopmentRoot;
  } else {
    process.env['NATIVE_IO_DEVELOPMENT_ROOT'] = current;
  }
}

/** One message the broker sent, with its exact UTF-8 encoded size. */
export interface WireMessage {
  readonly message: JSONRPCMessage;
  readonly encoded: string;
  readonly bytes: number;
}

export interface ToolCall<T> {
  readonly envelope: ToolResult<T>;
  readonly reply: CallToolResult;
  /** The encoded JSON-RPC reply exactly as the broker sent it. */
  readonly wire: WireMessage;
}

export interface MatrixBrokerOptions {
  /** `null` points the broker at an absent native root. */
  readonly nativeRoot?: string | null;
  readonly limits?: LimitSet;
  readonly envBaseline?: NodeJS.ProcessEnv;
  /** `raw` skips the SDK client; drive the wire with `rpc`/`notify`. */
  readonly mode?: 'client' | 'raw';
}

export interface MatrixBroker {
  readonly runtime: Runtime;
  /** The SDK client in `client` mode; null in `raw` mode. */
  readonly client: Client | null;
  readonly root: string;
  /** Every message the broker sent, in order. */
  readonly wire: WireMessage[];
  call<T>(name: string, args?: Record<string, unknown>): Promise<ToolCall<T>>;
  ok<T>(name: string, args?: Record<string, unknown>): Promise<T>;
  requestId(stamp?: number): string;
  session(): Promise<string>;
  /** Raw mode: send one request and wait for the reply with its id. */
  rpc(message: Record<string, unknown>): Promise<WireMessage>;
  /** Raw mode: send a message that expects no reply. */
  notify(message: Record<string, unknown>): Promise<void>;
  close(): Promise<void>;
}

function fail(message: string): never {
  throw new Error(message);
}

export async function startMatrixBroker(
  options: MatrixBrokerOptions = {},
): Promise<MatrixBroker> {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'io-matrix-'));
  const nativeRoot =
    options.nativeRoot === null
      ? path.join(root, 'absent-native')
      : (options.nativeRoot ?? NATIVE_ROOT);
  const declaresDevelopmentRoot =
    process.platform !== 'win32' &&
    options.nativeRoot !== undefined &&
    options.nativeRoot !== null;
  if (declaresDevelopmentRoot) declareDevelopmentRoot(nativeRoot);
  const runtime = await createExperimentalNodeReplMcpServer(
    {
      cwd: root,
      homeDir: os.homedir(),
      tmpRootDir: path.join(root, 'kernels'),
      readableRoots: [root],
    },
    {
      stateDirectory: path.join(root, 'state'),
      nativeRoot,
      preloadCua: false,
      ...(options.limits === undefined ? {} : { limits: options.limits }),
      ...(options.envBaseline === undefined
        ? {}
        : { envBaseline: options.envBaseline }),
    },
  );

  const wire: WireMessage[] = [];
  const waiters = new Map<string | number, (message: WireMessage) => void>();
  const [clientSide, serverSide] = InMemoryTransport.createLinkedPair();
  // The broker wraps this transport in its response clock, so the inner send
  // receives each reply after stamping: exactly what a peer reads.
  const send = serverSide.send.bind(serverSide);
  serverSide.send = async (message, sendOptions) => {
    const encoded = JSON.stringify(message);
    const record: WireMessage = {
      message: JSON.parse(encoded) as JSONRPCMessage,
      encoded,
      bytes: Buffer.byteLength(encoded, 'utf8'),
    };
    wire.push(record);
    if ('id' in message && message.id !== undefined && !('method' in message)) {
      const waiter = waiters.get(message.id);
      waiters.delete(message.id);
      waiter?.(record);
    }
    return send(message, sendOptions);
  };
  await runtime.server.connect(serverSide);

  let client: Client | null = null;
  let nextId = 1;
  let nextMark = 1;
  const callIds = new Map<number, string | number>();
  if (options.mode === 'raw') {
    clientSide.onmessage = () => undefined;
    await clientSide.start();
  } else {
    // Learn the JSON-RPC id the SDK assigns to each marked call, so a reply
    // is attributed by id even when calls run concurrently.
    const clientSend = clientSide.send.bind(clientSide);
    clientSide.send = async (message, sendOptions) => {
      if ('method' in message && message.method === 'tools/call') {
        const mark = (
          message.params as { _meta?: Record<string, unknown> } | undefined
        )?._meta?.[CALL_MARK];
        if (typeof mark === 'number' && 'id' in message)
          callIds.set(mark, message.id);
      }
      return clientSend(message, sendOptions);
    };
    client = new Client({ name: 'client-matrix', version: '1' });
    await client.connect(clientSide);
  }

  const rpc = async (message: Record<string, unknown>) => {
    const id = message['id'];
    if (typeof id !== 'string' && typeof id !== 'number')
      fail('rpc needs a request id');
    const reply = new Promise<WireMessage>((resolve) =>
      waiters.set(id, resolve),
    );
    await clientSide.send(message as JSONRPCMessage);
    return reply;
  };

  if (options.mode === 'raw') {
    const initialized = await rpc({
      jsonrpc: '2.0',
      id: nextId++,
      method: 'initialize',
      params: {
        protocolVersion: LATEST_PROTOCOL_VERSION,
        capabilities: {},
        clientInfo: { name: 'client-matrix-raw', version: '1' },
      },
    });
    if (!('result' in initialized.message)) fail('raw initialize failed');
    await clientSide.send({
      jsonrpc: '2.0',
      method: 'notifications/initialized',
    });
  }

  const call = async <T>(
    name: string,
    args: Record<string, unknown> = {},
  ): Promise<ToolCall<T>> => {
    let reply: CallToolResult;
    let record: WireMessage;
    if (client === null) {
      record = await rpc({
        jsonrpc: '2.0',
        id: nextId++,
        method: 'tools/call',
        params: { name, arguments: args },
      });
      if (!('result' in record.message)) fail(`${name}: no result`);
      reply = record.message.result as CallToolResult;
    } else {
      const mark = nextMark++;
      reply = (await client.callTool({
        name,
        arguments: args,
        _meta: { [CALL_MARK]: mark },
      })) as CallToolResult;
      const id = callIds.get(mark);
      callIds.delete(mark);
      const replies = wire.filter(
        (entry) =>
          'id' in entry.message &&
          entry.message.id === id &&
          !('method' in entry.message),
      );
      if (id === undefined || replies.length !== 1)
        fail(`${name}: expected one wire reply`);
      record = replies[0]!;
    }
    const envelope = reply.structuredContent as ToolResult<T> | undefined;
    if (envelope === undefined || typeof envelope !== 'object')
      fail(`${name} returned no structured envelope`);
    return { envelope, reply, wire: record };
  };

  let handle: string | null = null;
  const broker: MatrixBroker = {
    runtime,
    client,
    root,
    wire,
    call,
    async ok<T>(name: string, args?: Record<string, unknown>): Promise<T> {
      const { envelope } = await call<T>(name, args);
      if (!envelope.ok)
        fail(
          `${name} failed: ${envelope.error.code} ${envelope.error.message}`,
        );
      return envelope.result;
    },
    requestId: (stamp?: number) =>
      `r1.${stamp ?? runtime.admission.retryTimestamp()}.${randomBytes(16).toString('hex')}`,
    async session(): Promise<string> {
      if (handle !== null) return handle;
      const opened = await broker.ok<SessionDescriptor>('session_open', {
        requestId: broker.requestId(),
        cwd: root,
      });
      handle = opened.handle;
      return opened.handle;
    },
    rpc,
    async notify(message) {
      await clientSide.send(message as JSONRPCMessage);
    },
    async close(): Promise<void> {
      await client?.close().catch(() => undefined);
      await clientSide.close().catch(() => undefined);
      await runtime.dispose().catch(() => undefined);
      await runtime.server.close().catch(() => undefined);
      if (declaresDevelopmentRoot) releaseDevelopmentRoot(nativeRoot);
      fs.rmSync(root, { recursive: true, force: true });
    },
  };
  return broker;
}

/**
 * A private copy of the provisioned native bundle and its runtime assets with
 * one artifact removed or rewritten, so a case can present a broken bundle
 * without touching the product build.
 *
 * The copy is cached per variant and per provisioned worker digest under the
 * system temp directory and reused by later runs. It is never deleted by the
 * test: a bundle whose addon the broker loaded stays mapped into this process
 * until it exits, so Windows refuses to remove it. Reuse keeps that to one
 * bounded directory per variant instead of one per run.
 */
export function brokenNativeRoot(
  variant: string,
  mutate: (targetDirectory: string) => void,
): string {
  const target = `${process.platform}-${process.arch}`;
  const manifest = JSON.parse(
    fs.readFileSync(
      path.join(NATIVE_ROOT, target, 'native-io.manifest.json'),
      'utf8',
    ),
  ) as { worker: { sha256: string } };
  const parent = path.join(
    os.tmpdir(),
    `io-matrix-native-${variant}-${manifest.worker.sha256.slice(0, 12)}`,
  );
  const nativeRoot = path.join(parent, 'native');
  if (fs.existsSync(path.join(parent, 'ready'))) return nativeRoot;
  const staging = fs.mkdtempSync(path.join(os.tmpdir(), 'io-matrix-staging-'));
  const targetDirectory = path.join(staging, 'native', target);
  fs.cpSync(path.join(NATIVE_ROOT, target), targetDirectory, {
    recursive: true,
  });
  fs.cpSync(
    path.join(NATIVE_ROOT, '..', 'runtime'),
    path.join(staging, 'runtime'),
    { recursive: true },
  );
  mutate(targetDirectory);
  fs.writeFileSync(path.join(staging, 'ready'), '');
  try {
    fs.renameSync(staging, parent);
  } catch (error) {
    // Another run published the same variant first; use that one.
    fs.rmSync(staging, { recursive: true, force: true });
    if (!fs.existsSync(path.join(parent, 'ready'))) throw error;
  }
  return nativeRoot;
}
