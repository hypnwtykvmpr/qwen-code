import { randomBytes } from 'node:crypto';
import { createConnection } from 'node:net';
import { mkdtemp, rm } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { expect, it } from 'vitest';
import { createExperimentalNodeReplMcpServer } from './experimental-server.js';
import { sessionHandle } from './sessions/registry.js';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import type { SessionDescriptor, ToolResult } from './io/types.js';

const nativeRoot = process.env['NATIVE_IO_DEVELOPMENT_ROOT'];
if (nativeRoot === undefined) {
  throw new Error(
    'NATIVE_IO_DEVELOPMENT_ROOT is required; the win32 vitest globalSetup must provision it.',
  );
}

it('refuses a directional close on a one-way endpoint without pretending it closed', async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), 'pipe-oneway-close-'));
  const runtime = await createExperimentalNodeReplMcpServer(
    {
      cwd: root,
      homeDir: root,
      tmpRootDir: path.join(root, 'kernels'),
      readableRoots: [root],
    },
    {
      stateDirectory: path.join(root, 'state'),
      nativeRoot: nativeRoot!,
      bytePath: 'rust',
      preloadCua: false,
    },
  );
  const client = new Client({ name: 'oneway-close-probe', version: '1' });
  const [a, b] = InMemoryTransport.createLinkedPair();
  async function call<T>(
    name: string,
    args: Record<string, unknown>,
  ): Promise<T> {
    const reply = await client.callTool({ name, arguments: args });
    const envelope = reply.structuredContent as unknown as ToolResult<T>;
    if (!envelope.ok) throw new Error(JSON.stringify(envelope));
    return envelope.result;
  }
  const requestId = () =>
    `r1.${runtime.admission.retryTimestamp()}.${randomBytes(16).toString('hex')}`;
  try {
    expect(runtime.native.backend).not.toBeNull();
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
    const pipes = runtime.native.backend!.pipeTransport;
    const nativeNow = () => runtime.native.backend!.clock().nowMs();
    const pipePath = `\\\\.\\pipe\\nr-oneway-${randomBytes(8).toString('hex')}`;
    const owner = {
      hostId: descriptor.hostId,
      brokerInstance: descriptor.brokerInstance,
      sessionId: descriptor.sessionId,
      generation: descriptor.generation,
    };
    const starting = pipes.listen({
      owner,
      requestId: requestId(),
      endpointId: 'ep.oneway-close',
      listenerId: 'ls.oneway-close',
      endpoint: { kind: 'fifo', path: pipePath, direction: 'read' },
      consumerMode: 'live',
      maxConnections: 1,
      deadlineNativeMs: nativeNow() + 20_000,
      signal: new AbortController().signal,
    });
    const peer = await new Promise<import('node:net').Socket>(
      (resolve, reject) => {
        const attempt = (remaining: number) => {
          const socket = createConnection(pipePath);
          socket.once('connect', () => resolve(socket));
          socket.once('error', () => {
            socket.destroy();
            if (remaining <= 0) reject(new Error('peer never connected'));
            else setTimeout(() => attempt(remaining - 1), 25);
          });
        };
        attempt(200);
      },
    );
    const connection = await starting;
    if (!('streamNumber' in connection))
      throw new Error('expected a connection');
    let refusal: unknown = null;
    let observation: unknown = null;
    try {
      observation = await connection.close({
        direction: 'out',
        deadlineNativeMs: nativeNow() + 30_000,
      });
    } catch (error) {
      refusal = error;
    }
    const whole = await connection.close({
      deadlineNativeMs: nativeNow() + 30_000,
    });
    console.log('ONEWAY CLOSE OBSERVATION', JSON.stringify(observation));
    console.log('ONEWAY CLOSE REFUSAL', JSON.stringify(refusal));
    console.log('ONEWAY WHOLE CLOSE', JSON.stringify(whole));
    // The worker refuses a directional close on a one-way endpoint; the
    // transport reports an unproved teardown and never a silent success.
    expect(refusal).toBeNull();
    expect(observation).toMatchObject({
      complete: false,
      pending: ['native:ep.oneway-close'],
    });
    // The listener itself still closes cleanly in either case.
    const listener = await pipes.listen({
      owner,
      requestId: requestId(),
      endpointId: 'ep.oneway-clean',
      listenerId: 'ls.oneway-clean',
      endpoint: {
        kind: 'windows-pipe',
        path: `\\\\.\\pipe\\nr-duplex-${randomBytes(8).toString('hex')}`,
      },
      consumerMode: 'live',
      maxConnections: 1,
      deadlineNativeMs: nativeNow() + 20_000,
      signal: new AbortController().signal,
    });
    if ('streamNumber' in listener) throw new Error('expected a listener');
    await listener.close({ deadlineNativeMs: nativeNow() + 20_000 });
    void session;
    peer.destroy();
  } finally {
    await runtime.server.close();
    await client.close();
    await rm(root, { recursive: true, force: true });
  }
});
