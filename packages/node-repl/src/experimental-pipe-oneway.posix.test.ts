/**
 * Unix one-way FIFO suite. It mirrors the Windows one-way endpoint test with a
 * real filesystem FIFO: a read-direction listener, a real writer peer, retained
 * bytes, and whole-close proof.
 *
 * This suite never skips. Without a provisioned bundle it throws; with one it
 * still fails until the loader's qualified-target gate is opened, because the
 * loader refuses Unix artifacts by design until real host evidence exists.
 * See docs/host-qualification.md.
 */
import { randomBytes } from 'node:crypto';
import { constants } from 'node:fs';
import { open, mkdtemp, rm } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { expect, it } from 'vitest';

import { createExperimentalNodeReplMcpServer } from './experimental-server.js';
import type { SessionDescriptor, ToolResult } from './io/types.js';
import type { PipeConnectionHandle } from './io/pipe-contract.js';
import { sessionHandle } from './sessions/registry.js';

const nativeRoot = process.env['NATIVE_IO_DEVELOPMENT_ROOT'];
if (nativeRoot === undefined) {
  throw new Error(
    'NATIVE_IO_DEVELOPMENT_ROOT is required; provision the Unix bundle and export it. This suite never skips.',
  );
}

it('reads one real FIFO one-way endpoint and proves the whole close', async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), 'native-oneway-posix-'));
  const fifoPath = path.join(root, 'oneway.fifo');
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
  const client = new Client({ name: 'native-oneway-posix', version: '1' });
  const [a, b] = InMemoryTransport.createLinkedPair();
  const call = async <T>(name: string, args: Record<string, unknown>) => {
    const reply = await client.callTool({ name, arguments: args });
    const envelope = reply.structuredContent as unknown as ToolResult<T>;
    if (!envelope.ok) throw new Error(JSON.stringify(envelope));
    return envelope.result;
  };
  const requestId = () =>
    `r1.${runtime.admission.retryTimestamp()}.${randomBytes(16).toString('hex')}`;
  await runtime.server.connect(b);
  await client.connect(a);
  try {
    expect(runtime.native.backend).not.toBeNull();
    const descriptor = await call<SessionDescriptor>('session_open', {
      requestId: requestId(),
      cwd: root,
    });
    const session = sessionHandle(
      descriptor.sessionId,
      descriptor.generation,
      descriptor,
    );
    void session;
    const pipes = runtime.native.backend!.pipeTransport;
    const nativeNow = () => runtime.native.backend!.clock().nowMs();
    const owner = {
      hostId: descriptor.hostId,
      brokerInstance: descriptor.brokerInstance,
      sessionId: descriptor.sessionId,
      generation: descriptor.generation,
    };

    // The listener creates and opens the FIFO for reading; opening the writer
    // afterwards pairs with it. The writer opens without O_CREAT and retries
    // until the FIFO exists, as the Windows suite retries its peer: an early
    // `'w'` open would leave a regular file where the FIFO belongs. Async open
    // keeps the event loop free for the native open.
    const pending = pipes.listen({
      owner,
      requestId: requestId(),
      endpointId: 'ep.oneway-read',
      listenerId: 'ls.oneway-read',
      endpoint: { kind: 'fifo', path: fifoPath, direction: 'read' },
      consumerMode: 'live',
      maxConnections: 1,
      deadlineNativeMs: nativeNow() + 20_000,
      signal: new AbortController().signal,
    });
    const writer = await (async () => {
      for (let attempt = 0; ; attempt += 1) {
        try {
          return await open(fifoPath, constants.O_WRONLY);
        } catch (cause) {
          const code = (cause as NodeJS.ErrnoException).code;
          if (code !== 'ENOENT' || attempt >= 200) throw cause;
          await new Promise((resolve) => setTimeout(resolve, 25));
        }
      }
    })();
    await writer.write(Buffer.from('unix-fifo\n'));
    await writer.close();

    const opened = await pending;
    if (!('streamNumber' in opened)) throw new Error('expected a connection');
    const connection: PipeConnectionHandle = opened;
    expect(connection.endpointId).toBe('ep.oneway-read');
    expect(connection.listenerId).toBe('ls.oneway-read');

    let bytes = Buffer.alloc(0);
    let cursor = 0;
    const deadline = performance.now() + 20_000;
    while (performance.now() < deadline) {
      const part = await connection.read({
        cursor,
        maxBytes: 65_536,
        deadlineNativeMs: nativeNow() + 30_000,
        signal: new AbortController().signal,
      });
      if (part.bytes.length > 0) {
        cursor += part.bytes.length;
        bytes = Buffer.concat([bytes, Buffer.from(part.bytes)]);
      }
      if (part.eof || bytes.toString('utf8').includes('unix-fifo')) break;
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
    expect(bytes.toString('utf8')).toContain('unix-fifo');

    // H4's corrected one-way contract: a whole close is the only close, and it
    // proves the served direction.
    const closed = await connection.close({
      deadlineNativeMs: nativeNow() + 30_000,
    });
    expect(closed).toMatchObject({
      complete: true,
      certainty: 'proved',
      closedDirections: ['out'],
      disposition: 'drained',
    });
  } finally {
    await client.close();
    await runtime.dispose().catch(() => undefined);
    await runtime.server.close();
    await rm(root, { recursive: true, force: true });
  }
}, 90_000);
