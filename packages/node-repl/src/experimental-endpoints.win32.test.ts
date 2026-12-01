import { randomBytes } from 'node:crypto';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { expect, it } from 'vitest';
import { createExperimentalNodeReplMcpServer } from './experimental-server.js';
import { sessionHandle } from './sessions/registry.js';
import type {
  EndpointDescriptor,
  JsResult,
  LookupResult,
  SessionDescriptor,
  ToolResult,
} from './io/types.js';
import type { ReadToolResult, WriteToolResult } from './io/operations.js';

const nativeRoot = process.env['NATIVE_IO_DEVELOPMENT_ROOT'];
if (nativeRoot === undefined) {
  throw new Error(
    'NATIVE_IO_DEVELOPMENT_ROOT is required; the win32 vitest globalSetup must provision it.',
  );
}
it('uses persistent file handles through the real MCP and kernel bridge', async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), 'file-endpoint-'));
  const payload = Buffer.alloc(1_048_576);
  for (let index = 0; index < payload.length; index++)
    payload[index] = index % 251;
  await writeFile(path.join(root, 'input.bin'), payload);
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
      preloadCua: false,
    },
  );
  const client = new Client({ name: 'file-development-probe', version: '1' });
  const [a, b] = InMemoryTransport.createLinkedPair();
  const id = () =>
    `r1.${runtime.admission.retryTimestamp()}.${randomBytes(16).toString('hex')}`;
  async function call<T>(
    name: string,
    args: Record<string, unknown>,
  ): Promise<T> {
    const reply = await client.callTool({ name, arguments: args });
    const envelope = reply.structuredContent as unknown as ToolResult<T>;
    if (!envelope.ok) throw new Error(JSON.stringify(envelope));
    expect(envelope).toMatchObject({
      ok: true,
      response: { serverTime: expect.any(String) },
    });
    return envelope.result;
  }
  try {
    await runtime.server.connect(b);
    await client.connect(a);
    const descriptor = await call<SessionDescriptor>('session_open', {
      requestId: id(),
      cwd: root,
    });
    const session = sessionHandle(
      descriptor.sessionId,
      descriptor.generation,
      descriptor,
    );
    const sourceId = id();
    async function cell(code: string) {
      const result = await call<JsResult>('js', {
        session,
        requestId: id(),
        code,
      });
      if (result.terminal !== 'succeeded') throw new Error(result.text);
      expect(result.terminal).toBe('succeeded');
      return result;
    }
    await cell(
      `let source = await nodeRepl.io.file.source({requestId:${JSON.stringify(sourceId)},path:'input.bin',consumerMode:'retained'}); nodeRepl.write(source.endpoint.endpointId);`,
    );
    // A name that cannot be encoded back to the same bytes has no lossless
    // native path token, so the endpoint is refused before any open.
    const malformedPath = JSON.stringify(
      `bad${String.fromCharCode(0xd800)}name.bin`,
    );
    const denial = await cell(
      `let code = 'ran'; try { await nodeRepl.io.file.source({requestId:nodeRepl.io.newRequestId(),path:${malformedPath},consumerMode:'retained'}); } catch (error) { code = error.code; } nodeRepl.write('RESULT ' + code);`,
    );
    expect(/RESULT ([A-Z_]+)/.exec(denial.text)?.[1]).toBe(
      'PATH_UNSUPPORTED_NAME',
    );
    const lookup = await call<LookupResult>('io_lookup', {
      requestId: sourceId,
    });
    expect(lookup.lookupKind).toBe('endpoint');
    const endpoint = (lookup as { endpoint: EndpointDescriptor }).endpoint;
    const stream = endpoint.streams[0]!;
    const chunks: Buffer[] = [];
    let cursor = 0;
    const until = performance.now() + 10_000;
    while (cursor < payload.length && performance.now() < until) {
      const read = await call<ReadToolResult>('io_read', {
        session,
        selector: {
          endpointId: endpoint.endpointId,
          streamNumber: stream.streamNumber,
          direction: 'out',
        },
        cursor,
        maxBytes: 262_144,
        decoder: 'bytes',
      });
      chunks.push(Buffer.from(read.data, 'base64'));
      if (read.cursor === cursor)
        await new Promise((resolve) => setTimeout(resolve, 10));
      cursor = read.cursor;
    }
    expect(Buffer.concat(chunks)).toEqual(payload);
    await cell(
      'await source.close(); nodeRepl.write((await source.readRetained({cursor:0,maxBytes:16,decoder:"bytes"})).data);',
    );
    const closed = await call<LookupResult>('io_lookup', {
      requestId: sourceId,
    });
    expect(closed).toMatchObject({
      lookupKind: 'endpoint',
      endpoint: {
        state: 'closed',
        capture: {
          origin: { kind: 'endpoint', endpointId: endpoint.endpointId },
        },
      },
    });

    const sinkId = id();
    await cell(
      `let sink = await nodeRepl.io.file.sink({requestId:${JSON.stringify(sinkId)},path:'output.bin'}); nodeRepl.write(sink.endpoint.endpointId);`,
    );
    const sinkView = (
      (await call<LookupResult>('io_lookup', { requestId: sinkId })) as {
        endpoint: EndpointDescriptor;
      }
    ).endpoint;
    const input = sinkView.streams[0]!;
    const selector = {
      endpointId: sinkView.endpointId,
      streamNumber: input.streamNumber,
      direction: 'in',
    };
    const bytes = payload.subarray(0, 65_536);
    const write = {
      session,
      selector,
      writeId: 'first',
      offset: 0,
      data: bytes.toString('base64'),
      encoding: 'base64',
    };
    expect(await call<WriteToolResult>('io_write', write)).toMatchObject({
      nextOffset: bytes.length,
    });
    expect(await call<WriteToolResult>('io_write', write)).toMatchObject({
      replayed: true,
    });
    await cell(
      `const committed = await sink.close(); if (!committed.committed || committed.bytes !== ${bytes.length}) throw new Error(JSON.stringify(committed));`,
    );
    expect(await readFile(path.join(root, 'output.bin'))).toEqual(bytes);
    expect(
      (
        (await call<LookupResult>('io_lookup', { requestId: sinkId })) as {
          endpoint: EndpointDescriptor;
        }
      ).endpoint.committed,
    ).toBe(true);
    await cell(
      `try { await nodeRepl.io.file.sink({requestId:nodeRepl.io.newRequestId(),path:'output.bin'}); throw new Error('unexpected replacement'); } catch (error) { if (error.code !== 'FILE_EXISTS') throw error; }`,
    );
    expect(await readFile(path.join(root, 'output.bin'))).toEqual(bytes);

    const cancelledId = id();
    await cell(
      `let cancelledSink = await nodeRepl.io.file.sink({requestId:${JSON.stringify(cancelledId)},path:'cancelled.bin'});`,
    );
    const cancelledView = (
      (await call<LookupResult>('io_lookup', { requestId: cancelledId })) as {
        endpoint: EndpointDescriptor;
      }
    ).endpoint;
    await call<WriteToolResult>('io_write', {
      ...write,
      selector: {
        endpointId: cancelledView.endpointId,
        streamNumber: cancelledView.streams[0]!.streamNumber,
        direction: 'in',
      },
    });
    await cell('await cancelledSink.cancel();');
    const cancelled = (
      (await call<LookupResult>('io_lookup', { requestId: cancelledId })) as {
        endpoint: EndpointDescriptor;
      }
    ).endpoint;
    expect(cancelled.state).toBe('closed');
    expect(cancelled.committed).toBe(false);
    expect(cancelled.partialPath).toEqual(expect.any(String));
    expect(await readFile(cancelled.partialPath!)).toEqual(bytes);
    await expect(
      readFile(path.join(root, 'cancelled.bin')),
    ).rejects.toMatchObject({ code: 'ENOENT' });

    const independentId = id();
    await cell(
      `let independentSink = await nodeRepl.io.file.sink({requestId:${JSON.stringify(independentId)},path:'independent.bin'});`,
    );
    const independent = (
      (await call<LookupResult>('io_lookup', { requestId: independentId })) as {
        endpoint: EndpointDescriptor;
      }
    ).endpoint;
    const independentSelector = {
      endpointId: independent.endpointId,
      streamNumber: independent.streams[0]!.streamNumber,
      direction: 'in',
    };
    await call<WriteToolResult>('io_write', {
      ...write,
      selector: independentSelector,
    });
    expect(
      await call('io_stream_close', {
        session,
        target: { kind: 'stream', selector: independentSelector },
      }),
    ).toMatchObject({
      closed: true,
      closedDirections: ['in'],
      disposition: 'drained',
    });
    expect(await readFile(path.join(root, 'independent.bin'))).toEqual(bytes);
  } finally {
    await client.close();
    await runtime.dispose();
    await runtime.server.close();
    await rm(root, { recursive: true, force: true });
  }
}, 35_000);
