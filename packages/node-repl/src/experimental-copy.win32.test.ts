import { createHash, randomBytes } from 'node:crypto';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { expect, it, vi } from 'vitest';
import { createExperimentalNodeReplMcpServer } from './experimental-server.js';
import { sessionHandle } from './sessions/registry.js';
import type {
  EndpointDescriptor,
  JsResult,
  LookupResult,
  OperationStatus,
  SessionDescriptor,
  ToolResult,
} from './io/types.js';

const nativeRoot = process.env['NATIVE_IO_DEVELOPMENT_ROOT'];
if (nativeRoot === undefined) {
  throw new Error(
    'NATIVE_IO_DEVELOPMENT_ROOT is required; the win32 vitest globalSetup must provision it.',
  );
}
it('copies owned and borrowed files through the real MCP and persistent kernel', async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), 'copy-development-'));
  const payload = Buffer.alloc(1_048_579);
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
  const client = new Client({ name: 'copy-development-probe', version: '1' });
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
      `async function waitCopy(handle) { const deadline = Date.now() + 20000; let state = null; while (Date.now() < deadline) { state = await handle.status(); if (state.terminal !== null && state.cleanupComplete) return state; await handle.wait({timeoutMs:200,afterVersion:state.version}); await new Promise((resolve) => setTimeout(resolve, 100)); } throw new Error('copy did not settle: ' + JSON.stringify({ terminal: state?.terminal ?? null, cleanupComplete: state?.cleanupComplete ?? null })); }`,
    );
    const copyId = id();
    const spec = {
      requestId: copyId,
      source: { path: 'input.bin' },
      sink: { path: 'copied.bin' },
      hash: 'sha-256',
    };
    await cell(
      `let ownedCopy = await nodeRepl.io.copy(${JSON.stringify(spec)}); for (let index = 0; ownedCopy.streams.kind === 'none' && index < 100; index++) await ownedCopy.wait({ timeoutMs: 200 }); if (ownedCopy.streams.kind !== 'copy') throw new Error('copy streams view: ' + ownedCopy.streams.kind); await waitCopy(ownedCopy);`,
    );
    const copied = await call<LookupResult>('io_lookup', { requestId: copyId });
    expect(copied.lookupKind).toBe('operation');
    const operationId = (copied as { operation: { operationId: string } })
      .operation.operationId;
    const status = await call<OperationStatus>('io_status', {
      session,
      operation: operationId,
    });
    expect(status).toMatchObject({
      terminal: 'succeeded',
      terminalCause: { kind: 'completed' },
      copyResult: {
        bytes: payload.length,
        digest: {
          algorithm: 'sha-256',
          hex: createHash('sha256').update(payload).digest('hex'),
        },
        partialPath: null,
        committed: true,
      },
    });
    const copyRecord = await runtime.admission.lookup(copyId);
    if (copyRecord?.lookup.lookupKind !== 'operation')
      throw new Error('Expected the copy admission record.');
    const stale = { ...copyRecord.lookup.operation };
    delete stale.copyResult;
    const admissionLookup = vi.spyOn(runtime.admission, 'lookup');
    try {
      admissionLookup.mockResolvedValueOnce({
        ...copyRecord,
        lookup: { lookupKind: 'operation', operation: stale },
      });
      const refreshed = await call<LookupResult>('io_lookup', {
        requestId: copyId,
      });
      expect(refreshed).toMatchObject({
        lookupKind: 'operation',
        operation: { operationId, copyResult: status.copyResult },
      });
    } finally {
      admissionLookup.mockRestore();
    }
    expect(status.streams).toHaveLength(2);
    for (const item of status.streams) {
      expect(item.counterScope).toBe('operation');
      expect(item.counters).toMatchObject({
        accepted: payload.length,
        written: payload.length,
        retained: 0,
        discarded: 0,
      });
    }
    expect(await readFile(path.join(root, 'copied.bin'))).toEqual(payload);
    // A copy that settles before any stream is allocated reports the none view
    // instead of inventing a stream pair.
    await cell(
      `let missingCopy = await nodeRepl.io.copy({requestId:nodeRepl.io.newRequestId(),source:{path:'missing.bin'},sink:{path:'never.bin'}}); await missingCopy.status(); if (missingCopy.streams.kind !== 'none') throw new Error('missing-copy streams view: ' + missingCopy.streams.kind);`,
    );
    await cell(
      `const sameCopy = await nodeRepl.io.copy(${JSON.stringify(spec)}); if (sameCopy.operationId !== ownedCopy.operationId) throw new Error('copy replay changed identity');`,
    );
    const changedReply = await client.callTool({
      name: 'io_run',
      arguments: {
        session,
        requestId: copyId,
        spec: {
          kind: 'copy',
          source: { path: 'input.bin' },
          sink: { path: 'changed.bin' },
          hash: 'sha-256',
        },
      },
    });
    expect(changedReply.structuredContent).toMatchObject({
      ok: false,
      error: { code: 'REQUEST_CONFLICT' },
    });
    await expect(
      readFile(path.join(root, 'changed.bin')),
    ).rejects.toMatchObject({ code: 'ENOENT' });

    const sourceId = id();
    const sinkId = id();
    await cell(
      `let liveSource = await nodeRepl.io.file.source({requestId:${JSON.stringify(sourceId)},path:'input.bin'}); let liveSink = await nodeRepl.io.file.sink({requestId:${JSON.stringify(sinkId)},path:'borrowed.bin'});`,
    );
    const sink = (
      (await call<LookupResult>('io_lookup', { requestId: sinkId })) as {
        endpoint: EndpointDescriptor;
      }
    ).endpoint;
    const prefix = Buffer.from('prefix:');
    await call('io_write', {
      session,
      selector: {
        endpointId: sink.endpointId,
        streamNumber: sink.streams[0]!.streamNumber,
        direction: 'in',
      },
      writeId: 'prefix',
      offset: 0,
      data: prefix.toString('base64'),
      encoding: 'base64',
    });
    await cell(
      `let borrowedCopy = await nodeRepl.io.copy({requestId:nodeRepl.io.newRequestId(),source:{stream:liveSource.stream},sink:{stream:liveSink.stream},hash:'sha-256'}); let borrowedStatus = await waitCopy(borrowedCopy); if (borrowedStatus.terminal !== 'succeeded' || borrowedStatus.copyResult.bytes !== ${payload.length}) throw new Error(JSON.stringify(borrowedStatus));`,
    );
    await expect(
      readFile(path.join(root, 'borrowed.bin')),
    ).rejects.toMatchObject({ code: 'ENOENT' });
    expect(
      (
        (await call<LookupResult>('io_lookup', { requestId: sourceId })) as {
          endpoint: EndpointDescriptor;
        }
      ).endpoint.state,
    ).toBe('ready');
    expect(
      (
        (await call<LookupResult>('io_lookup', { requestId: sinkId })) as {
          endpoint: EndpointDescriptor;
        }
      ).endpoint.state,
    ).toBe('ready');
    await cell(
      `let resumedCopy = await nodeRepl.io.copy({requestId:nodeRepl.io.newRequestId(),source:{stream:liveSource.stream},sink:{stream:liveSink.stream}}); let resumed = await waitCopy(resumedCopy); if (resumed.terminal !== 'succeeded' || resumed.copyResult.bytes !== 0) throw new Error(JSON.stringify(resumed)); await liveSink.close(); await liveSource.close();`,
    );
    expect(await readFile(path.join(root, 'borrowed.bin'))).toEqual(
      Buffer.concat([prefix, payload]),
    );
  } finally {
    await client.close();
    await runtime.dispose();
    await runtime.server.close();
    await rm(root, { recursive: true, force: true });
  }
}, 40_000);
