import { randomBytes } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { CallToolResultSchema } from '@modelcontextprotocol/sdk/types.js';
import { expect, it, vi } from 'vitest';
import { createExperimentalNodeReplMcpServer } from './experimental-server.js';
import type { AdmissionRecord } from './io/admission-types.js';
import type {
  ArtifactReceipt,
  ArtifactOrigin,
  StreamRef,
  ToolResult,
} from './io/types.js';

it('retains installation ownership after incomplete disposal and permits reconciliation', async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), 'artifact-disposal-'));
  const context = {
    cwd: root,
    homeDir: root,
    tmpRootDir: path.join(root, 'kernels'),
    readableRoots: [root],
  };
  const options = {
    stateDirectory: path.join(root, 'state'),
    preloadCua: false,
  };
  const runtime = await createExperimentalNodeReplMcpServer(context, options);
  try {
    vi.spyOn(runtime.output, 'close').mockResolvedValueOnce({
      ok: true,
      value: { complete: false, pending: [] },
    });
    await expect(runtime.dispose()).rejects.toThrow(
      'Experimental server cleanup failed',
    );
    // A competing broker cannot recover files while the first still owns I/O.
    await expect(
      createExperimentalNodeReplMcpServer(context, options),
    ).rejects.toBeDefined();
    await runtime.dispose();
    const recovered = await createExperimentalNodeReplMcpServer(
      context,
      options,
    );
    await recovered.dispose();
    await recovered.server.close();
  } finally {
    await runtime.dispose();
    await runtime.server.close();
    await rm(root, { recursive: true, force: true });
  }
});

it('recovers endpoint artifact tools without a live producing session', async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), 'artifact-endpoint-'));
  const context = {
    cwd: root,
    homeDir: root,
    tmpRootDir: path.join(root, 'kernels'),
    readableRoots: [root],
  };
  const options = {
    stateDirectory: path.join(root, 'state'),
    preloadCua: false,
  };
  let runtime = await createExperimentalNodeReplMcpServer(context, options);
  let client: Client | undefined;
  try {
    const owner = {
      hostId: runtime.admission.installationId,
      brokerInstance: 'fixture-producer',
      sessionId: 'fixture-session',
      generation: 1,
    };
    const requestId = `r1.${runtime.admission.retryTimestamp()}.${randomBytes(16).toString('hex')}`;
    const origin: ArtifactOrigin = {
      kind: 'operation',
      owner,
      workerIncarnation: null,
      requestId,
      operationId: 'fixture-operation',
      streamNumber: 1,
      direction: 'out',
      name: 'stdout',
    };
    const stream: StreamRef = {
      owner,
      workerIncarnation: null,
      operationId: origin.operationId,
      endpointId: null,
      streamNumber: 1,
      kind: 'process-stdout',
      direction: 'out',
      media: 'bytes',
      halfClose: 'unsupported',
      finalOffset: null,
    };
    const prepared = runtime.output.prepare([
      {
        origin,
        stream,
        output: { capture: 'artifact', lineTimestamps: 'observed' },
        producerBufferedBytes: 64,
        maxBatchBytes: 64,
      },
    ]);
    if (!prepared.ok) throw prepared.error;
    // A fixture supplies the broker's committed authority; this check exercises
    // capture/recovery/MCP assembly, not process launch or journal qualification.
    const record = {
      requestId,
      owner,
      workerIncarnation: null,
      kind: 'operation',
      canonicalHash: 'fixture',
      configVersion: 1,
      phase: 'admitted',
      version: 1,
    } as AdmissionRecord;
    expect(
      prepared.value.settleAdmission({
        kind: 'committed',
        record,
        startToken: 'fixture',
      }).ok,
    ).toBe(true);
    expect(
      (
        await prepared.value.openSinks(
          {
            kind: 'committed',
            record: { ...record, phase: 'started', version: 2 },
          },
          new AbortController().signal,
        )
      ).ok,
    ).toBe(true);
    const capture = prepared.value.captures[0]!;
    const bytes = Buffer.from('retained\n');
    const append = capture.tryAppend({
      offset: 0,
      bytes,
      observation: capture.observeBatch(),
    });
    if (append.kind !== 'accepted')
      throw new Error('Fixture append was not accepted.');
    expect((await append.completion).error).toBeNull();
    expect(
      capture.endProducer({ kind: 'eof', finalOffset: bytes.length }).ok,
    ).toBe(true);
    expect((await capture.finalizeSinks()).ok).toBe(true);
    expect(
      (await capture.owningTerminal(runtime.admission.retryTimestamp())).ok,
    ).toBe(true);
    const receipt = capture.snapshot().status.artifact!;
    expect(receipt).not.toBeNull();
    await runtime.dispose();
    await runtime.server.close();
    runtime = await createExperimentalNodeReplMcpServer(context, options);
    client = new Client({ name: 'artifact-development-probe', version: '1' });
    const [a, b] = InMemoryTransport.createLinkedPair();
    await runtime.server.connect(b);
    await client.connect(a);
    const names = (await client.listTools()).tools.map((tool) => tool.name);
    expect(names).toEqual(
      expect.arrayContaining([
        'io_artifact',
        'io_artifact_read',
        'io_artifact_export',
        'io_artifact_list',
        'io_artifact_release',
      ]),
    );
    const call = async (name: string, args: Record<string, unknown> = {}) => {
      const reply = CallToolResultSchema.parse(
        await client!.callTool({ name, arguments: args }),
      );
      const envelope = reply.structuredContent as ToolResult<unknown>;
      expect(envelope.response.serverTime).toMatch(/Z$/);
      expect(envelope).toMatchObject({ ok: true });
      if (!envelope.ok) throw new Error('Expected successful artifact reply.');
      return envelope.result as Record<string, unknown>;
    };
    const list = await call('io_artifact_list');
    expect(
      (list['artifacts'] as ArtifactReceipt[]).map((item) => item.receiptId),
    ).toContain(receipt.receiptId);
    const read = await call('io_artifact_read', {
      receipt: receipt.receiptId,
      cursor: 0,
      maxBytes: 64,
      decoder: 'utf-8',
    });
    expect(JSON.stringify(read)).toContain('retained');
    const exported = await call('io_artifact_export', {
      receipt: receipt.receiptId,
      destination: path.join(root, 'exported.txt'),
    });
    expect(exported['bytes']).toBe(bytes.length);
    await call('io_artifact_release', { receipt: receipt.receiptId });
    const capability = await call('io_capabilities');
    expect(capability['capabilities']).toMatchObject({
      features: {
        'io.artifact.export': { supported: true },
        'io.process.spawn': { supported: false },
      },
    });
  } finally {
    await client?.close();
    await runtime.dispose();
    await runtime.server.close();
    await rm(root, { recursive: true, force: true });
  }
});
