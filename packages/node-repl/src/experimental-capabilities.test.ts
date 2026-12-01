import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { CallToolResultSchema } from '@modelcontextprotocol/sdk/types.js';
import { afterEach, expect, it } from 'vitest';
import { createExperimentalNodeReplMcpServer } from './experimental-server.js';
import type { CapabilitiesResult, ToolResult } from './io/types.js';

const roots: string[] = [];

function fixture(): string {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'experimental-caps-'));
  roots.push(root);
  return root;
}

afterEach(() => {
  for (const root of roots.splice(0)) {
    fs.rmSync(root, { recursive: true, force: true });
  }
});

it('reports the cancel, retained-timestamp and pipe capability leaves', async () => {
  const root = fixture();
  const runtime = await createExperimentalNodeReplMcpServer(
    {
      cwd: root,
      homeDir: os.homedir(),
      tmpRootDir: path.join(root, 'kernels'),
      readableRoots: [root],
    },
    { stateDirectory: path.join(root, 'state'), preloadCua: false },
  );
  const client = new Client({ name: 'capability-leaves', version: '1' });
  const [a, b] = InMemoryTransport.createLinkedPair();
  try {
    await runtime.server.connect(b);
    await client.connect(a);
    const reply = CallToolResultSchema.parse(
      await client.callTool(
        { name: 'io_capabilities', arguments: {} },
        CallToolResultSchema,
      ),
    );
    const envelope = reply.structuredContent as
      | ToolResult<CapabilitiesResult>
      | undefined;
    expect(envelope?.ok).toBe(true);
    if (envelope === undefined || !envelope.ok) {
      throw new Error('expected a capabilities result');
    }
    const features = envelope.result.capabilities.features;
    const cancel = features['js.evaluation.cancel'];
    expect(cancel.supported).toBe(true);
    if (cancel.supported) expect(cancel.detail).toBe('Node reference backend');
    const timestamps = features['io.read.line-timestamps'];
    expect(timestamps.supported).toBe(true);
    if (timestamps.supported)
      expect(timestamps.detail).toContain('Retained artifact rendering');
    const duplex = features['io.pipe.local-duplex'];
    expect(duplex.supported).toBe(false);
    if (!duplex.supported) expect(duplex.reason).toBe('not-implemented');
  } finally {
    await client.close();
    await runtime.dispose();
    await runtime.server.close();
  }
}, 30_000);
