import { randomBytes } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { expect, it, vi } from 'vitest';
import { createExperimentalNodeReplMcpServer } from './experimental-server.js';
import { createDefaultLimits } from './io/limits.js';
import { sessionHandle } from './sessions/registry.js';
import type { SessionDescriptor, ToolResult } from './io/types.js';

it('explains an executable through MCP without reserving process capacity or admitting work', async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), 'operation-endpoint-'));
  const limits = createDefaultLimits();
  limits.operations.activePerSession = 0;
  limits.operations.activeGlobal = 0;
  const runtime = await createExperimentalNodeReplMcpServer(
    {
      cwd: root,
      homeDir: root,
      tmpRootDir: path.join(root, 'kernels'),
      readableRoots: [root],
    },
    { stateDirectory: path.join(root, 'state'), limits, preloadCua: false },
  );
  const client = new Client({
    name: 'operation-development-probe',
    version: '1',
  });
  const [a, b] = InMemoryTransport.createLinkedPair();
  try {
    await runtime.server.connect(b);
    await client.connect(a);
    const names = (await client.listTools()).tools.map((tool) => tool.name);
    expect(names).toEqual(
      expect.arrayContaining([
        'io_run',
        'io_wait',
        'io_read',
        'io_write',
        'io_status',
        'io_list',
        'io_cancel',
        'io_close_stdin',
        'io_deadline_extend',
        'io_explain',
      ]),
    );
    const requestId = () =>
      `r1.${runtime.admission.retryTimestamp()}.${randomBytes(16).toString('hex')}`;
    const opened = await client.callTool({
      name: 'session_open',
      arguments: { requestId: requestId(), cwd: root },
    });
    const envelope =
      opened.structuredContent as unknown as ToolResult<SessionDescriptor>;
    expect(envelope.ok).toBe(true);
    if (!envelope.ok) throw new Error('Session fixture failed.');
    const descriptor = envelope.result;
    const session = sessionHandle(
      descriptor.sessionId,
      descriptor.generation,
      descriptor,
    );
    const admit = vi.spyOn(runtime.admission, 'admitOrResolve');
    const spec = {
      kind: 'spawn',
      mode: 'bytes',
      program: process.execPath,
      args: ['--version'],
    };
    const explained = await client.callTool({
      name: 'io_explain',
      arguments: { session, spec },
    });
    expect(explained.structuredContent).toMatchObject({
      ok: true,
      response: { serverTime: expect.any(String) },
      result: { program: process.execPath },
    });
    expect(admit).not.toHaveBeenCalled();
    expect(runtime.operations.diagnostics().retained).toBe(0);
    const unavailable = await client.callTool({
      name: 'io_run',
      arguments: { session, requestId: requestId(), spec },
    });
    // No provisioned native backend at this root: the structured result names
    // the missing backend rather than the whole capability (D2).
    expect(unavailable.structuredContent).toMatchObject({
      ok: false,
      error: { code: 'BACKEND_UNAVAILABLE' },
      response: { serverTime: expect.any(String) },
    });
  } finally {
    await client.close();
    await runtime.dispose();
    await runtime.server.close();
    await rm(root, { recursive: true, force: true });
  }
});
