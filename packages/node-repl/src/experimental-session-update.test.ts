import { randomBytes } from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { CallToolResultSchema } from '@modelcontextprotocol/sdk/types.js';
import { afterEach, expect, it } from 'vitest';
import { createExperimentalNodeReplMcpServer } from './experimental-server.js';
import type { SessionDescriptor, ToolResult } from './io/types.js';

const roots: string[] = [];

function fixture(): string {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'experimental-update-'));
  roots.push(root);
  return root;
}

function clock(): string {
  return `r1.${Date.now()}.${randomBytes(16).toString('hex')}`;
}

afterEach(() => {
  for (const root of roots.splice(0)) {
    fs.rmSync(root, { recursive: true, force: true });
  }
});

it('updates a live session through session_update and reports it in session_list', async () => {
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
  const client = new Client({ name: 'session-update', version: '1' });
  const [a, b] = InMemoryTransport.createLinkedPair();
  const call = async (name: string, args: Record<string, unknown> = {}) =>
    CallToolResultSchema.parse(
      await client.callTool({ name, arguments: args }, CallToolResultSchema),
    );
  const payload = <T>(value: unknown): T => {
    const result = CallToolResultSchema.parse(value);
    const envelope = result.structuredContent as ToolResult<T> | undefined;
    expect(envelope?.ok).toBe(true);
    if (envelope === undefined || !envelope.ok) {
      throw new Error('expected an ok envelope');
    }
    return envelope.result;
  };
  try {
    await runtime.server.connect(b);
    await client.connect(a);
    const opened = payload<SessionDescriptor>(
      await call('session_open', { requestId: clock(), cwd: root }),
    );
    const updated = payload<SessionDescriptor>(
      await call('session_update', {
        session: opened.handle,
        envPatch: { NODE_REPL_UPDATE_FIXTURE: 'after' },
      }),
    );
    expect(updated.sessionId).toBe(opened.sessionId);
    expect(updated.configVersion).toBe(opened.configVersion + 1);
    expect(updated.envBaselineId).not.toBe(opened.envBaselineId);
    expect(updated.cwd).toBe(opened.cwd);

    const page = payload<{ sessions: SessionDescriptor[] }>(
      await call('session_list'),
    );
    const listed = page.sessions.find(
      (entry) => entry.sessionId === opened.sessionId,
    );
    expect(listed).toBeDefined();
    expect(listed?.configVersion).toBe(updated.configVersion);
    expect(listed?.envBaselineId).toBe(updated.envBaselineId);
  } finally {
    await client.close();
    await runtime.dispose();
    await runtime.server.close();
  }
}, 30_000);
