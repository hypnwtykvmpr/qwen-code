/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

import { spawn, type ChildProcess } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { randomBytes } from 'node:crypto';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { CallToolResultSchema } from '@modelcontextprotocol/sdk/types.js';
import { expect, it } from 'vitest';

import { createExperimentalNodeReplMcpServer } from './experimental-server.js';
import type {
  CapabilitiesResult,
  ProcessTreeResult,
  ToolResult,
} from './io/types.js';

const nativeRoot = process.env['NATIVE_IO_DEVELOPMENT_ROOT'];
if (nativeRoot === undefined) {
  throw new Error(
    'NATIVE_IO_DEVELOPMENT_ROOT is required; the win32 vitest globalSetup must provision it.',
  );
}

const id = () => `r1.${Date.now()}.${randomBytes(16).toString('hex')}`;

/** A node child that starts one grandchild and prints its pid. */
function spawnTree(): { child: ChildProcess; grandchild: Promise<number> } {
  const child = spawn(
    process.execPath,
    [
      '-e',
      "const { spawn } = require('node:child_process'); const g = spawn(process.execPath, ['-e', 'setTimeout(() => {}, 15000)'], { stdio: 'ignore' }); process.stdout.write(String(g.pid)); setTimeout(() => {}, 15000);",
    ],
    { stdio: ['ignore', 'pipe', 'ignore'] },
  );
  const grandchild = new Promise<number>((resolve, reject) => {
    let text = '';
    child.stdout?.on('data', (chunk: Buffer) => {
      text += chunk.toString('utf8');
      const parsed = Number(text.trim());
      if (Number.isSafeInteger(parsed) && parsed > 0) resolve(parsed);
    });
    child.on('error', reject);
    child.on('exit', () => reject(new Error(`child exited: ${text}`)));
  });
  return { child, grandchild };
}

it('reports the process capability and a verified tree for real descendants', async () => {
  const root = path.join(os.tmpdir(), `process-tree-${Date.now()}`);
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
  const client = new Client({ name: 'process-tree-probe', version: '1' });
  const [a, b] = InMemoryTransport.createLinkedPair();
  const trees: ChildProcess[] = [];
  try {
    await runtime.server.connect(b);
    await client.connect(a);
    const call = async <T>(
      name: string,
      args: Record<string, unknown> = {},
    ): Promise<ToolResult<T>> => {
      const reply = CallToolResultSchema.parse(
        await client.callTool({ name, arguments: args }, CallToolResultSchema),
      );
      return reply.structuredContent as unknown as ToolResult<T>;
    };

    const capabilities = await call<CapabilitiesResult>('io_capabilities');
    expect(capabilities.ok).toBe(true);
    if (!capabilities.ok) throw capabilities.error;
    expect(
      capabilities.result.capabilities.features['io.process.tree'],
    ).toMatchObject({ supported: true });

    const { child, grandchild } = spawnTree();
    trees.push(child);
    const grandchildPid = await grandchild;
    const reported = await call<ProcessTreeResult>('process_tree', {
      rootPid: child.pid,
      include: { imagePath: true, commandLine: true },
      maxNodes: 64,
    });
    expect(reported.ok).toBe(true);
    if (!reported.ok) throw reported.error;
    const tree = reported.result;
    expect(tree.truncated).toBe(false);
    expect(tree.snapshotAt).toBeGreaterThan(0);
    const rootNode = tree.nodes.find((node) => node.pid === child.pid);
    expect(rootNode).toMatchObject({
      parentLink: 'root',
      depth: 0,
      pid: child.pid,
    });
    expect(rootNode?.parentPid).toBe(process.pid);
    expect(rootNode?.createdAt).toBeGreaterThan(0);
    expect(rootNode?.imageName.toLowerCase()).toContain('node');
    expect(typeof rootNode?.imagePath).toBe('string');
    expect(String(rootNode?.imagePath).toLowerCase()).toContain('.exe');
    expect(typeof rootNode?.commandLine).toBe('string');
    expect(String(rootNode?.commandLine)).toContain('spawn');

    const leaf = tree.nodes.find((node) => node.pid === grandchildPid);
    expect(leaf).toMatchObject({
      parentPid: child.pid,
      parentLink: 'verified',
      depth: 1,
    });
    expect(leaf!.createdAt).toBeGreaterThanOrEqual(rootNode!.createdAt);

    // An image-name filter keeps the matching node and still finds it below the
    // selected root instead of dropping the branch.
    const filtered = await call<ProcessTreeResult>('process_tree', {
      rootPid: child.pid,
      imageName: rootNode!.imageName,
      maxNodes: 64,
    });
    expect(
      filtered.ok && filtered.result.nodes.map((node) => node.pid),
    ).toContain(child.pid);

    // A shell pid to its descendants is the multiplexer-style mapping.
    // A real shell process with a child, launched from a script file so no
    // shell quoting is involved: cmd.exe -> node.exe -> node.exe.
    const script = path.join(root, 'shell-tree.cjs');
    fs.writeFileSync(
      script,
      "require('node:child_process').spawn(process.execPath, ['-e', 'setTimeout(() => {}, 15000)'], { stdio: 'ignore' }); setTimeout(() => {}, 15000);\n",
    );
    const shell = spawn('cmd.exe', ['/d', '/c', process.execPath, script], {
      stdio: 'ignore',
      windowsHide: true,
    });
    trees.push(shell);
    await new Promise((resolve) => setTimeout(resolve, 600));
    const mapped = await call<ProcessTreeResult>('process_tree', {
      rootPid: shell.pid,
      maxNodes: 32,
    });
    expect(mapped.ok).toBe(true);
    if (!mapped.ok) throw mapped.error;
    expect(mapped.result.nodes[0]).toMatchObject({
      pid: shell.pid,
      parentLink: 'root',
    });
    expect(
      mapped.result.nodes.some(
        (node) => node.depth >= 1 && node.parentLink === 'verified',
      ),
    ).toBe(true);

    // A reused-pid identity is refused, and an absent pid is a distinct refusal.
    const stale = await call('process_tree', {
      rootPid: child.pid,
      rootCreatedAt: rootNode!.createdAt + 1,
    });
    expect(stale).toMatchObject({
      ok: false,
      error: { code: 'PROCESS_IDENTITY_STALE', phase: 'lookup' },
    });
    const absent = await call('process_tree', { rootPid: 0xffff_fff0 });
    expect(absent).toMatchObject({
      ok: false,
      error: { code: 'PROCESS_NOT_FOUND', phase: 'lookup' },
    });

    // A refusing process yields a per-field marker, never a failed call. On
    // this host most system processes answer under query-limited rights, so
    // the marker is asserted for the kernel pseudo-process and across the page
    // rather than for one named service.
    const full = await call<ProcessTreeResult>('process_tree', {
      include: { imagePath: true, commandLine: true },
      maxNodes: 8192,
    });
    expect(full.ok).toBe(true);
    if (!full.ok) throw full.error;
    expect(full.result.nodes.length).toBeGreaterThan(20);
    const system = full.result.nodes.find((node) => node.pid === 4);
    expect(system?.imageName.toLowerCase()).toBe('system');
    expect(system?.imagePath).toEqual({ unavailable: 'unavailable' });
    expect(
      full.result.nodes.some(
        (node) =>
          (node.imagePath !== undefined &&
            typeof node.imagePath === 'object') ||
          (node.commandLine !== undefined &&
            typeof node.commandLine === 'object'),
      ),
    ).toBe(true);
  } finally {
    for (const process of trees) process.kill();
    await client.close();
    try {
      await runtime.dispose();
    } catch {
      // Cleanup is bounded by the test timeout.
    }
    await runtime.server.close();
  }
}, 60_000);

it('serves the same observation through nodeRepl.process.tree', async () => {
  const root = path.join(os.tmpdir(), `process-tree-bridge-${Date.now()}`);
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
  const client = new Client({ name: 'process-tree-bridge', version: '1' });
  const [a, b] = InMemoryTransport.createLinkedPair();
  try {
    await runtime.server.connect(b);
    await client.connect(a);
    const call = async (name: string, args: Record<string, unknown> = {}) =>
      CallToolResultSchema.parse(
        await client.callTool({ name, arguments: args }, CallToolResultSchema),
      );
    const session = (
      (await call('session_open', { requestId: id(), cwd: root }))
        .structuredContent as { result: { handle: string } }
    ).result.handle;
    const result = await call('js', {
      session,
      requestId: id(),
      code: [
        `const tree = await nodeRepl.process.tree({ rootPid: ${process.pid}, maxNodes: 16 });`,
        `nodeRepl.write('RESULT ' + JSON.stringify({ count: tree.nodes.length, self: tree.nodes[0].pid, link: tree.nodes[0].parentLink }));`,
      ].join('\n'),
    });
    const text = (result.content as Array<{ text?: string }>)
      .map((item) => item.text ?? '')
      .join('');
    const parsed = JSON.parse(/RESULT (\{[^\n]*\})/.exec(text)![1]) as {
      count: number;
      self: number;
      link: string;
    };
    expect(parsed.count).toBeGreaterThan(0);
    expect(parsed.self).toBe(process.pid);
    expect(parsed.link).toBe('root');
  } finally {
    await client.close();
    try {
      await runtime.dispose();
    } catch {
      // Cleanup is bounded by the test timeout.
    }
    await runtime.server.close();
  }
}, 60_000);
