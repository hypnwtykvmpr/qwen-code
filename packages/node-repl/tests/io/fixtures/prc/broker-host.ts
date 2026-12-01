/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * A broker in its own process, for the PRC-03 abrupt broker death case.
 *
 * It starts the real experimental broker on `<root>/state` with the
 * provisioned native bundle, opens one session over an in-memory MCP client,
 * starts one managed operation whose child writes `{root, grandchild}` PIDs to
 * `<pidFile>`, prints one JSON line with the request and operation IDs, and
 * then idles until the test terminates this process abruptly.
 *
 * With the optional `pre-start` mode the host instead starts a child that
 * appends one byte to `<pidFile>` per launch, waits only 1 ms for the start,
 * writes its ready line synchronously and terminates itself at once, so the
 * broker dies while the launch outcome is still uncertain.
 *
 * `pre-start-durable` does the same but terminates only after io_lookup
 * resolves the admission record, so the record is durable while the launch
 * outcome is still uncertain.
 *
 * Usage: node --import tsx broker-host.ts <root> <pidFile> [pre-start|pre-start-durable]
 */

import { randomBytes } from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';

import { createExperimentalNodeReplMcpServer } from '../../../../src/experimental-server.js';

const [root, pidFile, mode] = process.argv.slice(2);
if (root === undefined || pidFile === undefined)
  throw new Error('usage: broker-host.ts <root> <pidFile> [pre-start]');
const nativeRoot = process.env['NATIVE_IO_DEVELOPMENT_ROOT'];
if (nativeRoot === undefined)
  throw new Error('NATIVE_IO_DEVELOPMENT_ROOT is required');

const runtime = await createExperimentalNodeReplMcpServer(
  {
    cwd: root,
    homeDir: os.homedir(),
    tmpRootDir: path.join(root, 'kernels'),
    readableRoots: [root],
  },
  { stateDirectory: path.join(root, 'state'), nativeRoot, preloadCua: false },
);
const client = new Client({ name: 'prc-broker-host', version: '1' });
const [clientSide, serverSide] = InMemoryTransport.createLinkedPair();
await runtime.server.connect(serverSide);
await client.connect(clientSide);

const requestId = (): string =>
  `r1.${runtime.admission.retryTimestamp()}.${randomBytes(16).toString('hex')}`;

async function ok<T>(name: string, args: Record<string, unknown>): Promise<T> {
  const reply = await client.callTool({ name, arguments: args });
  const envelope = reply.structuredContent as
    | { ok: true; result: T }
    | { ok: false; error: { code: string; message: string } };
  if (!envelope.ok)
    throw new Error(
      `${name}: ${envelope.error.code} ${envelope.error.message}`,
    );
  return envelope.result;
}

const session = await ok<{ handle: string }>('session_open', {
  requestId: requestId(),
  cwd: root,
});
const runId = requestId();
if (mode === 'pre-start' || mode === 'pre-start-durable') {
  const preStart = await ok<{
    operation: { operationId: string; state: string };
  }>('io_run', {
    session: session.handle,
    requestId: runId,
    spec: {
      kind: 'spawn',
      program: process.execPath,
      mode: 'bytes',
      args: [
        '-e',
        `require('fs').appendFileSync(${JSON.stringify(pidFile)},'x');setTimeout(()=>{},120000)`,
      ],
    },
    waitMs: 1,
  });
  if (mode === 'pre-start-durable') {
    // Die only once the admission record is durable: io_lookup resolves it.
    for (let attempt = 0; attempt < 2_000; attempt += 1) {
      const reply = await client.callTool({
        name: 'io_lookup',
        arguments: { requestId: runId },
      });
      const envelope = reply.structuredContent as
        | { ok: true; result: { lookupKind: string } }
        | { ok: false; error: { retryable?: boolean } };
      if (envelope.ok && envelope.result.lookupKind === 'operation') break;
      await new Promise((resolve) => setTimeout(resolve, 1));
    }
  }
  fs.writeSync(
    1,
    JSON.stringify({
      ready: true,
      requestId: runId,
      operationId: preStart.operation.operationId,
      state: preStart.operation.state,
      descendants: [],
    }) + '\n',
  );
  process.kill(process.pid);
}
const started = await ok<{ operation: { operationId: string } }>('io_run', {
  session: session.handle,
  requestId: runId,
  spec: {
    kind: 'spawn',
    program: process.execPath,
    mode: 'bytes',
    args: [
      '-e',
      [
        "const {spawn}=require('child_process');",
        "const g=spawn(process.execPath,['-e','setTimeout(()=>{},120000)'],{stdio:'ignore',windowsHide:true});",
        `require('fs').writeFileSync(${JSON.stringify(pidFile)},JSON.stringify({root:process.pid,grandchild:g.pid}));`,
        'setTimeout(()=>{},120000)',
      ].join(''),
    ],
  },
  waitMs: 200,
});
// Wait for the managed tree, then snapshot every descendant of this broker
// process: workers, the session kernel and the managed tree.
const treeDeadline = Date.now() + 30_000;
while (!fs.existsSync(pidFile) && Date.now() < treeDeadline)
  await new Promise((resolve) => setTimeout(resolve, 20));
const tree = await ok<{
  nodes: Array<{
    pid: number;
    createdAt: number;
    imageName: string;
    depth: number;
  }>;
}>('process_tree', { rootPid: process.pid });
const descendants = tree.nodes
  .filter((node) => node.depth > 0)
  .map((node) => ({
    pid: node.pid,
    createdAt: node.createdAt,
    imageName: node.imageName,
  }));
process.stdout.write(
  JSON.stringify({
    ready: true,
    requestId: runId,
    operationId: started.operation.operationId,
    descendants,
  }) + '\n',
);
setInterval(() => undefined, 1_000);
