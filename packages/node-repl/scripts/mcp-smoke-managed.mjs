/**
 * @license
 * Copyright 2025 Qwen
 * SPDX-License-Identifier: Apache-2.0
 */

// End-to-end MCP-wire smoke for the managed I/O server, mirroring the
// verify-package native smoke contract: spawn the built experimental stdio
// server with the rust byte path forced and confirm through a real MCP client
// that the native backend is the rust one and that io.process.spawn is
// supported with the qualification class this host target must report.
// Run after the build and provisioning:  node scripts/mcp-smoke-managed.mjs
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { StdioClientTransport } from '@modelcontextprotocol/sdk/client/stdio.js';

const here = path.dirname(fileURLToPath(import.meta.url));
const serverEntry = path.join(here, '..', 'dist', 'experimental.js');

// Probe hygiene, same as the verify-package smoke: the default state
// directory is machine-global and exactly one live managed server may own its
// journal, so this probe isolates itself in a throwaway state directory. The
// rust byte path is forced exactly as the printed client configuration
// forces it; that variable is the environment this smoke shares with the
// configuration the setup prints.
const stateDir = fs.mkdtempSync(path.join(os.tmpdir(), 'node-repl-io-smoke-'));
const workDir = fs.mkdtempSync(
  path.join(os.tmpdir(), 'node-repl-io-smoke-cwd-'),
);

const transport = new StdioClientTransport({
  command: process.execPath,
  args: [serverEntry],
  cwd: workDir,
  env: {
    ...process.env,
    NODE_REPL_IO_BYTE_PATH: 'rust',
    NODE_REPL_IO_STATE_DIR: stateDir,
  },
  stderr: 'pipe',
});
let stderr = '';
transport.stderr?.on('data', (chunk) => {
  stderr += chunk;
});
const client = new Client({ name: 'node-repl-io-smoke', version: '0.0.0' });

let failures = 0;
const check = (label, cond, detail) => {
  console.log(
    `${cond ? 'PASS' : 'FAIL'}  ${label}${detail ? ` â€” ${detail}` : ''}`,
  );
  if (!cond) failures++;
};

// The packed-verify classification: win32-x64 and darwin-arm64 are
// release-qualified; every other provisionable target must report itself
// development-unqualified.
const hostTarget = `${process.platform}-${process.arch}`;
const expectedQualification = ['win32-x64', 'darwin-arm64'].includes(hostTarget)
  ? 'qualified'
  : 'development-unqualified';

try {
  await client.connect(transport);

  const capsReply = await client.callTool({
    name: 'io_capabilities',
    arguments: {},
  });
  const caps =
    capsReply.structuredContent?.result ?? capsReply.structuredContent;
  const nativeKind = caps?.backend?.native?.kind;
  check(
    'native backend is the rust one',
    nativeKind === 'rust',
    JSON.stringify(caps?.backend ?? {}).slice(0, 200),
  );

  const spawn = caps?.capabilities?.features?.['io.process.spawn'];
  check(
    'io.process.spawn is supported',
    spawn?.supported === true,
    spawn ? JSON.stringify(spawn).slice(0, 200) : 'feature leaf missing',
  );

  const detail = spawn?.detail ?? '';
  const reportsUnqualified = detail.includes('development-unqualified');
  check(
    `host target ${hostTarget} reports its ${expectedQualification} class`,
    expectedQualification === 'qualified'
      ? !reportsUnqualified
      : reportsUnqualified,
    detail.slice(0, 160),
  );
} catch (error) {
  check(
    'managed server answers a handshake',
    false,
    `${error instanceof Error ? error.message : String(error)}${stderr ? ` â€” stderr: ${stderr.slice(0, 200)}` : ''}`,
  );
} finally {
  try {
    await client.close();
  } catch {
    // The server may already be gone after a failed handshake.
  }
  fs.rmSync(stateDir, { recursive: true, force: true });
  fs.rmSync(workDir, { recursive: true, force: true });
}

console.log(
  failures === 0 ? '\nMANAGED IO SMOKE PASSED' : `\n${failures} FAILED`,
);
process.exit(failures === 0 ? 0 : 1);
