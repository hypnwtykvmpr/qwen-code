#!/usr/bin/env node
/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

import { spawnSync } from 'node:child_process';
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readdirSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { StdioClientTransport } from '@modelcontextprotocol/sdk/client/stdio.js';
import {
  nativeSettlementFailure,
  verifyRequestId,
} from './verify-request-id.mjs';

const scriptDirectory = path.dirname(fileURLToPath(import.meta.url));
const packageRoot = path.resolve(scriptDirectory, '..');
const npmRegistry = 'https://registry.npmjs.org';

function valueAfter(flag) {
  const index = process.argv.indexOf(flag);
  if (index < 0 || !process.argv[index + 1]) {
    throw new Error(`missing ${flag}`);
  }
  return process.argv[index + 1];
}

function run(command, args, options = {}) {
  const npm = command === 'npm' ? npmInvocation() : null;
  const result = spawnSync(
    npm?.command ?? command,
    [...(npm?.prefix ?? []), ...args],
    {
      cwd: options.cwd ?? packageRoot,
      encoding: options.capture ? 'utf8' : undefined,
      stdio: options.capture ? 'pipe' : 'inherit',
    },
  );
  if (result.error) throw result.error;
  if (result.status !== 0) {
    const detail = options.capture ? `\n${result.stderr || result.stdout}` : '';
    throw new Error(`${command} exited with status ${result.status}${detail}`);
  }
  return result.stdout;
}

function npmInvocation() {
  const execPath = process.env.npm_execpath;
  if (
    execPath !== undefined &&
    execPath.endsWith('.js') &&
    existsSync(execPath)
  ) {
    return { command: process.execPath, prefix: [execPath] };
  }
  const besideNode = path.join(
    path.dirname(process.execPath),
    'node_modules',
    'npm',
    'bin',
    'npm-cli.js',
  );
  if (existsSync(besideNode)) {
    return { command: process.execPath, prefix: [besideNode] };
  }
  return { command: 'npm', prefix: [] };
}

function runNpm(args, options = {}) {
  return run('npm', args, options);
}

function spawnNpm(args, options) {
  const npm = npmInvocation();
  return spawnSync(npm.command, [...npm.prefix, ...args], options);
}

async function callTool(client, name, args = {}) {
  const deadline = Date.now() + 30_000;
  for (;;) {
    const reply = await client.callTool({ name, arguments: args });
    const envelope = reply.structuredContent;
    if (envelope?.ok) return envelope.result;
    if (envelope?.error?.retryable === true && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 50));
      continue;
    }
    throw new Error(`${name}: ${JSON.stringify(envelope ?? reply)}`);
  }
}

async function runNativeExperimentalSmoke(installedRoot, target) {
  const expectedQualification = ['win32-x64', 'darwin-arm64'].includes(target)
    ? 'qualified'
    : 'development-unqualified';
  const stateDirectory = mkdtempSync(
    path.join(tmpdir(), 'node-repl-io-verify-state-'),
  );
  const work = mkdtempSync(path.join(tmpdir(), 'node-repl-io-verify-cwd-'));
  const env = {
    ...process.env,
    NODE_REPL_IO_STATE_DIR: stateDirectory,
    NODE_REPL_IO_BYTE_PATH: 'rust',
  };
  delete env.NATIVE_IO_DEVELOPMENT_ROOT;
  const transport = new StdioClientTransport({
    command: process.execPath,
    args: [path.join(installedRoot, 'dist', 'experimental.js')],
    cwd: work,
    env,
    stderr: 'pipe',
  });
  let stderr = '';
  transport.stderr?.on('data', (chunk) => {
    stderr += chunk;
  });
  const client = new Client({
    name: 'node-repl-native-package-smoke',
    version: '0',
  });
  try {
    await client.connect(transport);
    const capabilities = await callTool(client, 'io_capabilities');
    if (capabilities.backend?.native?.kind !== 'rust') {
      throw new Error(
        `expected native rust selection, received ${JSON.stringify(capabilities.backend)}`,
      );
    }
    const detail =
      capabilities.capabilities?.features?.['io.process.spawn']?.detail ?? '';
    const unqualified = detail.includes('development-unqualified');
    if (expectedQualification === 'qualified' && unqualified) {
      throw new Error(`qualified target reported unqualified: ${detail}`);
    }
    if (expectedQualification === 'development-unqualified' && !unqualified) {
      throw new Error(`unqualified target did not report its class: ${detail}`);
    }
    const opened = await callTool(client, 'session_open', {
      requestId: verifyRequestId(capabilities.retryTimestamp),
      cwd: work,
    });
    const session = opened.handle;
    const cell = await callTool(client, 'js', {
      session,
      requestId: verifyRequestId(capabilities.retryTimestamp),
      code: 'console.log("VERIFY_JS " + JSON.stringify({sum: 2 + 3}))',
    });
    if (!/VERIFY_JS \{"sum":5\}/.test(cell.text)) {
      throw new Error(`experimental js cell failed: ${JSON.stringify(cell)}`);
    }
    const expected = 'verify-native-io-bytes';
    const run = await callTool(client, 'io_run', {
      session,
      requestId: verifyRequestId(capabilities.retryTimestamp),
      spec: {
        kind: 'spawn',
        mode: 'bytes',
        program: process.execPath,
        args: ['-e', `process.stdout.write(${JSON.stringify(expected)})`],
        output: { capture: 'artifact', digest: 'sha-256' },
        deadlineMs: 30_000,
      },
    });
    const operation = run.operation.operationId;
    let status;
    const until = Date.now() + 60_000;
    do {
      status = (
        await callTool(client, 'io_wait', {
          session,
          operation,
          maxWaitMs: 500,
        })
      ).status;
      if (
        status.terminal !== null &&
        status.cleanupComplete &&
        status.outputComplete &&
        status.cleanupCertainty === 'proved'
      )
        break;
    } while (Date.now() < until);
    const settlementFailure = nativeSettlementFailure(status);
    if (settlementFailure !== null) {
      throw new Error(settlementFailure);
    }
    const stdout = status.streams.find(
      (stream) => stream.stream.kind === 'process-stdout',
    );
    if (!stdout) throw new Error('native operation had no stdout stream');
    const page = await callTool(client, 'io_read', {
      session,
      selector: {
        operation,
        streamNumber: stdout.stream.streamNumber,
        direction: 'out',
      },
      cursor: 0,
      maxBytes: 1024,
      decoder: 'bytes',
    });
    const text = Buffer.from(page.data, 'base64').toString('utf8');
    if (text !== expected) {
      throw new Error(`native io_read returned ${JSON.stringify(text)}`);
    }
  } catch (error) {
    const suffix = stderr === '' ? '' : `\nstderr tail: ${stderr.slice(-2000)}`;
    throw new Error(
      `native experimental smoke failed for ${target}: ${error instanceof Error ? error.message : String(error)}${suffix}`,
    );
  } finally {
    await client.close().catch(() => undefined);
    rmSync(stateDirectory, { recursive: true, force: true });
    rmSync(work, { recursive: true, force: true });
  }
}

// A fresh output directory per run is the gate default: stale tarballs from
// an earlier verification can never contaminate the artifact under test.
const outputDirectory = process.argv.includes('--output-dir')
  ? path.resolve(valueAfter('--output-dir'))
  : mkdtempSync(path.join(tmpdir(), 'node-repl-verify-'));
console.log(`verify output directory: ${outputDirectory}`);
const localDependencies = ['--sdk-tarball', '--browser-tarball'].flatMap(
  (flag) => {
    const index = process.argv.indexOf(flag);
    return index < 0 ? [] : [path.resolve(valueAfter(flag))];
  },
);
const nativeExpectation = process.argv.includes('--native-expectation')
  ? valueAfter('--native-expectation')
  : null;
if (nativeExpectation !== null) {
  if (!/^(win32|linux|darwin)-(x64|arm64)$/.test(nativeExpectation)) {
    throw new Error(
      `--native-expectation must be a platform-architecture pair, received ${nativeExpectation}`,
    );
  }
  const hostTarget = `${process.platform}-${process.arch}`;
  if (nativeExpectation !== hostTarget) {
    throw new Error(
      `native expectation ${nativeExpectation} cannot run on ${hostTarget}`,
    );
  }
}
// Qualification runs execute against a tree whose version is not yet
// released: the registry integrity comparison and the publish dry-run are
// release-phase checks and would throw on every pre-release qualification.
const skipRegistryCheck = process.argv.includes('--skip-registry-check');

const manifest = JSON.parse(
  readFileSync(path.join(packageRoot, 'package.json'), 'utf8'),
);
if (manifest.name !== '@qwen-code/node-repl-mcp') {
  throw new Error(`unexpected package name ${manifest.name}`);
}

mkdirSync(outputDirectory, { recursive: true });
run('npm', ['run', nativeExpectation === null ? 'build' : 'build:native']);
const packOutputRaw = JSON.parse(
  runNpm(['pack', '.', '--pack-destination', outputDirectory, '--json'], {
    capture: true,
  }),
);
// npm pack --json emits an array of pack descriptors, but workspace-aware
// npm versions may key the same descriptors by package name in an object.
const packOutput = Array.isArray(packOutputRaw)
  ? packOutputRaw
  : packOutputRaw !== null && typeof packOutputRaw === 'object'
    ? Object.values(packOutputRaw)
    : [];
if (packOutput.length !== 1) {
  throw new Error('npm pack did not produce exactly one package');
}

const packed = packOutput[0];
if (packed.name !== manifest.name || packed.version !== manifest.version) {
  throw new Error(
    `packed identity ${packed.name}@${packed.version} does not match source`,
  );
}
const packedPaths = packed.files.map((entry) => entry.path);
for (const required of [
  'LICENSE',
  'README.md',
  'dist/index.js',
  'dist/index.d.ts',
  'dist/kernel-manager.js',
  'dist/mcp-server.js',
  'dist/experimental.js',
  'dist/experimental-server.js',
  'dist/io/file-identity-probe.js',
  'dist/runtime/kernel.mjs',
  'dist/runtime/module-loader.mjs',
  'dist/runtime/managed-io.mjs',
  'dist/runtime/managed-io-facade.mjs',
  'dist/runtime/desktop-host.mjs',
  'dist/runtime/tree-sitter-javascript.wasm',
]) {
  if (!packedPaths.includes(required)) {
    throw new Error(`packed Node REPL is missing ${required}`);
  }
}
if (nativeExpectation !== null) {
  const nativeManifest = `dist/native/${nativeExpectation}/native-io.manifest.json`;
  if (!packedPaths.includes(nativeManifest)) {
    throw new Error(
      `packed Node REPL is missing the expected native target bundle ${nativeExpectation}`,
    );
  }
}
const forbidden = packedPaths.find(
  (entry) => entry.startsWith('src/') || entry.includes('.test.'),
);
if (forbidden) {
  throw new Error(`packed Node REPL contains development source: ${forbidden}`);
}

const tarball = path.join(outputDirectory, packed.filename);
const tarballs = readdirSync(outputDirectory).filter((entry) =>
  entry.endsWith('.tgz'),
);
if (tarballs.length !== 1 || tarballs[0] !== packed.filename) {
  throw new Error(
    `expected exactly one Node REPL tarball, found ${tarballs.join(', ')}`,
  );
}
if (!skipRegistryCheck) {
  const remoteIntegrityResult = spawnNpm(
    [
      'view',
      `${packed.name}@${packed.version}`,
      'dist.integrity',
      `--registry=${npmRegistry}`,
    ],
    { cwd: packageRoot, encoding: 'utf8', stdio: 'pipe' },
  );
  if (remoteIntegrityResult.error) throw remoteIntegrityResult.error;
  const remoteIntegrity =
    remoteIntegrityResult.status === 0
      ? remoteIntegrityResult.stdout.trim()
      : '';
  if (remoteIntegrity) {
    if (remoteIntegrity !== packed.integrity) {
      throw new Error(
        `${packed.name}@${packed.version} already exists with different integrity`,
      );
    }
  } else {
    run('npm', [
      'publish',
      tarball,
      '--dry-run',
      '--access',
      'public',
      '--json',
      `--registry=${npmRegistry}`,
    ]);
  }
}

const consumer = mkdtempSync(path.join(tmpdir(), 'qwen-node-repl-consumer-'));
const textOf = (result) =>
  (result.content ?? [])
    .filter((block) => block.type === 'text')
    .map((block) => block.text)
    .join('');

try {
  writeFileSync(
    path.join(consumer, 'package.json'),
    `${JSON.stringify(
      { name: 'node-repl-release-smoke', private: true, type: 'module' },
      null,
      2,
    )}\n`,
  );
  run(
    'npm',
    [
      'install',
      tarball,
      ...localDependencies,
      '--no-audit',
      '--no-fund',
      `--registry=${npmRegistry}`,
    ],
    { cwd: consumer },
  );

  const installedRoot = path.join(
    consumer,
    'node_modules',
    '@qwen-code',
    'node-repl-mcp',
  );
  const installedManifest = JSON.parse(
    readFileSync(path.join(installedRoot, 'package.json'), 'utf8'),
  );
  if (
    installedManifest.name !== manifest.name ||
    installedManifest.version !== manifest.version
  ) {
    throw new Error('clean install resolved the wrong Node REPL package');
  }
  const serverEntry = path.join(installedRoot, 'dist', 'index.js');
  if (!existsSync(serverEntry)) {
    throw new Error('clean install is missing the Node REPL entry point');
  }
  const transport = new StdioClientTransport({
    command: process.execPath,
    args: [serverEntry],
    cwd: consumer,
  });
  const client = new Client({
    name: 'node-repl-package-smoke',
    version: '0.0.0',
  });
  try {
    await client.connect(transport);
    const instructions = client.getInstructions() ?? '';
    if (
      instructions.length === 0 ||
      instructions.length >= 256 ||
      !instructions.includes('runtime documentation') ||
      instructions.includes('Computer Use')
    ) {
      throw new Error(
        'MCP initialize instructions are not the minimal Node REPL contract',
      );
    }
    const tools = await client.listTools();
    const names = tools.tools.map((tool) => tool.name).sort();
    if (names.join(',') !== 'js,js_reset') {
      throw new Error(`unexpected MCP tools: ${names.join(',')}`);
    }

    const initial = await client.callTool({
      name: 'js',
      arguments: { code: 'const releaseValue = 40;' },
    });
    if (initial.isError || !textOf(initial).includes('cua.desktop'))
      throw new Error(
        'clean package did not preload matching runtime documentation',
      );
    const persisted = await client.callTool({
      name: 'js',
      arguments: { code: 'nodeRepl.write(String(releaseValue + 2));' },
    });
    if (!textOf(persisted).includes('42')) {
      throw new Error('packed MCP server did not preserve cell bindings');
    }

    await client.callTool({ name: 'js_reset', arguments: {} });
    const reset = await client.callTool({
      name: 'js',
      arguments: { code: 'nodeRepl.write(typeof releaseValue);' },
    });
    if (!textOf(reset).includes('undefined')) {
      throw new Error('packed MCP server did not clear bindings on reset');
    }
  } finally {
    await client.close();
  }
  if (nativeExpectation !== null) {
    await runNativeExperimentalSmoke(installedRoot, nativeExpectation);
  }
} finally {
  rmSync(consumer, { recursive: true, force: true });
}

process.stdout.write(
  `${JSON.stringify({
    name: packed.name,
    version: packed.version,
    tarball,
    integrity: packed.integrity,
    fileCount: packed.files.length,
    nativeExpectation,
  })}\n`,
);
