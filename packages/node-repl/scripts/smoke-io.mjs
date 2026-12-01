/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Load smoke for a staged native artifact tree.
 *
 * Usage: node smoke-io.mjs --dir <tree>
 *
 * The tree is the bundle layout:
 *
 *   <tree>/native/<platform>-<arch>/{ownership.node,worker,native-io.manifest.json}
 *   <tree>/runtime/...
 *
 * The smoke requires the addon, compares its build identity with the manifest,
 * then claims and starts the real worker over the same two named pipes the
 * backend uses, and requires a HELLO frame on each connection with the nonce and
 * incarnation the claim named. It never touches a registration, an installed
 * runtime or a broker; the worker it starts is closed before it returns.
 */

import { createRequire } from 'node:module';
import { randomBytes } from 'node:crypto';
import { existsSync, writeSync } from 'node:fs';
import net from 'node:net';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

import { isDirectory, readManifest } from './io-artifacts.mjs';

const HANDSHAKE_DEADLINE_MS = 15_000;
const POLL_MS = 50;
const HEADER_LEN = 40;
const FRAME_TYPE_HELLO = 8;
const REQUIRED_METHODS = [
  'claimWorker',
  'startWorker',
  'revoke',
  'snapshot',
  'close',
  'subscribe',
  'unsubscribe',
  'stats',
  'monotonicMillis',
];

function nowMs() {
  return Date.now();
}

/** Listen on both pipe names the worker connects to, before any claim. */
async function listen(controlName, dataName) {
  const sockets = { control: null, data: null };
  const accept = (side) => (socket) => {
    if (sockets[side] !== null) {
      socket.destroy();
      return;
    }
    sockets[side] = socket;
  };
  const control = net.createServer(accept('control'));
  const data = net.createServer(accept('data'));
  await new Promise((resolve, reject) => {
    control.once('error', reject);
    control.listen(controlName, resolve);
  });
  await new Promise((resolve, reject) => {
    data.once('error', reject);
    data.listen(dataName, resolve);
  });
  return { control, data, sockets };
}

function waitFor(predicate, deadline) {
  return new Promise((resolve) => {
    const timer = setInterval(() => {
      if (predicate() || nowMs() > deadline) {
        clearInterval(timer);
        resolve(predicate());
      }
    }, POLL_MS);
  });
}

/** Read the first frame of one connection as a HELLO payload. */
function readHello(socket, deadline) {
  return new Promise((resolve) => {
    let buffer = Buffer.alloc(0);
    let settled = false;
    const finish = (value) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      socket.off('data', onData);
      resolve(value);
    };
    const timer = setTimeout(
      () => finish(null),
      Math.max(0, deadline - nowMs()),
    );
    const onData = (chunk) => {
      buffer = Buffer.concat([buffer, chunk]);
      if (buffer.length < HEADER_LEN) return;
      const frameType = buffer[2];
      const payloadLength = buffer.readUInt32LE(24);
      if (buffer.length < HEADER_LEN + payloadLength) return;
      const payload = buffer.subarray(HEADER_LEN, HEADER_LEN + payloadLength);
      if (frameType !== FRAME_TYPE_HELLO) {
        finish(null);
        return;
      }
      try {
        finish(JSON.parse(payload.toString('utf8')));
      } catch {
        finish(null);
      }
    };
    socket.on('data', onData);
  });
}

/**
 * Run the smoke against one tree. Returns a structured result; it never throws
 * for an artifact problem, so a caller can report exactly which check failed.
 */
export async function runSmoke(treeRoot) {
  const root = path.resolve(treeRoot);
  if (!isDirectory(root)) {
    return { ok: false, reason: 'tree-missing', detail: root, checks: [] };
  }
  let manifest;
  try {
    manifest = readManifest(root);
  } catch (error) {
    return {
      ok: false,
      reason: 'manifest-unreadable',
      detail: error instanceof Error ? error.message : String(error),
      checks: [],
    };
  }
  const targetDirectory = path.dirname(manifest.manifestPath);
  const addonPath = path.join(targetDirectory, manifest.manifest.addon.file);
  const workerPath = path.join(targetDirectory, manifest.manifest.worker.file);
  for (const [label, file] of [
    ['addon', addonPath],
    ['worker', workerPath],
  ]) {
    if (!existsSync(file)) {
      return {
        ok: false,
        reason: 'artifact-missing',
        detail: `${label}: ${file}`,
        checks: [],
      };
    }
  }

  let binding;
  try {
    binding = createRequire(import.meta.url)(addonPath);
  } catch (error) {
    return {
      ok: false,
      reason: 'addon-load-failed',
      detail: error instanceof Error ? error.message : String(error),
      checks: [],
    };
  }
  const checks = [];
  const missing = REQUIRED_METHODS.filter(
    (name) => typeof binding[name] !== 'function',
  );
  if (missing.length > 0) {
    return {
      ok: false,
      reason: 'binding-incomplete',
      detail: missing.join(', '),
      checks,
    };
  }
  checks.push('binding-surface');

  const build = binding.build;
  // The addon reports the platform name the native build used: 'windows' for a
  // win32 artifact and 'macos' for a darwin one. The loader maps win32 only;
  // this smoke maps both so it stays honest on every target.
  const expectedTarget =
    manifest.manifest.target === 'win32'
      ? 'windows'
      : manifest.manifest.target === 'darwin'
        ? 'macos'
        : manifest.manifest.target;
  const identity = {
    target: build?.target,
    arch: build?.arch,
    version: build?.version,
    nodeApiFloor: build?.nodeApiFloor,
  };
  if (
    identity.target !== expectedTarget ||
    identity.arch !== manifest.manifest.arch ||
    identity.version !== manifest.manifest.buildVersion ||
    typeof identity.nodeApiFloor !== 'number' ||
    identity.nodeApiFloor > manifest.manifest.nodeApiFloor
  ) {
    return {
      ok: false,
      reason: 'build-identity-mismatch',
      detail: JSON.stringify({
        reported: identity,
        expectedTarget,
        manifest: manifest.manifest,
      }),
      checks,
    };
  }
  checks.push('build-identity');

  const nonce = randomBytes(16).toString('hex');
  const controlName = `\\\\.\\pipe\\node-repl-smoke-${nonce}-control`;
  const dataName = `\\\\.\\pipe\\node-repl-smoke-${nonce}-data`;
  const incarnation = `smoke-${nonce.slice(0, 8)}`;
  const server = await listen(controlName, dataName);
  const deadline = nowMs() + HANDSHAKE_DEADLINE_MS;
  let token = null;
  try {
    const owner = {
      hostId: 'io-smoke-host',
      brokerInstance: 'io-smoke-broker',
      sessionId: 'io-smoke-session',
      generation: 1,
    };
    const claim = binding.claimWorker({
      owner,
      workerIncarnation: incarnation,
      incarnationEpoch: 1,
      executable: workerPath,
      args: [
        '--ipc-control',
        controlName,
        '--ipc-data',
        dataName,
        '--ipc-nonce',
        nonce,
      ],
      environment: { kind: 'inherited' },
    });
    if (claim?.ok !== true || typeof claim.token !== 'string') {
      return {
        ok: false,
        reason: 'claim-refused',
        detail: JSON.stringify(claim),
        checks,
      };
    }
    token = claim.token;
    checks.push('worker-claimed');

    const started = binding.startWorker(token);
    if (started?.ok !== true) {
      return {
        ok: false,
        reason: 'start-refused',
        detail: JSON.stringify(started),
        checks,
      };
    }

    const bothConnected = await waitFor(
      () => server.sockets.control !== null && server.sockets.data !== null,
      deadline,
    );
    if (!bothConnected) {
      return {
        ok: false,
        reason: 'worker-connect-timeout',
        detail: JSON.stringify({
          control: server.sockets.control !== null,
          data: server.sockets.data !== null,
        }),
        checks,
      };
    }
    checks.push('worker-connected');

    const controlHello = await readHello(server.sockets.control, deadline);
    const dataHello = await readHello(server.sockets.data, deadline);
    if (controlHello === null || dataHello === null) {
      return {
        ok: false,
        reason: 'hello-missing',
        detail: JSON.stringify({ control: controlHello, data: dataHello }),
        checks,
      };
    }
    checks.push('worker-hello');

    for (const [side, hello] of [
      ['control', controlHello],
      ['data', dataHello],
    ]) {
      if (
        hello.nonce !== nonce ||
        hello.workerIncarnation !== incarnation ||
        hello.incarnationEpoch !== 1
      ) {
        return {
          ok: false,
          reason: 'handshake-mismatch',
          detail: JSON.stringify({ side, hello }),
          checks,
        };
      }
    }
    checks.push('handshake-identity');

    if (
      typeof controlHello.protocolVersion !== 'string' ||
      controlHello.cleanup?.scope !== 'job'
    ) {
      return {
        ok: false,
        reason: 'hello-contract-mismatch',
        detail: JSON.stringify(controlHello),
        checks,
      };
    }
    checks.push('hello-contract');

    return {
      ok: true,
      reason: null,
      detail: JSON.stringify({
        target: manifest.target,
        build: identity,
        protocolVersion: controlHello.protocolVersion,
        cleanupScope: controlHello.cleanup.scope,
      }),
      checks,
    };
  } finally {
    for (const socket of [server.sockets.control, server.sockets.data]) {
      socket?.destroy();
    }
    server.control.close();
    server.data.close();
    if (token !== null) {
      try {
        const pending = binding.close(token);
        if (pending !== null && pending !== undefined) await pending;
      } catch {
        /* The result already reflects the checks that ran. */
      }
    }
  }
}

const isMain =
  process.argv[1] !== undefined &&
  path.resolve(process.argv[1]) ===
    path.resolve(fileURLToPath(import.meta.url));

if (isMain) {
  const args = process.argv.slice(2);
  const index = args.indexOf('--dir');
  if (index < 0 || args[index + 1] === undefined) {
    console.error('usage: node smoke-io.mjs --dir <tree>');
    process.exit(2);
  }
  const result = await runSmoke(args[index + 1]);
  writeSync(1, `${JSON.stringify(result, null, 2)}\n`);
  process.exit(result.ok ? 0 : 1);
}
