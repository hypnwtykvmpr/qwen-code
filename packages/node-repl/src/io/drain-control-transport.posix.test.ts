import { spawn } from 'node:child_process';
import { existsSync } from 'node:fs';
import { lstat, mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { fileURLToPath } from 'node:url';
import path from 'node:path';
import type { CallToolResult } from '@modelcontextprotocol/sdk/types.js';
import { afterEach, expect, it } from 'vitest';
import {
  DRAIN_CONTROL_DIRECTORY,
  ensureControlSocketDirectory,
  openDrainControlTransport,
  readDrainControlEndpoint,
  type DrainControlTransportOptions,
} from './drain-control-transport.js';

const directories: string[] = [];

async function tempDir(): Promise<string> {
  const directory = await mkdtemp(path.join(tmpdir(), 'drain-control-'));
  directories.push(directory);
  return directory;
}

afterEach(async () => {
  for (const directory of directories.splice(0)) {
    await rm(directory, { recursive: true, force: true });
  }
});

function result(text: string): CallToolResult {
  return { content: [{ type: 'text', text }] };
}

function options(
  directory: string,
  dispatch: DrainControlTransportOptions['dispatch'],
): DrainControlTransportOptions {
  return {
    directory,
    installationId: 'installation',
    brokerInstance: 'broker',
    installationLifetimeOwned: true,
    resultMaxBytes: 1_048_576,
    requestMaxBytes: 65_536,
    dispatch,
  };
}

it('creates the socket parent owner-only, unpredictable and link-free', async () => {
  const directory = await ensureControlSocketDirectory();
  directories.push(directory);
  const stats = await lstat(directory);
  expect(stats.isDirectory()).toBe(true);
  expect(stats.isSymbolicLink()).toBe(false);
  expect(stats.mode & 0o777).toBe(0o700);
  // mkdtemp randomness: the name carries the prefix and a unpredictable tail,
  // never the fixed node-repl-io-<uid> a squatter could pre-create.
  const base = path.basename(directory);
  expect(base.startsWith('nrio-')).toBe(true);
  expect(base.length).toBeGreaterThan('nrio-'.length + 4);
  expect(base).not.toBe(
    `node-repl-io-${typeof process.getuid === 'function' ? process.getuid() : 0}`,
  );
});

it('owns one socket root per broker and retries a blocked removal', async () => {
  const firstDirectory = await tempDir();
  const first = await openDrainControlTransport(
    options(firstDirectory, async () => result('first')),
  );
  try {
    const secondDirectory = await tempDir();
    const second = await openDrainControlTransport(
      options(secondDirectory, async () => result('second')),
    );
    try {
      const firstRoot = path.dirname(
        (await readDrainControlEndpoint(firstDirectory)).endpoint,
      );
      const secondEndpoint = (await readDrainControlEndpoint(secondDirectory))
        .endpoint;
      expect(firstRoot).not.toBe(path.dirname(secondEndpoint));
      const blocker = path.join(firstRoot, 'retained');
      await writeFile(blocker, '');
      try {
        await expect(first.close()).resolves.toEqual({
          complete: false,
          pending: ['socket'],
        });
        expect(existsSync(blocker)).toBe(true);
      } finally {
        await rm(blocker, { force: true });
      }
      await expect(first.close()).resolves.toEqual({
        complete: true,
        pending: [],
      });
      expect(existsSync(firstRoot)).toBe(false);
      expect(existsSync(secondEndpoint)).toBe(true);
    } finally {
      await second.close();
    }
  } finally {
    await first.close();
  }
});

it('keeps the socket path short under a long state directory', async () => {
  const base = await tempDir();
  const directory = path.join(base, 'd'.repeat(120));
  await mkdir(directory, { recursive: true, mode: 0o700 });
  const transport = await openDrainControlTransport(
    options(directory, async () => result('short')),
  );
  const endpoint = await readDrainControlEndpoint(directory);
  expect(
    path.basename(path.dirname(endpoint.endpoint)).startsWith('nrio-'),
  ).toBe(true);
  expect(Buffer.byteLength(endpoint.endpoint, 'utf8')).toBeLessThanOrEqual(100);
  const recordDirectory = await lstat(
    path.join(directory, DRAIN_CONTROL_DIRECTORY),
  );
  expect(recordDirectory.isDirectory()).toBe(true);
  await expect(transport.close()).resolves.toEqual({
    complete: true,
    pending: [],
  });
});

it('a record from another root validates, legacy discovery reads, and cleanup owns its root', async () => {
  const uid = typeof process.getuid === 'function' ? process.getuid() : 0;
  const base = existsSync('/tmp') ? '/tmp' : tmpdir();
  // A separately allocated root exercises discovery without opening a broker
  // in this process at that path.
  const foreignRoot = await mkdtemp(path.join(base, 'nrio-'));
  directories.push(foreignRoot);
  await writeFile(
    path.join(foreignRoot, 'control-aa11bb22cc33dd44aa11bb22cc33dd44.sock'),
    '',
  );
  const directory = await tempDir();
  const controlDir = path.join(directory, DRAIN_CONTROL_DIRECTORY);
  await mkdir(controlDir, { recursive: true, mode: 0o700 });
  const foreignRecord = {
    v: 1,
    installationId: 'install',
    brokerInstance: 'broker',
    nonce: 'aa11bb22cc33dd44aa11bb22cc33dd44',
    endpoint: path.join(
      foreignRoot,
      'control-aa11bb22cc33dd44aa11bb22cc33dd44.sock',
    ),
    token: 'ab'.repeat(32),
  };
  await writeFile(
    path.join(controlDir, 'endpoint.json'),
    JSON.stringify(foreignRecord),
    { mode: 0o600 },
  );
  const read = await readDrainControlEndpoint(directory);
  expect(read.endpoint).toBe(foreignRecord.endpoint);

  // The strict legacy read path: a record into the fixed pre-migration root
  // shape still validates when that directory is genuinely owned and private.
  const legacyRoot = path.join(base, `node-repl-io-${uid}`);
  let legacyCreated = false;
  if (!existsSync(legacyRoot)) {
    await mkdir(legacyRoot, { mode: 0o700 });
    legacyCreated = true;
  }
  try {
    await writeFile(
      path.join(legacyRoot, 'control-aa11bb22cc33dd44aa11bb22cc33dd44.sock'),
      '',
    );
    const legacyRecord = {
      ...foreignRecord,
      endpoint: path.join(
        legacyRoot,
        'control-aa11bb22cc33dd44aa11bb22cc33dd44.sock',
      ),
    };
    await writeFile(
      path.join(controlDir, 'endpoint.json'),
      JSON.stringify(legacyRecord),
      { mode: 0o600 },
    );
    const legacyRead = await readDrainControlEndpoint(directory);
    expect(legacyRead.endpoint).toBe(legacyRecord.endpoint);
  } finally {
    await rm(
      path.join(legacyRoot, 'control-aa11bb22cc33dd44aa11bb22cc33dd44.sock'),
      {
        force: true,
      },
    );
    if (legacyCreated) await rm(legacyRoot, { recursive: true, force: true });
  }

  // A record whose root matches neither grammar is refused.
  const wrongRoot = await mkdtemp(path.join(base, 'wrong-'));
  directories.push(wrongRoot);
  const wrongRecord = {
    ...foreignRecord,
    endpoint: path.join(
      wrongRoot,
      'control-aa11bb22cc33dd44aa11bb22cc33dd44.sock',
    ),
  };
  await writeFile(
    path.join(controlDir, 'endpoint.json'),
    JSON.stringify(wrongRecord),
    { mode: 0o600 },
  );
  await expect(readDrainControlEndpoint(directory)).rejects.toMatchObject({
    name: 'DrainControlTransportError',
  });

  // Owned cleanup: a broker close removes its socket and the owned root.
  const brokerDirectory = await tempDir();
  const transport = await openDrainControlTransport(
    options(brokerDirectory, async () => result('status')),
  );
  const endpoint = await readDrainControlEndpoint(brokerDirectory);
  const ownedRoot = path.dirname(endpoint.endpoint);
  expect(/^nrio-.{6,}$/.test(path.basename(ownedRoot))).toBe(true);
  await transport.close();
  expect(existsSync(endpoint.endpoint)).toBe(false);
  expect(existsSync(ownedRoot)).toBe(false);
});

it('a fresh broker binds with the fixed name occupied and a separate client completes a request', async () => {
  const uid = typeof process.getuid === 'function' ? process.getuid() : 0;
  const base = existsSync('/tmp') ? '/tmp' : tmpdir();
  // The squatter: the fixed pre-migration root exists with a decoy socket in
  // it. A fresh broker must never throw here nor bind into it â€” it binds its
  // own mkdtemp root instead.
  const legacyRoot = path.join(base, `node-repl-io-${uid}`);
  const decoy = path.join(
    legacyRoot,
    'control-aa11bb22cc33dd44aa11bb22cc33dd44.sock',
  );
  let legacyCreated = false;
  if (!existsSync(legacyRoot)) {
    await mkdir(legacyRoot, { mode: 0o700 });
    legacyCreated = true;
  }
  await writeFile(decoy, '');
  const directory = await tempDir();
  let dispatched = 0;
  let ownedEndpointPath = '';
  let ownedBrokerRoot = '';
  const transport = await openDrainControlTransport(
    options(directory, async () => {
      dispatched += 1;
      return result('separate-client-ack');
    }),
  );
  try {
    const endpoint = await readDrainControlEndpoint(directory);
    // The broker bound in its own unpredictable root, not the squatter's.
    expect(endpoint.endpoint.startsWith(legacyRoot)).toBe(false);
    expect(existsSync(endpoint.endpoint)).toBe(true);
    ownedEndpointPath = endpoint.endpoint;
    ownedBrokerRoot = path.dirname(endpoint.endpoint);

    // The separate client: another process entirely, reading the record and
    // completing one request through the product's own client path. The
    // driver runs against an esbuild bundle of the transport module because
    // the child has no transpiler of its own.
    const driverDir = await tempDir();
    const bundlePath = path.join(driverDir, 'transport-bundle.mjs');
    const { execFileSync } = await import('node:child_process');
    execFileSync(
      process.platform === 'win32' ? 'npx.cmd' : 'npx',
      [
        'esbuild',
        'src/io/drain-control-transport.ts',
        '--bundle',
        '--format=esm',
        '--platform=node',
        `--outfile=${bundlePath}`,
      ],
      {
        cwd: fileURLToPath(new URL('../..', import.meta.url)),
        stdio: 'pipe',
      },
    );
    const driverPath = path.join(driverDir, 'client-driver.mjs');
    const driverSource = [
      'import { readDrainControlEndpoint, callDrainControlEndpoint } from ' +
        JSON.stringify('file://' + bundlePath) +
        ';',
      'const directory = process.argv[2];',
      'const endpoint = await readDrainControlEndpoint(directory);',
      'const reply = await callDrainControlEndpoint(',
      '  endpoint,',
      '  { id: 1, method: "capabilities", params: {} },',
      '  { timeoutMs: 10000 },',
      ');',
      'console.log("client-result:" + JSON.stringify(reply));',
    ].join(String.fromCharCode(10));
    await writeFile(driverPath, driverSource);
    const child = spawn(process.execPath, [driverPath, directory], {
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stdout = '';
    let stderr = '';
    child.stdout.on('data', (chunk) => (stdout += chunk));
    child.stderr.on('data', (chunk) => (stderr += chunk));
    const exitCode = await new Promise((resolve) => {
      child.on('exit', resolve);
      setTimeout(() => child.kill(), 30_000);
    });
    expect(stderr).toBe('');
    expect(exitCode).toBe(0);
    expect(stdout).toContain('client-result:');
    expect(stdout).toContain('separate-client-ack');
    expect(dispatched).toBe(1);
  } finally {
    await transport.close();
    // Owned cleanup: the broker's own socket and root are gone, asserted
    // unconditionally against the paths captured before close, while the
    // squatter's decoy in the fixed root is untouched.
    expect(ownedEndpointPath).not.toBe('');
    expect(existsSync(ownedEndpointPath)).toBe(false);
    expect(ownedBrokerRoot).not.toBe('');
    expect(existsSync(ownedBrokerRoot)).toBe(false);
    expect(existsSync(decoy)).toBe(true);
    await rm(decoy, { force: true });
    if (legacyCreated) await rm(legacyRoot, { recursive: true, force: true });
  }
}, 120_000);
