import { once } from 'node:events';
import { existsSync, promises as nodeFsPromises } from 'node:fs';
import {
  chmod,
  lstat,
  mkdir,
  mkdtemp,
  readFile,
  rename,
  rm,
  symlink,
  writeFile,
} from 'node:fs/promises';
import net from 'node:net';
import { tmpdir } from 'node:os';
import path from 'node:path';

import type { CallToolResult } from '@modelcontextprotocol/sdk/types.js';
import { afterEach, describe, expect, it } from 'vitest';

import {
  DRAIN_CONTROL_DIRECTORY,
  DRAIN_CONTROL_RECORD,
  callDrainControlEndpoint,
  ensureControlSocketDirectory,
  openDrainControlTransport,
  readDrainControlEndpoint,
  type DrainControlEndpoint,
  type DrainControlMethod,
  type DrainControlRequest,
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
  overrides: Partial<DrainControlTransportOptions> = {},
): DrainControlTransportOptions {
  return {
    directory,
    installationId: 'installation',
    brokerInstance: 'broker',
    installationLifetimeOwned: true,
    resultMaxBytes: 1_048_576,
    requestMaxBytes: 65_536,
    dispatch,
    ...overrides,
  };
}

function controlDir(directory: string): string {
  return path.join(directory, DRAIN_CONTROL_DIRECTORY);
}

function recordFile(directory: string): string {
  return path.join(controlDir(directory), DRAIN_CONTROL_RECORD);
}

function socketDirectory(): string {
  const uid = typeof process.getuid === 'function' ? process.getuid() : 0;
  const base = existsSync('/tmp') ? '/tmp' : tmpdir();
  return path.join(base, `node-repl-io-${uid}`);
}

function expectedPath(nonce: string): string {
  return process.platform === 'win32'
    ? `\\\\.\\pipe\\node-repl-io-control-${nonce}`
    : path.join(socketDirectory(), `control-${nonce}.sock`);
}

async function unboundEndpointPath(nonce: string): Promise<string> {
  if (process.platform === 'win32') return expectedPath(nonce);
  const root = await mkdtemp(
    path.join(path.dirname(socketDirectory()), 'nrio-'),
  );
  directories.push(root);
  return path.join(root, 'control-' + nonce + '.sock');
}

function requestLine(
  endpoint: DrainControlEndpoint,
  id: number | string,
  method: DrainControlMethod = 'drain_status',
): string {
  return `${JSON.stringify({
    jsonrpc: '2.0',
    id,
    method,
    params: {},
    auth: {
      token: endpoint.token,
      brokerInstance: endpoint.brokerInstance,
    },
  })}\n`;
}

async function connect(endpoint: DrainControlEndpoint): Promise<net.Socket> {
  const socket = net.connect(endpoint.endpoint);
  await once(socket, 'connect');
  return socket;
}

async function readLine(
  socket: net.Socket,
  timeoutMs = 30_000,
): Promise<string> {
  return new Promise<string>((resolve, reject) => {
    let buffer = '';
    const timer = setTimeout(() => {
      socket.destroy();
      reject(new Error('response line was not read'));
    }, timeoutMs);
    socket.on('data', (chunk: Buffer) => {
      buffer += chunk.toString('utf8');
      const newline = buffer.indexOf('\n');
      if (newline === -1) return;
      clearTimeout(timer);
      socket.destroy();
      resolve(buffer.slice(0, newline));
    });
    socket.on('error', (error) => {
      clearTimeout(timer);
      reject(error);
    });
  });
}

async function readAll(
  socket: net.Socket,
  timeoutMs = 30_000,
): Promise<Buffer> {
  return new Promise<Buffer>((resolve) => {
    const chunks: Buffer[] = [];
    let settled = false;
    const finish = () => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      socket.destroy();
      resolve(Buffer.concat(chunks));
    };
    const timer = setTimeout(finish, timeoutMs);
    socket.on('data', (chunk: Buffer) => chunks.push(chunk));
    socket.on('end', finish);
    socket.on('close', finish);
    socket.on('error', () => undefined);
  });
}

async function waitUntil(
  predicate: () => boolean,
  timeoutMs = 30_000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error('condition was not met');
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

function deferred<T>(): {
  readonly promise: Promise<T>;
  readonly resolve: (value: T) => void;
} {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

describe('drain control transport', () => {
  it('serves one authenticated request and removes only its own record', async () => {
    const directory = await tempDir();
    const calls: DrainControlRequest[] = [];
    const transport = await openDrainControlTransport(
      options(directory, async (request) => {
        calls.push(request);
        return result('status');
      }),
    );
    const endpoint = await readDrainControlEndpoint(directory);
    if (process.platform === 'win32') {
      expect(endpoint.endpoint).toBe(expectedPath(endpoint.nonce));
    } else {
      // The socket directory is an unpredictable per-instance one: the shape
      // is fixed, the location deliberately is not.
      expect(path.basename(endpoint.endpoint)).toBe(
        `control-${endpoint.nonce}.sock`,
      );
      expect(path.isAbsolute(endpoint.endpoint)).toBe(true);
    }
    if (process.platform !== 'win32') {
      const directoryStats = await lstat(controlDir(directory));
      expect(directoryStats.mode & 0o777).toBe(0o700);
      const recordStats = await lstat(recordFile(directory));
      expect(recordStats.mode & 0o777).toBe(0o600);
    }
    await expect(
      callDrainControlEndpoint(
        endpoint,
        { id: 'r1', method: 'drain_status', params: { drainId: 'd1' } },
        { timeoutMs: 30_000 },
      ),
    ).resolves.toEqual(result('status'));
    expect(calls).toEqual([
      { id: 'r1', method: 'drain_status', params: { drainId: 'd1' } },
    ]);
    await expect(transport.close()).resolves.toEqual({
      complete: true,
      pending: [],
    });
    await expect(readDrainControlEndpoint(directory)).rejects.toMatchObject({
      name: 'DrainControlTransportError',
      certainty: 'proved',
      requestId: null,
    });
  });

  it('opens even when the legacy fixed socket path is garbage', async () => {
    if (process.platform === 'win32') return;
    // The pre-fix transport squatted a predictable /tmp/node-repl-io-<uid>.
    // Anything another principal left there â€” a file, a link, a directory in
    // the wrong mode â€” must be irrelevant now: the socket lives in a
    // per-instance mkdtemp directory whose name nobody can predict.
    const uid = typeof process.getuid === 'function' ? process.getuid() : 0;
    const legacy = path.join(
      existsSync('/tmp') ? '/tmp' : tmpdir(),
      `node-repl-io-${uid}`,
    );
    let legacyExisted = false;
    try {
      legacyExisted = existsSync(legacy);
      if (!legacyExisted) await writeFile(legacy, 'squat');
      const directory = await tempDir();
      const transport = await openDrainControlTransport(
        options(directory, async () => result('status')),
      );
      const endpoint = await readDrainControlEndpoint(directory);
      expect(endpoint.endpoint.startsWith(legacy)).toBe(false);
      await transport.close();
    } finally {
      if (!legacyExisted) await rm(legacy, { force: true, recursive: true });
    }
  });

  it('authenticates before dispatch and refuses a forged token or broker', async () => {
    const directory = await tempDir();
    const calls: DrainControlRequest[] = [];
    const transport = await openDrainControlTransport(
      options(directory, async (request) => {
        calls.push(request);
        return result('unexpected');
      }),
    );
    const endpoint = await readDrainControlEndpoint(directory);
    await expect(
      callDrainControlEndpoint(
        { ...endpoint, token: '0'.repeat(64) },
        { id: 1, method: 'drain_status', params: {} },
        { timeoutMs: 30_000 },
      ),
    ).rejects.toMatchObject({
      name: 'DrainControlTransportError',
      certainty: 'proved',
      requestId: 1,
      message: 'unauthorized',
    });
    await expect(
      callDrainControlEndpoint(
        { ...endpoint, brokerInstance: 'other-broker' },
        { id: 2, method: 'drain_status', params: {} },
        { timeoutMs: 30_000 },
      ),
    ).rejects.toMatchObject({
      certainty: 'proved',
      requestId: 2,
    });
    expect(calls).toEqual([]);
    await transport.close();
  });

  it('bounds the request frame and reports it before dispatch', async () => {
    const directory = await tempDir();
    const calls: DrainControlRequest[] = [];
    const transport = await openDrainControlTransport(
      options(
        directory,
        async (request) => {
          calls.push(request);
          return result('unexpected');
        },
        { requestMaxBytes: 256 },
      ),
    );
    const endpoint = await readDrainControlEndpoint(directory);
    const socket = await connect(endpoint);
    socket.write('x'.repeat(300));
    const response = JSON.parse(await readLine(socket)) as {
      error?: { code?: number };
    };
    expect(response.error?.code).toBe(-32003);
    expect(calls).toEqual([]);
    await transport.close();
  });

  it('bounds connections and unfinished jobs without freeing a disconnected job slot', async () => {
    const directory = await tempDir();
    const calls: DrainControlRequest[] = [];
    const holds = Array.from({ length: 8 }, () => deferred<CallToolResult>());
    let next = 0;
    const transport = await openDrainControlTransport(
      options(directory, (request) => {
        calls.push(request);
        return holds[next++]!.promise;
      }),
    );
    const endpoint = await readDrainControlEndpoint(directory);
    const sockets: net.Socket[] = [];
    for (let index = 0; index < 8; index += 1) {
      const socket = await connect(endpoint);
      socket.write(requestLine(endpoint, index));
      sockets.push(socket);
    }
    await waitUntil(() => calls.length === 8);
    for (const socket of sockets) socket.destroy();
    await new Promise((resolve) => setTimeout(resolve, 100));
    await expect(
      callDrainControlEndpoint(
        endpoint,
        { id: 'over-capacity', method: 'drain_status', params: {} },
        { timeoutMs: 30_000 },
      ),
    ).rejects.toMatchObject({
      certainty: 'proved',
      requestId: 'over-capacity',
    });
    expect(calls).toHaveLength(8);
    const incomplete = await transport.close();
    expect(incomplete.complete).toBe(false);
    expect(incomplete.pending).toHaveLength(8);
    await expect(readDrainControlEndpoint(directory)).rejects.toMatchObject({
      certainty: 'proved',
    });
    for (const hold of holds) hold.resolve(result('late'));
    await expect(transport.close()).resolves.toEqual({
      complete: true,
      pending: [],
    });
  });

  it('never writes a frame above the configured result bound', async () => {
    const directory = await tempDir();
    const calls: DrainControlRequest[] = [];
    const transport = await openDrainControlTransport(
      options(
        directory,
        async (request) => {
          calls.push(request);
          return result('a result that cannot fit one byte');
        },
        { resultMaxBytes: 1 },
      ),
    );
    const endpoint = await readDrainControlEndpoint(directory);
    const authSocket = await connect(endpoint);
    authSocket.write(
      `${JSON.stringify({
        jsonrpc: '2.0',
        id: 1,
        method: 'drain_status',
        params: {},
        auth: {
          token: '0'.repeat(64),
          brokerInstance: endpoint.brokerInstance,
        },
      })}\n`,
    );
    const authBytes = await readAll(authSocket);
    expect(authBytes.byteLength).toBeLessThanOrEqual(1);
    expect(calls).toEqual([]);

    const socket = await connect(endpoint);
    socket.write(requestLine(endpoint, 2));
    const bytes = await readAll(socket);
    expect(bytes.byteLength).toBeLessThanOrEqual(1);
    expect(calls).toHaveLength(1);
    await transport.close();
  });

  it('reports a pre-send connect failure as proved', async () => {
    const nonce = 'a'.repeat(32);
    const endpoint = {
      v: 1,
      installationId: 'installation',
      brokerInstance: 'broker',
      nonce,
      endpoint: await unboundEndpointPath(nonce),
      token: 'b'.repeat(64),
    } satisfies DrainControlEndpoint;
    await expect(
      callDrainControlEndpoint(
        endpoint,
        { id: 'pre-send', method: 'drain_status', params: {} },
        { timeoutMs: 30_000 },
      ),
    ).rejects.toMatchObject({
      name: 'DrainControlTransportError',
      certainty: 'proved',
      requestId: 'pre-send',
    });
  });

  it('reports a post-send disconnect as uncertain', async () => {
    const nonce = 'c'.repeat(32);
    let endpointPath = expectedPath(nonce);
    if (process.platform !== 'win32') {
      const root = await ensureControlSocketDirectory();
      directories.push(root);
      endpointPath = path.join(root, `control-${nonce}.sock`);
    }
    const server = net.createServer((socket) => {
      socket.on('error', () => undefined);
      socket.once('data', () => socket.destroy());
    });
    await new Promise<void>((resolve, reject) => {
      const onError = (error: Error): void => reject(error);
      server.once('error', onError);
      server.listen(endpointPath, () => {
        server.off('error', onError);
        resolve();
      });
    });
    if (process.platform !== 'win32') await chmod(endpointPath, 0o600);
    try {
      await expect(
        callDrainControlEndpoint(
          {
            v: 1,
            installationId: 'installation',
            brokerInstance: 'broker',
            nonce,
            endpoint: endpointPath,
            token: 'd'.repeat(64),
          },
          { id: 'post-send', method: 'drain_status', params: {} },
          { timeoutMs: 30_000 },
        ),
      ).rejects.toMatchObject({
        name: 'DrainControlTransportError',
        certainty: 'uncertain',
        requestId: 'post-send',
      });
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it('never removes a replacement record at the published path', async () => {
    const directory = await tempDir();
    const transport = await openDrainControlTransport(
      options(directory, async () => result('owned')),
    );
    const foreignNonce = 'b'.repeat(32);
    const foreign = {
      v: 1,
      installationId: 'installation',
      brokerInstance: 'broker',
      nonce: foreignNonce,
      endpoint: await unboundEndpointPath(foreignNonce),
      token: 'c'.repeat(64),
    };
    await writeFile(recordFile(directory), `${JSON.stringify(foreign)}\n`, {
      mode: 0o600,
    });
    if (process.platform !== 'win32') await chmod(recordFile(directory), 0o600);
    await expect(transport.close()).resolves.toEqual({
      complete: true,
      pending: [],
    });
    await expect(readDrainControlEndpoint(directory)).resolves.toEqual(foreign);
    await expect(transport.close()).resolves.toEqual({
      complete: true,
      pending: [],
    });
  });

  it('keeps a same-content replacement whose file identity differs', async () => {
    const directory = await tempDir();
    const transport = await openDrainControlTransport(
      options(directory, async () => result('owned')),
    );
    const target = recordFile(directory);
    const bytes = await readFile(target);
    const original = await lstat(target);
    const aside = path.join(directory, 'original-record.json');
    await rename(target, aside);
    await writeFile(target, bytes, { flag: 'wx', mode: 0o600 });
    const replacement = await lstat(target);
    expect(
      original.dev !== replacement.dev || original.ino !== replacement.ino,
    ).toBe(true);
    await expect(transport.close()).resolves.toEqual({
      complete: true,
      pending: [],
    });
    await expect(readFile(target)).resolves.toEqual(bytes);
    await expect(readFile(aside)).resolves.toEqual(bytes);
  });

  it('retains the exact publication handle and exposes retry cleanup after failed close', async () => {
    const directory = await tempDir();
    const originalOpen = nodeFsPromises.open;
    let exactHandle:
      | Awaited<ReturnType<typeof nodeFsPromises.open>>
      | undefined;
    let exactClose: (() => Promise<void>) | undefined;
    let failed = 0;
    nodeFsPromises.open = (async (...args: Parameters<typeof originalOpen>) => {
      const handle = await originalOpen(...args);
      if (String(args[0]).endsWith('.tmp')) {
        exactHandle = handle;
        exactClose = handle.close.bind(handle) as () => Promise<void>;
        handle.close = async () => {
          failed += 1;
          throw Object.assign(
            new Error('injected publication handle close failure'),
            { code: 'EIO' },
          );
        };
      }
      return handle;
    }) as typeof nodeFsPromises.open;
    let caught: unknown;
    try {
      await openDrainControlTransport(
        options(directory, async () => result('unexpected')),
      );
    } catch (error) {
      caught = error;
    }
    nodeFsPromises.open = originalOpen;
    try {
      expect(failed).toBeGreaterThanOrEqual(2);
      expect(caught).toMatchObject({ name: 'DrainControlTransportError' });
      const retry = (caught as { retryCleanup?: () => Promise<void> })
        .retryCleanup;
      expect(typeof retry).toBe('function');
      if (exactHandle !== undefined && exactClose !== undefined)
        exactHandle.close = exactClose;
      await retry!();
      await expect(lstat(recordFile(directory))).rejects.toMatchObject({
        code: 'ENOENT',
      });
    } finally {
      nodeFsPromises.open = originalOpen;
      if (exactHandle !== undefined && exactClose !== undefined)
        exactHandle.close = exactClose;
    }
  });

  it('retains the discovery read handle and exposes cleanup when close fails', async () => {
    const directory = await tempDir();
    const transport = await openDrainControlTransport(
      options(directory, async () => result('unused')),
    );
    const endpoint = await readDrainControlEndpoint(directory);
    const originalOpen = nodeFsPromises.open;
    let readHandle: Awaited<ReturnType<typeof nodeFsPromises.open>> | undefined;
    let readClose: (() => Promise<void>) | undefined;
    let failed = 0;
    nodeFsPromises.open = (async (...args: Parameters<typeof originalOpen>) => {
      const handle = await originalOpen(...args);
      if (String(args[0]).endsWith('endpoint.json')) {
        readHandle = handle;
        readClose = handle.close.bind(handle) as () => Promise<void>;
        handle.close = async () => {
          failed += 1;
          throw Object.assign(
            new Error('injected discovery read close failure'),
            { code: 'EIO' },
          );
        };
      }
      return handle;
    }) as typeof nodeFsPromises.open;
    let caught: unknown;
    try {
      await readDrainControlEndpoint(directory);
    } catch (error) {
      caught = error;
    }
    nodeFsPromises.open = originalOpen;
    try {
      expect(failed).toBe(1);
      expect(caught).toMatchObject({
        name: 'DrainControlTransportError',
        certainty: 'proved',
        requestId: null,
      });
      const retry = (caught as { retryCleanup?: () => Promise<void> })
        .retryCleanup;
      expect(typeof retry).toBe('function');
      if (readHandle !== undefined && readClose !== undefined)
        readHandle.close = readClose;
      await retry!();
      await expect(readDrainControlEndpoint(directory)).resolves.toEqual(
        endpoint,
      );
    } finally {
      nodeFsPromises.open = originalOpen;
      if (readHandle !== undefined && readClose !== undefined)
        readHandle.close = readClose;
      await transport.close();
    }
  });

  it('does not delete a pre-existing file when the exclusive temp create fails', async () => {
    const directory = await tempDir();
    const originalOpen = nodeFsPromises.open;
    let sentinelPath = '';
    const sentinel = 'not created by the transport\n';
    nodeFsPromises.open = (async (...args: Parameters<typeof originalOpen>) => {
      if (String(args[0]).endsWith('.tmp')) {
        sentinelPath = String(args[0]);
        await writeFile(sentinelPath, sentinel, { flag: 'wx', mode: 0o600 });
        throw Object.assign(new Error('EEXIST collision'), { code: 'EEXIST' });
      }
      return originalOpen(...args);
    }) as typeof nodeFsPromises.open;
    let caught: unknown;
    try {
      await openDrainControlTransport(
        options(directory, async () => result('unused')),
      );
    } catch (error) {
      caught = error;
    }
    nodeFsPromises.open = originalOpen;
    expect(caught).toBeInstanceOf(Error);
    expect(sentinelPath).not.toBe('');
    await expect(readFile(sentinelPath, 'utf8')).resolves.toBe(sentinel);
    await expect(readDrainControlEndpoint(directory)).rejects.toMatchObject({
      certainty: 'proved',
    });
  });

  it('returns pending without opening a new read owner while a retained handle cannot close', async () => {
    const directory = await tempDir();
    const transport = await openDrainControlTransport(
      options(directory, async () => result('unused')),
    );
    const originalOpen = nodeFsPromises.open;
    let readHandle: Awaited<ReturnType<typeof nodeFsPromises.open>> | undefined;
    let readClose: (() => Promise<void>) | undefined;
    let recordOpens = 0;
    nodeFsPromises.open = (async (...args: Parameters<typeof originalOpen>) => {
      const handle = await originalOpen(...args);
      if (String(args[0]).endsWith('endpoint.json')) {
        recordOpens += 1;
        readHandle = handle;
        readClose = handle.close.bind(handle) as () => Promise<void>;
        handle.close = async () => {
          throw Object.assign(new Error('injected read close failure'), {
            code: 'EIO',
          });
        };
      }
      return handle;
    }) as typeof nodeFsPromises.open;
    try {
      await expect(transport.close()).resolves.toMatchObject({
        complete: false,
        pending: ['publication'],
      });
      expect(recordOpens).toBe(1);
      await expect(transport.close()).resolves.toMatchObject({
        complete: false,
        pending: ['publication'],
      });
      expect(recordOpens).toBe(1);
      nodeFsPromises.open = originalOpen;
      if (readHandle !== undefined && readClose !== undefined)
        readHandle.close = readClose;
      await expect(transport.close()).resolves.toEqual({
        complete: true,
        pending: [],
      });
    } finally {
      nodeFsPromises.open = originalOpen;
      if (readHandle !== undefined && readClose !== undefined)
        readHandle.close = readClose;
      await transport.close();
    }
  });

  it('retains the created handle until identity observation recovers', async () => {
    const directory = await tempDir();
    const originalOpen = nodeFsPromises.open;
    let tempPath = '';
    let originalHandle:
      | Awaited<ReturnType<typeof nodeFsPromises.open>>
      | undefined;
    let statFailures = 0;
    nodeFsPromises.open = (async (...args: Parameters<typeof originalOpen>) => {
      const handle = await originalOpen(...args);
      if (String(args[0]).endsWith('.tmp')) {
        tempPath = String(args[0]);
        originalHandle = handle;
        const realStat = handle.stat.bind(handle);
        handle.stat = (async () => {
          if (statFailures < 2) {
            statFailures += 1;
            throw Object.assign(new Error('transient stat failure'), {
              code: 'EIO',
            });
          }
          return realStat();
        }) as typeof handle.stat;
      }
      return handle;
    }) as typeof nodeFsPromises.open;
    let caught: unknown;
    try {
      await openDrainControlTransport(
        options(directory, async () => result('unused')),
      );
    } catch (error) {
      caught = error;
    }
    nodeFsPromises.open = originalOpen;
    try {
      expect(caught).toMatchObject({ name: 'DrainControlTransportError' });
      const retry = (caught as { retryCleanup?: () => Promise<void> })
        .retryCleanup;
      expect(typeof retry).toBe('function');
      expect(statFailures).toBe(2);
      const originalStats = await lstat(tempPath);
      const aside = path.join(directory, 'original-temp.bin');
      await rename(tempPath, aside);
      await writeFile(tempPath, 'foreign replacement\n', {
        flag: 'wx',
        mode: 0o600,
      });
      const replacement = await lstat(tempPath);
      expect(
        originalStats.dev !== replacement.dev ||
          originalStats.ino !== replacement.ino,
      ).toBe(true);
      expect(
        await originalHandle!.stat().then(
          () => true,
          () => false,
        ),
      ).toBe(true);
      await retry!();
      await expect(readFile(tempPath, 'utf8')).resolves.toBe(
        'foreign replacement\n',
      );
      await expect(readFile(aside, 'utf8')).resolves.toBe('');
    } finally {
      nodeFsPromises.open = originalOpen;
      if (originalHandle !== undefined)
        await originalHandle.close().catch(() => undefined);
    }
  });

  it('removes an empty temporary by created identity after a write failure', async () => {
    const directory = await tempDir();
    const originalOpen = nodeFsPromises.open;
    let tempPath = '';
    nodeFsPromises.open = (async (...args: Parameters<typeof originalOpen>) => {
      const handle = await originalOpen(...args);
      if (String(args[0]).endsWith('.tmp')) {
        tempPath = String(args[0]);
        handle.writeFile = async () => {
          throw Object.assign(new Error('injected write failure'), {
            code: 'ENOSPC',
          });
        };
      }
      return handle;
    }) as typeof nodeFsPromises.open;
    let caught: unknown;
    try {
      await openDrainControlTransport(
        options(directory, async () => result('unused')),
      );
    } catch (error) {
      caught = error;
    }
    nodeFsPromises.open = originalOpen;
    expect(caught).toBeInstanceOf(Error);
    expect((caught as { retryCleanup?: unknown }).retryCleanup).toBeUndefined();
    await expect(lstat(tempPath)).rejects.toMatchObject({ code: 'ENOENT' });
  });

  it('refuses to replace a stale record without the installation lifetime', async () => {
    const directory = await tempDir();
    await mkdir(controlDir(directory), { mode: 0o700 });
    const staleNonce = 'd'.repeat(32);
    const stale = {
      v: 1,
      installationId: 'installation',
      brokerInstance: 'broker',
      nonce: staleNonce,
      endpoint: await unboundEndpointPath(staleNonce),
      token: 'e'.repeat(64),
    };
    await writeFile(recordFile(directory), `${JSON.stringify(stale)}\n`, {
      mode: 0o600,
    });
    if (process.platform !== 'win32') await chmod(recordFile(directory), 0o600);
    if (process.platform === 'win32') {
      // A real stale record can only exist inside a tree that was protected
      // when its broker wrote it; planting one in a loose tree is not a state
      // production can produce, so normalize the fixture exactly like the
      // owning creation path does.
      const declared = process.env['NATIVE_IO_DEVELOPMENT_ROOT'];
      const { loadOwnershipBootstrap } = await import('./native-ownership.js');
      const loaded = loadOwnershipBootstrap(
        declared === undefined ? {} : { root: declared },
      );
      if (!loaded.available || loaded.bootstrap.secureDirectory === undefined)
        throw new Error('the win32 stale-record fixture needs secureDirectory');
      if (!loaded.bootstrap.secureDirectory(controlDir(directory)).ok)
        throw new Error(
          'the win32 stale-record fixture could not protect its tree',
        );
    }
    await expect(
      openDrainControlTransport({
        ...options(directory, async () => result('unexpected')),
        installationLifetimeOwned: false as unknown as true,
      }),
    ).rejects.toMatchObject({
      name: 'DrainControlTransportError',
      certainty: 'proved',
    });
    await expect(readDrainControlEndpoint(directory)).resolves.toEqual(stale);
    const transport = await openDrainControlTransport(
      options(directory, async () => result('replacement')),
    );
    const replaced = await readDrainControlEndpoint(directory);
    expect(replaced.nonce).not.toBe(staleNonce);
    await expect(transport.close()).resolves.toEqual({
      complete: true,
      pending: [],
    });
  });

  it('times out as uncertain without cancelling the dispatched job', async () => {
    const directory = await tempDir();
    const calls: DrainControlRequest[] = [];
    const hold = deferred<CallToolResult>();
    const transport = await openDrainControlTransport(
      options(directory, (request) => {
        calls.push(request);
        return hold.promise;
      }),
    );
    const endpoint = await readDrainControlEndpoint(directory);
    await expect(
      callDrainControlEndpoint(
        endpoint,
        { id: 7, method: 'drain_begin', params: { deadlineMs: 1 } },
        { timeoutMs: 1_000 },
      ),
    ).rejects.toMatchObject({
      name: 'DrainControlTransportError',
      certainty: 'uncertain',
      requestId: 7,
    });
    expect(calls).toHaveLength(1);
    hold.resolve(result('late'));
    await expect(transport.close()).resolves.toEqual({
      complete: true,
      pending: [],
    });
  });

  it('rejects a malformed discovery file', async () => {
    const directory = await tempDir();
    await mkdir(controlDir(directory), { mode: 0o700 });
    await writeFile(recordFile(directory), '{\n', { mode: 0o600 });
    if (process.platform !== 'win32') await chmod(recordFile(directory), 0o600);
    await expect(readDrainControlEndpoint(directory)).rejects.toMatchObject({
      name: 'DrainControlTransportError',
      certainty: 'proved',
    });
  });

  it('rejects a linked discovery record', async () => {
    const directory = await tempDir();
    await mkdir(controlDir(directory), { mode: 0o700 });
    const source = path.join(directory, 'source.json');
    const nonce = 'f'.repeat(32);
    const endpoint = expectedPath(nonce);
    await writeFile(
      source,
      `${JSON.stringify({
        v: 1,
        installationId: 'installation',
        brokerInstance: 'broker',
        nonce,
        endpoint,
        token: 'a'.repeat(64),
      })}\n`,
      { mode: 0o600 },
    );
    await symlink(source, recordFile(directory));
    await expect(readDrainControlEndpoint(directory)).rejects.toMatchObject({
      certainty: 'proved',
    });
  });

  it('reports a throwing dispatcher as an uncertain server failure', async () => {
    const directory = await tempDir();
    const transport = await openDrainControlTransport(
      options(directory, async () => {
        throw new Error('dispatcher failure');
      }),
    );
    const endpoint = await readDrainControlEndpoint(directory);
    await expect(
      callDrainControlEndpoint(
        endpoint,
        { id: 'throw', method: 'drain_status', params: {} },
        { timeoutMs: 30_000 },
      ),
    ).rejects.toMatchObject({
      certainty: 'uncertain',
      requestId: 'throw',
    });
    await transport.close();
  });
});
