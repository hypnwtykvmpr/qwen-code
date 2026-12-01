/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

import { mkdtemp, rm, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';

import { afterEach, describe, expect, it, vi } from 'vitest';

/**
 * Close and body failures are injected through the real `open`. Every other
 * filesystem call still reaches the host, so these tests exercise the production
 * handle path and only substitute the two failing methods.
 */
const injected = vi.hoisted(() => ({
  close: null as Error | null,
  write: null as Error | null,
}));

vi.mock('node:fs/promises', async (importOriginal) => {
  const original = await importOriginal<typeof import('node:fs/promises')>();
  return {
    ...original,
    open: async (...args: Parameters<typeof original.open>) => {
      const handle = await original.open(...args);
      return new Proxy(handle, {
        get(target, property, receiver) {
          if (property === 'close' && injected.close !== null) {
            const failure = injected.close;
            return async () => {
              throw failure;
            };
          }
          if (property === 'writeFile' && injected.write !== null) {
            const failure = injected.write;
            return async () => {
              throw failure;
            };
          }
          const value = Reflect.get(target, property, receiver);
          return typeof value === 'function' ? value.bind(target) : value;
        },
      }) as Awaited<ReturnType<typeof original.open>>;
    },
  };
});

import {
  MANIFEST_MAX_BYTES,
  ManifestError,
  parseManifest,
  readManifestFile,
  writeManifestAtomic,
} from './manifest.js';

const ID = '0123456789abcdef0123456789abcdef';
let directories: string[] = [];

async function directory(): Promise<string> {
  const created = await mkdtemp(path.join(tmpdir(), 'manifest-test-'));
  directories.push(created);
  return created;
}

function manifest(
  overrides: Record<string, unknown> = {},
): Record<string, unknown> {
  return {
    schemaVersion: 1,
    artifactId: ID,
    installationId: 'installation',
    hostId: 'host',
    producer: {
      brokerInstance: 'broker',
      workerIncarnation: 'worker',
      backend: 'node-reference',
      version: '0.0.0',
    },
    origin: {
      requestId: 'r1.1.0123456789abcdef0123456789abcdef',
      owner: {
        hostId: 'host',
        brokerInstance: 'broker',
        sessionId: 'session',
        generation: 1,
      },
      workerIncarnation: 'worker',
      streamNumber: 1,
      direction: 'out',
      kind: 'operation',
      operationId: 'operation',
      name: 'stdout',
    },
    byteRange: { start: 0, end: 8 },
    state: 'complete',
    digest: { algorithm: 'sha-256', hex: 'a'.repeat(64) },
    mediaType: 'application/octet-stream',
    createdAt: new Date().toISOString(),
    operationTerminalAt: null,
    finalizedAt: 1,
    reconciledAt: null,
    retentionDeadline: 10,
    expiresAt: new Date(Date.now() + 60_000).toISOString(),
    releasedAt: null,
    cleanup: { scope: 'job', complete: true },
    data: { file: `${ID}.bin`, reservedBytes: 8 },
    partialFile: null,
    ...overrides,
  };
}

afterEach(async () => {
  for (const entry of directories) {
    await rm(entry, { recursive: true, force: true });
  }
  directories = [];
  injected.close = null;
  injected.write = null;
});

describe('manifest parsing', () => {
  it('accepts a canonical manifest', () => {
    expect(parseManifest(manifest()).artifactId).toBe(ID);
  });

  it('rejects a data locator that is not the artifact-owned basename', () => {
    for (const file of ['../../escape.bin', `${ID}.partial`, 'other.bin']) {
      expect(() =>
        parseManifest(manifest({ data: { file, reservedBytes: 8 } })),
      ).toThrow(ManifestError);
    }
  });

  it('rejects a foreign partial locator but accepts the owned one', () => {
    expect(() =>
      parseManifest(manifest({ partialFile: '../escape.partial' })),
    ).toThrow(ManifestError);
    expect(
      parseManifest(manifest({ partialFile: `${ID}.partial` })).partialFile,
    ).toBe(`${ID}.partial`);
  });

  it('rejects a non-canonical artifact id', () => {
    expect(() =>
      parseManifest(
        manifest({
          artifactId: 'NOT-A-HASH',
          data: { file: 'NOT-A-HASH.bin', reservedBytes: 8 },
        }),
      ),
    ).toThrow(ManifestError);
  });

  it('rejects a digest that is not 64 lowercase hex characters', () => {
    for (const hex of ['abc', 'A'.repeat(64), 'g'.repeat(64)]) {
      expect(() =>
        parseManifest(manifest({ digest: { algorithm: 'sha-256', hex } })),
      ).toThrow(ManifestError);
    }
  });

  it('rejects a byte range beyond the reserved bytes', () => {
    expect(() =>
      parseManifest(
        manifest({
          byteRange: { start: 0, end: 9 },
          data: { file: `${ID}.bin`, reservedBytes: 8 },
        }),
      ),
    ).toThrow(ManifestError);
  });
});

describe('manifest file reading', () => {
  it('round-trips through the atomic writer', async () => {
    const root = await directory();
    const file = path.join(root, 'artifact.manifest.json');
    await writeManifestAtomic(file, parseManifest(manifest()), () => {});
    const read = await readManifestFile(file, () => {});
    expect(read.artifactId).toBe(ID);
  });

  it('rejects an oversized file without reading it whole', async () => {
    const root = await directory();
    const file = path.join(root, 'artifact.manifest.json');
    await writeFile(file, 'x'.repeat(MANIFEST_MAX_BYTES + 1));
    await expect(readManifestFile(file, () => {})).rejects.toMatchObject({
      reason: 'oversized',
    });
  });

  it('rejects trailing bytes after a valid prefix', async () => {
    const root = await directory();
    const file = path.join(root, 'artifact.manifest.json');
    await writeFile(file, `${JSON.stringify(manifest())}trailing`);
    await expect(readManifestFile(file, () => {})).rejects.toMatchObject({
      reason: 'corrupt',
    });
  });

  it('does not invoke the retention seam on a successful close', async () => {
    const root = await directory();
    const file = path.join(root, 'artifact.manifest.json');
    await writeFile(file, JSON.stringify(manifest()));
    let retained = 0;
    await readManifestFile(file, () => {
      retained += 1;
    });
    expect(retained).toBe(0);
  });

  it('rejects a replaced file containing invalid JSON', async () => {
    const root = await directory();
    const file = path.join(root, 'artifact.manifest.json');
    await writeFile(file, '{not json');
    await expect(readManifestFile(file, () => {})).rejects.toMatchObject({
      reason: 'corrupt',
    });
  });

  it('rejects a directory in place of the manifest file', async () => {
    const root = await directory();
    const file = path.join(root, 'artifact.manifest.json');
    await writeFile(file, JSON.stringify(manifest()));
    await rm(file);
    const { mkdir } = await import('node:fs/promises');
    await mkdir(file);
    await expect(readManifestFile(file, () => {})).rejects.toMatchObject({
      reason: 'corrupt',
    });
  });

  it('reports a missing file distinctly', async () => {
    const root = await directory();
    await expect(
      readManifestFile(path.join(root, 'missing.manifest.json'), () => {}),
    ).rejects.toMatchObject({ reason: 'missing' });
  });

  it('keeps a corrupt-read error when the close also fails', async () => {
    const root = await directory();
    const file = path.join(root, 'artifact.manifest.json');
    await writeFile(file, '{not json');
    injected.close = new Error('close failed');
    let retained = 0;
    let retry: (() => Promise<void>) | null = null;
    await expect(
      readManifestFile(file, (close) => {
        retained += 1;
        retry = close;
      }),
    ).rejects.toMatchObject({ reason: 'corrupt' });
    expect(retained).toBe(1);
    injected.close = null;
    const closeRetained: unknown = retry;
    if (typeof closeRetained !== 'function')
      throw new Error('no retained close');
    await closeRetained();
  });

  it('reports a close failure when the read succeeded', async () => {
    const root = await directory();
    const file = path.join(root, 'artifact.manifest.json');
    await writeFile(file, JSON.stringify(manifest()));
    injected.close = new Error('close failed');
    let retained = 0;
    let retry: (() => Promise<void>) | null = null;
    await expect(
      readManifestFile(file, (close) => {
        retained += 1;
        retry = close;
      }),
    ).rejects.toThrow('close failed');
    expect(retained).toBe(1);
    injected.close = null;
    const closeRetained: unknown = retry;
    if (typeof closeRetained !== 'function')
      throw new Error('no retained close');
    await closeRetained();
  });
});

describe('manifest file writing', () => {
  it('keeps a body error when the close also fails and never renames', async () => {
    const root = await directory();
    const file = path.join(root, 'artifact.manifest.json');
    injected.write = new Error('write failed');
    injected.close = new Error('close failed');
    let retained = 0;
    let retry: (() => Promise<void>) | null = null;
    await expect(
      writeManifestAtomic(file, parseManifest(manifest()), (close) => {
        retained += 1;
        retry = close;
      }),
    ).rejects.toThrow('write failed');
    expect(retained).toBe(1);
    injected.close = null;
    const closeRetained: unknown = retry;
    if (typeof closeRetained !== 'function')
      throw new Error('no retained close');
    await closeRetained();
    await expect(stat(file)).rejects.toBeTruthy();
  });

  it('reports a close failure after a clean body and never renames', async () => {
    const root = await directory();
    const file = path.join(root, 'artifact.manifest.json');
    injected.close = new Error('close failed');
    let retained = 0;
    let retry: (() => Promise<void>) | null = null;
    await expect(
      writeManifestAtomic(file, parseManifest(manifest()), (close) => {
        retained += 1;
        retry = close;
      }),
    ).rejects.toThrow('close failed');
    expect(retained).toBe(1);
    injected.close = null;
    const closeRetained: unknown = retry;
    if (typeof closeRetained !== 'function')
      throw new Error('no retained close');
    await closeRetained();
    await expect(stat(file)).rejects.toBeTruthy();
  });
});
