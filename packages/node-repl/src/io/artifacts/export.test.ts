import { createHash } from 'node:crypto';
import { link, mkdtemp, readFile, rm, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { afterEach, describe, expect, it, vi } from 'vitest';

const closeFault = vi.hoisted(() => ({ enabled: false, remaining: 0 }));
vi.mock('node:fs/promises', async (importOriginal) => {
  const actual = await importOriginal<typeof import('node:fs/promises')>();
  return {
    ...actual,
    open: async (...args: Parameters<typeof actual.open>) => {
      const handle = await actual.open(...args);
      if (closeFault.enabled) {
        const close = handle.close.bind(handle);
        handle.close = async () => {
          if (closeFault.remaining > 0) {
            closeFault.remaining -= 1;
            throw new Error('injected owned export close failure');
          }
          await close();
        };
      }
      return handle;
    },
  };
});

import { exportManaged } from './export.js';

const directories: string[] = [];
const pendingClose: Array<() => Promise<void>> = [];
const retainClose = (close: () => Promise<void>): void => {
  pendingClose.push(close);
};

afterEach(async () => {
  closeFault.enabled = false;
  closeFault.remaining = 0;
  for (const close of pendingClose.splice(0)) await close();
  for (const directory of directories.splice(0)) {
    await rm(directory, { recursive: true, force: true }).catch(
      () => undefined,
    );
  }
});

async function directory(): Promise<string> {
  const path = await mkdtemp(join(tmpdir(), 'node-repl-export-'));
  directories.push(path);
  return path;
}

describe('artifact export', () => {
  it('retains both real file handles after failed close and retires them on retry', async () => {
    const base = await directory();
    const source = join(base, 'source.bin');
    const destination = join(base, 'destination.bin');
    await writeFile(source, 'retained');
    closeFault.enabled = true;
    closeFault.remaining = 2;
    const outcome = await exportManaged({
      source,
      destination,
      overwrite: false,
      digestRequested: false,
      expectedDigest: null,
      retainClose,
    });
    expect(outcome).toMatchObject({
      ok: false,
      error: { partialOutput: { retainedBytes: 8 } },
    });
    expect(pendingClose).toHaveLength(1);
    await pendingClose.pop()!();
    expect(await readFile(destination, 'utf8')).toBe('retained');
  });

  it('reports the accepted prefix after a failure inside one chunk', async () => {
    const base = await directory();
    const source = join(base, 'source.bin');
    const destination = join(base, 'destination.bin');
    await writeFile(source, Buffer.from('abcdef'), 'utf8');

    const outcome = await exportManaged({
      retainClose,
      source,
      destination,
      overwrite: true,
      digestRequested: true,
      expectedDigest: null,
      writeChunkLimit: 1,
      afterPartialWrite: (index) => {
        if (index === 2) {
          throw new Error('injected write failure');
        }
      },
    });

    expect(outcome.ok).toBe(false);
    if (!outcome.ok) {
      expect(outcome.error.partialOutput?.retainedBytes).toBe(3);
      expect(outcome.error.certainty).toBe('uncertain');
    }
    expect((await stat(destination)).size).toBe(3);
    expect(await readFile(source, 'utf8')).toBe('abcdef');
  });

  it('refuses a hardlink alias of the source instead of truncating it', async () => {
    const base = await directory();
    const source = join(base, 'source.bin');
    await writeFile(source, Buffer.from('artifact'), 'utf8');
    const alias = join(base, 'alias.bin');
    try {
      await link(source, alias);
    } catch {
      return;
    }
    const outcome = await exportManaged({
      retainClose,
      source,
      destination: alias,
      overwrite: true,
      digestRequested: false,
      expectedDigest: null,
    });
    expect(outcome.ok).toBe(false);
    if (!outcome.ok) {
      expect(outcome.error.code).toBe('ARGUMENT_INVALID');
    }
    expect(await readFile(source, 'utf8')).toBe('artifact');
    expect(await readFile(alias, 'utf8')).toBe('artifact');
  });

  it('copies the full prefix and verifies a matching digest', async () => {
    const base = await directory();
    const source = join(base, 'source.bin');
    const destination = join(base, 'destination.bin');
    await writeFile(source, Buffer.from('abcdef'), 'utf8');
    const outcome = await exportManaged({
      retainClose,
      source,
      destination,
      overwrite: false,
      digestRequested: true,
      expectedDigest: null,
    });
    expect(outcome.ok).toBe(true);
    if (outcome.ok) {
      expect(outcome.bytes).toBe(6);
      expect(outcome.digest?.hex).toBe(
        createHash('sha-256').update(Buffer.from('abcdef')).digest('hex'),
      );
    }
    expect(await readFile(destination, 'utf8')).toBe('abcdef');
  });
});
