/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

import {
  mkdtemp,
  mkdir,
  readFile,
  rename,
  rm,
  symlink,
  writeFile,
} from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, describe, expect, it } from 'vitest';

import {
  ManagedPathError,
  openManagedRoot,
  removeManagedFile,
  verifyManagedDirectory,
} from './paths.js';

const directories: string[] = [];

afterEach(async () => {
  for (const directory of directories.splice(0)) {
    await rm(directory, { recursive: true, force: true }).catch(
      () => undefined,
    );
  }
});

async function scratch(): Promise<string> {
  const directory = await mkdtemp(join(tmpdir(), 'node-repl-paths-'));
  directories.push(directory);
  return directory;
}

describe('verified managed deletion (D8)', () => {
  it('removes a direct managed child and reports an absent one', async () => {
    const root = openManagedRoot(await scratch());
    const file = join(root.directory, `${'a'.repeat(32)}.bin`);
    await writeFile(file, 'data');
    expect(await removeManagedFile(root, file)).toBe('removed');
    expect(await removeManagedFile(root, file)).toBe('absent');
  });

  it('refuses a path outside or below the managed directory', async () => {
    const base = await scratch();
    const root = openManagedRoot(base);
    const outside = join(base, 'outside.bin');
    await writeFile(outside, 'keep');
    await expect(removeManagedFile(root, outside)).rejects.toBeInstanceOf(
      ManagedPathError,
    );
    await mkdir(join(root.directory, 'nested'));
    const nested = join(root.directory, 'nested', 'x.bin');
    await writeFile(nested, 'keep');
    await expect(removeManagedFile(root, nested)).rejects.toBeInstanceOf(
      ManagedPathError,
    );
    expect(await readFile(outside, 'utf8')).toBe('keep');
    expect(await readFile(nested, 'utf8')).toBe('keep');
  });

  it('refuses when the managed directory was swapped for a junction', async () => {
    const root = openManagedRoot(await scratch());
    const decoyDirectory = await scratch();
    const name = `${'b'.repeat(32)}.bin`;
    await writeFile(join(decoyDirectory, name), 'decoy');
    const moved = `${root.directory}.moved`;
    await rename(root.directory, moved);
    await symlink(decoyDirectory, root.directory, 'junction');
    try {
      expect(() => verifyManagedDirectory(root)).toThrow(ManagedPathError);
      await expect(
        removeManagedFile(root, join(root.directory, name)),
      ).rejects.toBeInstanceOf(ManagedPathError);
      expect(await readFile(join(decoyDirectory, name), 'utf8')).toBe('decoy');
    } finally {
      await rm(root.directory);
      await rename(moved, root.directory);
    }
    expect(() => verifyManagedDirectory(root)).not.toThrow();
  });

  it('refuses when the managed directory was replaced by a different real directory', async () => {
    const root = openManagedRoot(await scratch());
    const name = `${'c'.repeat(32)}.bin`;
    const moved = `${root.directory}.moved`;
    await rename(root.directory, moved);
    await mkdir(root.directory);
    await writeFile(join(root.directory, name), 'replacement');
    await expect(
      removeManagedFile(root, join(root.directory, name)),
    ).rejects.toBeInstanceOf(ManagedPathError);
    expect(await readFile(join(root.directory, name), 'utf8')).toBe(
      'replacement',
    );
  });

  it('unlinks a data symlink as a link and keeps its target', async () => {
    const root = openManagedRoot(await scratch());
    const victim = join(await scratch(), 'victim.bin');
    await writeFile(victim, 'victim');
    const link = join(root.directory, `${'d'.repeat(32)}.bin`);
    await symlink(victim, link, 'file');
    expect(await removeManagedFile(root, link)).toBe('removed');
    expect(await readFile(victim, 'utf8')).toBe('victim');
  });
});
