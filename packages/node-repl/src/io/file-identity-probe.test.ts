/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */
import { mkdtempSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { afterEach, expect, it } from 'vitest';
import {
  assertConsistentFileIdentity,
  FileIdentityProbeError,
  type FileIdentityProbeIo,
} from './file-identity-probe.js';

const roots: string[] = [];

afterEach(() => {
  for (const root of roots.splice(0))
    rmSync(root, { recursive: true, force: true });
});

function scratch(): string {
  const root = mkdtempSync(path.join(tmpdir(), 'identity-probe-test-'));
  roots.push(root);
  return root;
}

it('accepts the running Node.js and leaves nothing behind', async () => {
  const directory = scratch();
  await assertConsistentFileIdentity({ directory });
  expect(readdirSync(directory)).toEqual([]);
});

it('refuses a runtime whose path identity disagrees with its handle identity', async () => {
  const directory = scratch();
  const io: FileIdentityProbeIo = {
    handleIdentity: async () => ({ dev: 1073803648, ino: 42 }),
    pathIdentity: async () => ({ dev: 0, ino: 42 }),
  };
  const failure = assertConsistentFileIdentity({
    directory,
    io,
    nodeVersion: 'v22.15.0',
  });
  await expect(failure).rejects.toBeInstanceOf(FileIdentityProbeError);
  await expect(failure).rejects.toThrow(
    /Node\.js v22\.15\.0 .*\(dev 1073803648, ino 42\).*\(dev 0, ino 42\).*Node\.js 26 or newer/,
  );
  expect(readdirSync(directory)).toEqual([]);
});

it('refuses a runtime whose inode numbers disagree', async () => {
  const io: FileIdentityProbeIo = {
    handleIdentity: async () => ({ dev: 7, ino: 1 }),
    pathIdentity: async () => ({ dev: 7, ino: 2 }),
  };
  await expect(
    assertConsistentFileIdentity({ directory: scratch(), io }),
  ).rejects.toBeInstanceOf(FileIdentityProbeError);
});
