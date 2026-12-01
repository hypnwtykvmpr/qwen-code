/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { afterEach, describe, expect, it } from 'vitest';

import { loadOwnershipBootstrap } from './native-ownership.js';
import { protectStateRoot } from './state-root-protection.js';

const roots: string[] = [];

function makeRoot(): string {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'state-root-'));
  roots.push(root);
  return root;
}

afterEach(() => {
  while (roots.length > 0) {
    const root = roots.pop();
    if (root !== undefined) fs.rmSync(root, { recursive: true, force: true });
  }
});

function loadTestBootstrap() {
  const declared = process.env['NATIVE_IO_DEVELOPMENT_ROOT'];
  return loadOwnershipBootstrap(
    declared === undefined ? {} : { root: declared },
  );
}

describe('protectStateRoot', () => {
  it('protects a same-owner tree in place and stays idempotent', () => {
    const root = makeRoot();
    fs.mkdirSync(path.join(root, 'child'));
    fs.writeFileSync(path.join(root, 'child', 'data.txt'), 'payload');
    protectStateRoot(root);
    protectStateRoot(root);
    expect(fs.readFileSync(path.join(root, 'child', 'data.txt'), 'utf8')).toBe(
      'payload',
    );
    if (process.platform !== 'win32') {
      expect(fs.statSync(root).mode & 0o777).toBe(0o700);
    }
  });

  it('creates a missing root with private ownership', () => {
    const base = makeRoot();
    const missing = path.join(base, 'created');
    protectStateRoot(missing);
    expect(fs.statSync(missing).isDirectory()).toBe(true);
  });
});

if (process.platform !== 'win32') {
  describe('protectStateRoot posix policy', () => {
    it('refuses a root path that is itself a link to a real directory', () => {
      // POSIX protection secures the root itself: same-owner, 0700, and never
      // a link. Inside the owner-only root only the owner can make links, so
      // the tree needs no scan — the boundary is the root.
      const base = makeRoot();
      const real = path.join(base, 'real-root');
      fs.mkdirSync(real);
      const link = path.join(base, 'linked-root');
      fs.symlinkSync(real, link, 'dir');
      expect(() => protectStateRoot(link)).toThrow(
        /protect|link|private|locked/i,
      );
    });
  });
}

if (process.platform === 'win32') {
  describe('protectStateRoot win32 native policy', () => {
    it('refuses a tree containing a link rather than trusting it', () => {
      const root = makeRoot();
      fs.writeFileSync(path.join(root, 'real.txt'), 'x');
      const link = path.join(root, 'link');
      fs.symlinkSync(path.join(root, 'real.txt'), link, 'junction');
      expect(() => protectStateRoot(root)).toThrow(/protect|link|reparse/i);
    });

    it('exposes secureDirectory through the provisioned bootstrap', () => {
      const loaded = loadTestBootstrap();
      if (!loaded.available) {
        // A development host without the native bundle cannot evaluate the
        // policy; absence is a capability fact, not a test skip.
        expect(loaded.available).toBe(true);
        return;
      }
      expect(typeof loaded.bootstrap.secureDirectory).toBe('function');
      expect(typeof loaded.bootstrap.verifyPrivatePath).toBe('function');
    });

    it('normalizes an inherited loose child DACL to the protected root policy', () => {
      const loaded = loadTestBootstrap();
      if (!loaded.available || loaded.bootstrap.secureDirectory === undefined) {
        expect(loaded.available).toBe(true);
        return;
      }
      const root = makeRoot();
      const child = path.join(root, 'loose');
      fs.mkdirSync(child);
      fs.writeFileSync(path.join(child, 'data.txt'), 'payload');
      const result = loaded.bootstrap.secureDirectory(root);
      expect(result).toMatchObject({ ok: true });
      const verify = loaded.bootstrap.verifyPrivatePath;
      expect(verify?.(root)).toMatchObject({ ok: true });
      expect(verify?.(child)).toMatchObject({ ok: true });
      expect(verify?.(path.join(child, 'data.txt'))).toMatchObject({
        ok: true,
      });
    });

    it('refuses a foreign-writer grant on a child after protection', () => {
      const loaded = loadTestBootstrap();
      if (!loaded.available || loaded.bootstrap.secureDirectory === undefined) {
        expect(loaded.available).toBe(true);
        return;
      }
      const root = makeRoot();
      fs.writeFileSync(path.join(root, 'data.txt'), 'payload');
      expect(loaded.bootstrap.secureDirectory(root)).toMatchObject({
        ok: true,
      });
      // Everyone-grant on the child file must be refused by verification.
      const file = path.join(root, 'data.txt');
      try {
        execFileSync('icacls', [file, '/grant', 'Everyone:(W)'], {
          stdio: 'pipe',
        });
      } catch {
        // icacls unavailable or refused: the verification cannot be exercised
        // on this host, so the assertion cannot run meaningfully.
        return;
      }
      expect(loaded.bootstrap.verifyPrivatePath?.(file)).toMatchObject({
        ok: false,
      });
      execFileSync('icacls', [file, '/remove:d', 'Everyone'], {
        stdio: 'pipe',
      });
      execFileSync('icacls', [file, '/reset'], { stdio: 'pipe' });
    });
  });
}
