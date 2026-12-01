/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

import { createHash } from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { afterEach, expect, it, vi } from 'vitest';

import { nativeDevelopmentRoot, workerFixturePath } from './native-fixtures.js';

const roots: string[] = [];

afterEach(() => {
  vi.unstubAllEnvs();
  for (const root of roots.splice(0)) {
    fs.rmSync(root, { recursive: true, force: true });
  }
});

function publishedRoot(bytes: string, recorded = bytes): string {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'native-fixtures-'));
  roots.push(root);
  const directory = path.join(
    root,
    `${process.platform}-${process.arch}`,
    'fixtures',
  );
  fs.mkdirSync(directory, { recursive: true });
  const file = 'node-repl-io-worker-fixture-0123456789abcdef';
  fs.writeFileSync(path.join(directory, file), bytes);
  fs.writeFileSync(
    path.join(directory, 'fixtures.manifest.json'),
    JSON.stringify({
      workerFixture: {
        file,
        sha256: createHash('sha256').update(recorded).digest('hex'),
      },
    }),
  );
  return root;
}

it('returns the published fixture of the declared development root', () => {
  const root = publishedRoot('fixture');
  vi.stubEnv('NATIVE_IO_DEVELOPMENT_ROOT', root);
  expect(nativeDevelopmentRoot()).toBe(root);
  const fixture = workerFixturePath();
  expect(path.dirname(fixture)).toBe(
    path.join(root, `${process.platform}-${process.arch}`, 'fixtures'),
  );
  expect(fs.readFileSync(fixture, 'utf8')).toBe('fixture');
});

it('refuses a fixture whose bytes are not the published digest', () => {
  const root = publishedRoot('changed', 'fixture');
  expect(() => workerFixturePath(root)).toThrow(/not the published bytes/);
});

it('names the provisioning fix when no fixture was published', () => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'native-fixtures-'));
  roots.push(root);
  expect(() => workerFixturePath(root)).toThrow(/--test-fixtures/);
});
