/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

import { createHash } from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const packageRoot = path.resolve(
  path.dirname(fileURLToPath(import.meta.url)),
  '..',
  '..',
);

/**
 * The native root the test runner provisioned: `NATIVE_IO_DEVELOPMENT_ROOT`
 * when set, otherwise the package `dist/native`.
 */
export function nativeDevelopmentRoot(): string {
  const declared = process.env['NATIVE_IO_DEVELOPMENT_ROOT'];
  return declared !== undefined && declared !== ''
    ? declared
    : path.join(packageRoot, 'dist', 'native');
}

/**
 * Absolute path of the worker fixture that provisioning published as a separate
 * test program (`scripts/provision-native-io.mjs --test-fixtures`, which the
 * vitest global setup runs). It is read from the fixtures manifest on every
 * call, so a concurrent re-provision is seen whole, and its digest is checked.
 * Throws with the fix when the fixture is missing or does not match.
 */
export function workerFixturePath(
  root: string = nativeDevelopmentRoot(),
): string {
  const directory = path.join(
    root,
    `${process.platform}-${process.arch}`,
    'fixtures',
  );
  const manifestPath = path.join(directory, 'fixtures.manifest.json');
  const hint =
    'Run "node scripts/provision-native-io.mjs --test-fixtures" (the vitest global setup does this).';
  let manifest: { workerFixture?: { file?: unknown; sha256?: unknown } };
  try {
    manifest = JSON.parse(
      fs.readFileSync(manifestPath, 'utf8'),
    ) as typeof manifest;
  } catch (error) {
    throw new Error(
      `no worker fixture manifest at ${manifestPath}: ${
        error instanceof Error ? error.message : String(error)
      }. ${hint}`,
    );
  }
  const file = manifest.workerFixture?.file;
  const digest = manifest.workerFixture?.sha256;
  if (
    typeof file !== 'string' ||
    typeof digest !== 'string' ||
    path.basename(file) !== file
  ) {
    throw new Error(
      `malformed worker fixture manifest at ${manifestPath}. ${hint}`,
    );
  }
  const fixturePath = path.join(directory, file);
  const actual = fs.existsSync(fixturePath)
    ? createHash('sha256').update(fs.readFileSync(fixturePath)).digest('hex')
    : null;
  if (actual !== digest) {
    throw new Error(
      `worker fixture ${fixturePath} is ${actual === null ? 'missing' : 'not the published bytes'}. ${hint}`,
    );
  }
  return fixturePath;
}
