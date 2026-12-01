/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

import { workerFixturePath } from './native-fixtures.js';

const packageRoot = path.resolve(
  path.dirname(fileURLToPath(import.meta.url)),
  '..',
  '..',
);
const outputDirectory = path.join(
  packageRoot,
  'dist',
  'native',
  `${process.platform}-${process.arch}`,
);
const provisionScript = path.join(
  packageRoot,
  'scripts',
  'provision-native-io.mjs',
);
const stampPath = path.join(outputDirectory, '.provision-stamp.json');
const inputsRoots = [path.join(packageRoot, 'native-io'), provisionScript];
const INPUT_EXTENSIONS = new Set(['.rs', '.toml', '.lock']);
// The targets scripts/provision-native-io.mjs can build. A Unix bundle is a
// development root only: the loader's qualified-target gate still refuses it.
const PROVISIONED_PLATFORMS: ReadonlySet<string> = new Set([
  'win32',
  'linux',
  'darwin',
]);

function collectInputs(target: string, files: string[]): void {
  const stats = fs.statSync(target);
  if (stats.isFile()) {
    files.push(target);
    return;
  }
  for (const entry of fs.readdirSync(target, { withFileTypes: true })) {
    if (entry.name === 'target') continue;
    const child = path.join(target, entry.name);
    if (entry.isDirectory()) collectInputs(child, files);
    else if (entry.isFile() && INPUT_EXTENSIONS.has(path.extname(entry.name)))
      files.push(child);
  }
}

function inputsHash(): string {
  const collected: string[] = [];
  for (const root of inputsRoots) {
    if (root.endsWith('.mjs')) collected.push(root);
    else collectInputs(root, collected);
  }
  const hash = createHash('sha256');
  for (const file of collected.sort()) {
    hash.update(path.relative(packageRoot, file).replaceAll('\\', '/'));
    hash.update('\0');
    hash.update(fs.readFileSync(file));
    hash.update('\0');
  }
  return hash.digest('hex');
}

function artifactsPresent(): boolean {
  const manifestPath = path.join(outputDirectory, 'native-io.manifest.json');
  if (!fs.existsSync(manifestPath)) return false;
  try {
    const manifest = JSON.parse(fs.readFileSync(manifestPath, 'utf8')) as {
      addon?: { file?: string };
      worker?: { file?: string };
    };
    const addon = manifest.addon?.file;
    const worker = manifest.worker?.file;
    return (
      typeof addon === 'string' &&
      typeof worker === 'string' &&
      fs.existsSync(path.join(outputDirectory, addon)) &&
      fs.existsSync(path.join(outputDirectory, worker)) &&
      fixturePresent()
    );
  } catch {
    return false;
  }
}

function fixturePresent(): boolean {
  try {
    workerFixturePath(path.dirname(outputDirectory));
    return true;
  } catch {
    return false;
  }
}

function readStamp(): string | null {
  try {
    const stamp = JSON.parse(fs.readFileSync(stampPath, 'utf8')) as {
      inputsHash?: unknown;
    };
    return typeof stamp.inputsHash === 'string' ? stamp.inputsHash : null;
  } catch {
    return null;
  }
}

export default function setup(): void {
  if (!PROVISIONED_PLATFORMS.has(process.platform)) return;
  const expected = inputsHash();
  if (artifactsPresent() && readStamp() === expected) {
    process.stdout.write(
      `native-root: reusing provisioned artifacts in ${outputDirectory}\n`,
    );
    return;
  }
  process.stdout.write(
    `native-root: provisioning ${process.platform}-${process.arch}\n`,
  );
  try {
    execFileSync(process.execPath, [provisionScript, '--test-fixtures'], {
      cwd: packageRoot,
      stdio: 'inherit',
      env: { ...process.env },
    });
  } catch (error) {
    throw new Error(
      `native-root: provisioning failed; the native suites cannot run without NATIVE_IO_DEVELOPMENT_ROOT. Run "node scripts/provision-native-io.mjs --test-fixtures" and fix its error. Cause: ${
        error instanceof Error ? error.message : String(error)
      }`,
    );
  }
  if (!artifactsPresent()) {
    throw new Error(
      `native-root: provisioning reported success but ${outputDirectory} is missing the manifest, addon, worker or test fixture.`,
    );
  }
  fs.writeFileSync(
    stampPath,
    `${JSON.stringify({ inputsHash: expected, at: new Date().toISOString() }, null, 2)}\n`,
  );
}
