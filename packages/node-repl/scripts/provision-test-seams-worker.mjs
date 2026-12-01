#!/usr/bin/env node
/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Stages a `test-seams` copy of the worker and its addon beside a copy of the
 * provisioned product bundle, so the BYT-10.1, BYT-11.1 and PRC-07.1 seams can
 * be observed end to end.
 *
 * The product artifacts in `dist/native` are read only. Everything this script
 * writes lives under `--parent`, which also holds the sibling `runtime`
 * directory the loader resolves for runtime asset verification.
 *
 * Both binaries are rebuilt with the feature: the worker carries the allocator
 * and stdin seeds, and the addon carries the shared monotonic offset, because
 * the broker's `clock()` and the worker's clock must move together. The
 * product build passes no feature, so neither carries the seam.
 */

import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import {
  copyFileSync,
  cpSync,
  existsSync,
  mkdirSync,
  readFileSync,
  writeFileSync,
} from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const here = path.dirname(fileURLToPath(import.meta.url));
const packageRoot = path.resolve(here, '..');
const nativeRoot = path.join(packageRoot, 'native-io');

const parentIndex = process.argv.indexOf('--parent');
const parentArg = parentIndex < 0 ? undefined : process.argv[parentIndex + 1];
if (parentArg === undefined) {
  console.error('usage: provision-test-seams-worker.mjs --parent <directory>');
  process.exit(2);
}

const parent = path.resolve(parentArg);
const target = `${process.platform}-${process.arch}`;
const product = path.join(packageRoot, 'dist', 'native', target);
const productManifest = path.join(product, 'native-io.manifest.json');
if (!existsSync(productManifest)) {
  console.error(
    `provision-test-seams-worker: no provisioned bundle at ${product}`,
  );
  process.exit(1);
}

const artifacts = {
  'win32-x64': {
    addon: 'ownership_bootstrap.dll',
    worker: 'node-repl-io-worker.exe',
  },
  'win32-arm64': {
    addon: 'ownership_bootstrap.dll',
    worker: 'node-repl-io-worker.exe',
  },
  'linux-x64': {
    addon: 'libownership_bootstrap.so',
    worker: 'node-repl-io-worker',
  },
  'linux-arm64': {
    addon: 'libownership_bootstrap.so',
    worker: 'node-repl-io-worker',
  },
  'darwin-x64': {
    addon: 'libownership_bootstrap.dylib',
    worker: 'node-repl-io-worker',
  },
  'darwin-arm64': {
    addon: 'libownership_bootstrap.dylib',
    worker: 'node-repl-io-worker',
  },
}[target];
if (artifacts === undefined) {
  console.error(`provision-test-seams-worker: no artifact map for ${target}`);
  process.exit(1);
}

// The loader resolves runtime assets at `<parent>/../runtime`, exactly as
// `dist/native/<target>` resolves `dist/runtime`, so the staged tree mirrors
// that layout and this script must never place runtime inside the target dir.
const runtimeTarget = path.resolve(parent, '..', 'runtime');
mkdirSync(parent, { recursive: true });
const staged = path.join(parent, target);
cpSync(product, staged, { recursive: true });
const runtimeSource = path.join(packageRoot, 'dist', 'runtime');
if (existsSync(runtimeSource)) {
  mkdirSync(runtimeTarget, { recursive: true });
  cpSync(runtimeSource, runtimeTarget, { recursive: true });
}

const targetDir = path.join(parent, 'cargo-target');
execFileSync(
  process.env.CARGO ?? 'cargo',
  [
    'build',
    '--release',
    '--offline',
    '--locked',
    '-p',
    'node-repl-ownership-bootstrap',
    '-p',
    'node-repl-ownership-worker',
    '--features',
    'node-repl-ownership-bootstrap/test-seams,node-repl-ownership-worker/test-seams',
    '--target-dir',
    targetDir,
  ],
  { cwd: nativeRoot, stdio: 'inherit', env: { ...process.env } },
);

const builtAddon = path.join(targetDir, 'release', artifacts.addon);
const builtWorker = path.join(targetDir, 'release', artifacts.worker);
for (const built of [builtAddon, builtWorker]) {
  if (!existsSync(built)) {
    console.error(`provision-test-seams-worker: no binary at ${built}`);
    process.exit(1);
  }
}

const manifestPath = path.join(staged, 'native-io.manifest.json');
const manifest = JSON.parse(readFileSync(manifestPath, 'utf8'));
const addonName = manifest.addon?.file;
const workerName = manifest.worker?.file;
if (typeof addonName !== 'string' || typeof workerName !== 'string') {
  console.error(
    `provision-test-seams-worker: ${manifestPath} has no addon or worker file`,
  );
  process.exit(1);
}

const addonPath = path.join(staged, addonName);
const workerPath = path.join(staged, workerName);
copyFileSync(builtAddon, addonPath);
copyFileSync(builtWorker, workerPath);
manifest.addon.sha256 = createHash('sha256')
  .update(readFileSync(addonPath))
  .digest('hex');
manifest.worker.sha256 = createHash('sha256')
  .update(readFileSync(workerPath))
  .digest('hex');
writeFileSync(manifestPath, `${JSON.stringify(manifest, null, 2)}\n`);

process.stdout.write(
  `${JSON.stringify({
    parent,
    staged,
    addon: addonName,
    addonSha256: manifest.addon.sha256,
    worker: workerName,
    workerSha256: manifest.worker.sha256,
  })}\n`,
);
