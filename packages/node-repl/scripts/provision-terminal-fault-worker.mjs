#!/usr/bin/env node
/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Stages a second, feature-enabled worker beside a copy of the provisioned
 * product bundle so the console refusal paths can be observed end to end.
 *
 * The product artifacts in `dist/native` are read only. Everything this script
 * writes lives under `--parent`, which also holds the sibling `runtime`
 * directory the loader resolves for runtime asset verification.
 *
 *   <parent>/<platform>-<arch>/ownership.node
 *   <parent>/<platform>-<arch>/native-io.manifest.json
 *   <parent>/<platform>-<arch>/<worker executable>   (feature enabled)
 *   <parent>/runtime/*
 *   <parent>/cargo-target/**                          (build output)
 *
 * It never runs without the feature: the whole point is a worker the product
 * build does not contain.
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
  console.error(
    'usage: provision-terminal-fault-worker.mjs --parent <directory>',
  );
  process.exit(2);
}
if (process.platform !== 'win32') {
  console.error(
    'provision-terminal-fault-worker: the refusal seam is win32 only',
  );
  process.exit(1);
}

const parent = path.resolve(parentArg);
const target = `${process.platform}-${process.arch}`;
const product = path.join(packageRoot, 'dist', 'native', target);
const productManifest = path.join(product, 'native-io.manifest.json');
if (!existsSync(productManifest)) {
  console.error(
    `provision-terminal-fault-worker: no provisioned bundle at ${product}`,
  );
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
    'node-repl-ownership-worker',
    '--features',
    'terminal-fault-injection',
    '--target-dir',
    targetDir,
  ],
  { cwd: nativeRoot, stdio: 'inherit', env: { ...process.env } },
);

const built = path.join(targetDir, 'release', 'node-repl-io-worker.exe');
if (!existsSync(built)) {
  console.error(`provision-terminal-fault-worker: no worker at ${built}`);
  process.exit(1);
}

const manifestPath = path.join(staged, 'native-io.manifest.json');
const manifest = JSON.parse(readFileSync(manifestPath, 'utf8'));
const workerName = manifest.worker?.file;
if (typeof workerName !== 'string') {
  console.error(
    `provision-terminal-fault-worker: ${manifestPath} has no worker file`,
  );
  process.exit(1);
}
const workerPath = path.join(staged, workerName);
copyFileSync(built, workerPath);
manifest.worker.sha256 = createHash('sha256')
  .update(readFileSync(workerPath))
  .digest('hex');
writeFileSync(manifestPath, `${JSON.stringify(manifest, null, 2)}\n`);

process.stdout.write(
  `${JSON.stringify(
    { parent, staged, worker: workerName, sha256: manifest.worker.sha256 },
    null,
    2,
  )}\n`,
);
