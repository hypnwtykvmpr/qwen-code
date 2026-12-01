#!/usr/bin/env node
/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Staged, offline install of one native artifact bundle into an explicit
 * staging directory.
 *
 * Usage: node install-io.mjs --from <bundle> --staging <directory>
 *
 * Steps, in order, and each one must pass before the next:
 *
 *   1. copy the bundle into `<staging>/.new`
 *   2. verify `<staging>/.new/SHA256SUMS`
 *   3. load-smoke the staged copy (addon surface, build identity, worker HELLO)
 *   4. swap by rename: `current` -> `.old`, `.new` -> `current`
 *
 * `.old` is kept after the swap so `rollback-io.mjs` can reverse it. A failure
 * in steps 1-3 leaves `current` and `.old` exactly as they were. Nothing here
 * touches a registration, a running broker or an installed runtime.
 */

import {
  chmodSync,
  existsSync,
  lstatSync,
  mkdirSync,
  readFileSync,
  readdirSync,
  rmSync,
  writeSync,
} from 'node:fs';
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';
import path from 'node:path';

import {
  SUMS_NAME,
  stage,
  stagingPaths,
  swapIn,
  verifySums,
} from './io-artifacts.mjs';
import { runSmoke } from './smoke-io.mjs';

const args = process.argv.slice(2);
const option = (name) => {
  const index = args.indexOf(name);
  return index < 0 ? undefined : args[index + 1];
};

const bundle = option('--from');
const staging = option('--staging');
if (bundle === undefined || staging === undefined) {
  console.error(
    'usage: node install-io.mjs --from <bundle> --staging <directory>',
  );
  process.exit(2);
}

const report = {
  ok: false,
  bundle: path.resolve(bundle),
  staging: path.resolve(staging),
  staged: false,
  verification: null,
  smoke: null,
  current: null,
  previous: null,
  reason: null,
};

function finish(code) {
  writeSync(1, JSON.stringify(report, null, 2) + '\n');
  process.exit(code);
}

/**
 * Protects the staging root before any staged native code is written or
 * loaded into it. The trusted helper is the package's own provisioned addon â€”
 * never the unverified bundle being installed. POSIX roots are tightened
 * directly; Windows roots need the native owner/DACL policy, and an
 * unavailable helper refuses the install rather than trusting a loose tree.
 */
function protectStagingRoot(root) {
  mkdirSync(root, { recursive: true, mode: 0o700 });
  if (process.platform !== 'win32') {
    const stats = lstatSync(root);
    if (!stats.isDirectory() || stats.isSymbolicLink())
      throw new Error('staging root is not a real directory');
    if (typeof process.getuid === 'function' && stats.uid !== process.getuid())
      throw new Error('staging root is not owned by the current user');
    if ((stats.mode & 0o777) !== 0o700) chmodSync(root, 0o700);
    return;
  }
  const nativeDir = path.join(
    path.dirname(fileURLToPath(import.meta.url)),
    '..',
    'dist',
    'native',
    `${process.platform}-${process.arch}`,
  );
  const addon = readdirSync(nativeDir)
    .filter((name) => /^ownership-.+\.node$/.test(name))
    .sort()
    .pop();
  if (addon === undefined)
    throw new Error('no trusted provisioned addon to protect the staging root');
  const require = createRequire(import.meta.url);
  const binding = require(path.join(nativeDir, addon));
  if (typeof binding.secureDirectory !== 'function')
    throw new Error('the trusted addon has no secureDirectory capability');
  const result = binding.secureDirectory(root);
  if (!result.ok)
    throw new Error(`staging root protection failed: ${result.message}`);
}

let staged;
try {
  protectStagingRoot(report.staging);
  staged = stage({ bundle: report.bundle, stagingDirectory: report.staging });
} catch (error) {
  report.reason = `stage-failed: ${error instanceof Error ? error.message : String(error)}`;
  finish(1);
}
const paths = stagingPaths(report.staging);
report.staged = true;
report.verification = staged.verification;
if (!staged.verification.ok) {
  rmSync(paths.next, { recursive: true, force: true });
  report.reason = 'checksum-mismatch';
  finish(1);
}

let smoke;
try {
  smoke = await runSmoke(paths.next);
} catch (error) {
  smoke = {
    ok: false,
    reason: `smoke-threw: ${error instanceof Error ? error.message : String(error)}`,
    checks: [],
  };
}
report.smoke = smoke;
if (!smoke.ok) {
  // The staged tree is discarded; the installed version and its predecessor
  // are untouched.
  rmSync(paths.next, { recursive: true, force: true });
  report.reason = `smoke-failed: ${smoke.reason}`;
  finish(1);
}

// Seeds exist next to the staged tree, so verify immediately before the swap.
const sumsPath = path.join(paths.next, SUMS_NAME);
const preSwap = verifySums(paths.next, readFileSync(sumsPath, 'utf8'));
if (!preSwap.ok) {
  rmSync(paths.next, { recursive: true, force: true });
  report.verification = preSwap;
  report.reason = 'checksum-mismatch-before-swap';
  finish(1);
}

let swapped;
try {
  swapped = swapIn(report.staging);
} catch (error) {
  report.reason = `swap-failed: ${error instanceof Error ? error.message : String(error)}`;
  finish(1);
}

report.ok = true;
report.current = swapped.current;
report.previous = swapped.previous;
if (!existsSync(swapped.current)) {
  report.ok = false;
  report.reason = 'swap-produced-no-current';
  finish(1);
}
finish(0);
