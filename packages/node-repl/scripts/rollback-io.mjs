#!/usr/bin/env node
/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Reverse the last staged install.
 *
 * Usage: node rollback-io.mjs --staging <directory>
 *
 * `<staging>/.old` becomes `<staging>/current` again and the displaced tree is
 * discarded. The restored tree is verified against its own SHA256SUMS, so the
 * report states whether the exact bytes came back. Nothing here touches a
 * registration, a running broker or an installed runtime.
 */

import { existsSync, readFileSync, writeSync } from 'node:fs';
import path from 'node:path';

import {
  SUMS_NAME,
  rollback,
  stagingPaths,
  verifySums,
} from './io-artifacts.mjs';

const args = process.argv.slice(2);
const index = args.indexOf('--staging');
const staging = index < 0 ? undefined : args[index + 1];
if (staging === undefined) {
  console.error('usage: node rollback-io.mjs --staging <directory>');
  process.exit(2);
}

const report = {
  ok: false,
  staging: path.resolve(staging),
  current: null,
  verification: null,
  reason: null,
};

function finish(code) {
  writeSync(1, JSON.stringify(report, null, 2) + '\n');
  process.exit(code);
}

const paths = stagingPaths(report.staging);
if (!existsSync(paths.previous)) {
  report.reason = 'no-previous-version';
  finish(1);
}

let restored;
try {
  restored = rollback(report.staging);
} catch (error) {
  report.reason = `rollback-failed: ${error instanceof Error ? error.message : String(error)}`;
  finish(1);
}
report.current = restored.current;

const sumsPath = path.join(restored.current, SUMS_NAME);
if (!existsSync(sumsPath)) {
  report.reason = 'restored-tree-has-no-checksums';
  finish(1);
}
report.verification = verifySums(
  restored.current,
  readFileSync(sumsPath, 'utf8'),
);
if (!report.verification.ok) {
  report.reason = 'restored-tree-does-not-match-its-checksums';
  finish(1);
}

report.ok = true;
finish(0);
