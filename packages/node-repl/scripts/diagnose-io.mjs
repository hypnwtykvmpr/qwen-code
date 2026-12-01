#!/usr/bin/env node
/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Report what a native artifact tree contains and whether it loads.
 *
 * Usage: node diagnose-io.mjs --dir <tree> [--no-smoke]
 *
 * Prints, as one JSON object:
 *
 *   - the parsed manifest and the resolved addon/worker paths
 *   - every SHA256SUMS entry with its expected and actual digest
 *   - the load-smoke result (addon surface, build identity, worker HELLO)
 *
 * Read-only with respect to installation state: it never swaps, renames or
 * deletes anything.
 */

import { existsSync, readFileSync, writeSync } from 'node:fs';
import path from 'node:path';

import {
  SUMS_NAME,
  listFiles,
  parseSums,
  readManifest,
  sha256File,
  verifySums,
} from './io-artifacts.mjs';
import { runSmoke } from './smoke-io.mjs';

const args = process.argv.slice(2);
const index = args.indexOf('--dir');
const directory = index < 0 ? undefined : args[index + 1];
if (directory === undefined) {
  console.error('usage: node diagnose-io.mjs --dir <tree> [--no-smoke]');
  process.exit(2);
}
const skipSmoke = args.includes('--no-smoke');
const root = path.resolve(directory);

const report = {
  ok: false,
  dir: root,
  manifest: null,
  addon: null,
  worker: null,
  checksums: null,
  smoke: null,
  reason: null,
};

function finish(code) {
  writeSync(1, JSON.stringify(report, null, 2) + '\n');
  process.exit(code);
}

let resolved;
try {
  resolved = readManifest(root);
} catch (error) {
  report.reason = `manifest-unreadable: ${error instanceof Error ? error.message : String(error)}`;
  finish(1);
}
report.manifest = resolved.manifest;
const targetDirectory = path.dirname(resolved.manifestPath);
report.addon = path.join(targetDirectory, resolved.manifest.addon.file ?? '');
report.worker = path.join(targetDirectory, resolved.manifest.worker.file ?? '');

const sumsPath = path.join(root, SUMS_NAME);
if (existsSync(sumsPath)) {
  const text = readFileSync(sumsPath, 'utf8');
  const entries = [...parseSums(text).entries()].map(([relative, expected]) => {
    const absolute = path.join(root, relative);
    return {
      file: relative,
      expected,
      actual: existsSync(absolute) ? sha256File(absolute) : null,
    };
  });
  report.checksums = { ...verifySums(root, text), entries };
} else {
  report.checksums = {
    ok: false,
    reason: `no ${SUMS_NAME}`,
    entries: listFiles(root).map((file) => ({
      file: file.relative,
      expected: null,
      actual: sha256File(file.absolute),
    })),
  };
}

if (!skipSmoke) {
  try {
    report.smoke = await runSmoke(root);
  } catch (error) {
    report.smoke = {
      ok: false,
      reason: `smoke-threw: ${error instanceof Error ? error.message : String(error)}`,
      checks: [],
    };
  }
}

report.ok =
  report.checksums.ok === true && (skipSmoke || report.smoke?.ok === true);
if (!report.ok) {
  report.reason =
    report.checksums.ok !== true
      ? 'checksums-do-not-match'
      : report.smoke?.ok === true || skipSmoke
        ? null
        : `smoke-failed: ${report.smoke?.reason}`;
}
finish(report.ok ? 0 : 1);
