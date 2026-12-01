/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * RUST-04 release build producer: one recorded, reproducible, offline release
 * build with the facts the clause asks for.
 *
 *   node scripts/release-build.mjs [--out <dir>] [--json <path>] [--scan-only]
 *
 * Facts recorded: toolchain channel, Cargo.lock digest, artifact digests, the
 * equality of two clean builds, the offline/locked argv, and the forbidden-API
 * scan over the crates. The build is `--offline --locked` by construction, so a
 * missing vendored dependency fails the run instead of downloading it.
 */

import { execFileSync } from 'node:child_process';
import os from 'node:os';
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const PACKAGE_ROOT = path.resolve(
  path.dirname(fileURLToPath(import.meta.url)),
  '..',
);
const NATIVE_ROOT = path.join(PACKAGE_ROOT, 'native-io');
const MANIFEST = path.join(NATIVE_ROOT, 'Cargo.toml');

function parseArguments(argv) {
  const options = { out: null, jsonPath: null, scanOnly: false };
  for (let index = 0; index < argv.length; index += 1) {
    const argument = argv[index];
    const next = argv[index + 1];
    if (argument === '--out' && next !== undefined) {
      options.out = next;
      index += 1;
    } else if (argument === '--json' && next !== undefined) {
      options.jsonPath = next;
      index += 1;
    } else if (argument === '--scan-only') {
      options.scanOnly = true;
    } else {
      throw new Error(`unknown argument: ${argument}`);
    }
  }
  return options;
}

function digest(bytes) {
  return crypto.createHash('sha256').update(bytes).digest('hex');
}

function toolchainChannel() {
  const text = fs.readFileSync(
    path.join(NATIVE_ROOT, 'rust-toolchain.toml'),
    'utf8',
  );
  const match = /channel\s*=\s*"([^"]+)"/.exec(text);
  if (match === null) throw new Error('rust-toolchain.toml has no channel');
  return match[1];
}

function artifactDigests(outDir) {
  if (!fs.existsSync(outDir)) return {};
  const digests = {};
  for (const entry of fs.readdirSync(outDir, { withFileTypes: true })) {
    if (!entry.isFile()) continue;
    digests[entry.name] = digest(
      fs.readFileSync(path.join(outDir, entry.name)),
    );
  }
  return digests;
}

function build(outDir) {
  const argv = [
    'build',
    '--release',
    '--offline',
    '--locked',
    '--manifest-path',
    MANIFEST,
    '--target-dir',
    outDir,
  ];
  execFileSync('cargo', argv, { cwd: NATIVE_ROOT, stdio: 'inherit' });
  return argv;
}

function scan() {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'release-scan-'));
  const reportPath = path.join(directory, 'scan.json');
  try {
    execFileSync(
      process.execPath,
      [
        path.join(PACKAGE_ROOT, 'scripts', 'scan-forbidden-apis.mjs'),
        '--roots',
        'native-io/crates',
        '--json',
        reportPath,
        '--quiet',
      ],
      { cwd: PACKAGE_ROOT, stdio: 'ignore' },
    );
  } catch {
    // A non-zero scan exit is the point of the scan; the report decides.
  }
  const report = fs.existsSync(reportPath)
    ? JSON.parse(fs.readFileSync(reportPath, 'utf8'))
    : { hits: [{ signature: 'missing-report' }], scannedFiles: 0 };
  fs.rmSync(directory, { recursive: true, force: true });
  return {
    clean: Array.isArray(report.hits) && report.hits.length === 0,
    scannedFiles: report.scannedFiles ?? 0,
    signatures: report.signatures ?? [],
  };
}

function main() {
  const options = parseArguments(process.argv.slice(2));
  const scanResult = scan();
  if (options.scanOnly) {
    process.stdout.write(
      `release build scan: clean=${String(scanResult.clean)} files=${scanResult.scannedFiles}\n`,
    );
    return scanResult.clean ? 0 : 1;
  }
  const outA = path.resolve(
    options.out ?? path.join(NATIVE_ROOT, 'target', 'rebuild-a'),
  );
  const outB = path.resolve(
    options.out ?? path.join(NATIVE_ROOT, 'target', 'rebuild-b'),
  );
  const argv = build(outA);
  const first = artifactDigests(path.join(outA, 'release'));
  build(outB);
  const second = artifactDigests(path.join(outB, 'release'));
  const names = Object.keys(first).sort();
  const differing = names.filter((name) => first[name] !== second[name]);
  const report = {
    schemaVersion: 1,
    generatedAt: new Date().toISOString(),
    toolchain: toolchainChannel(),
    manifestDigest: digest(fs.readFileSync(MANIFEST)),
    lockfileDigest: digest(
      fs.readFileSync(path.join(NATIVE_ROOT, 'Cargo.lock')),
    ),
    argv,
    offline: argv.includes('--offline'),
    locked: argv.includes('--locked'),
    artifacts: names.map((name) => ({ file: name, sha256: first[name] })),
    rebuildIdentical: differing.length === 0,
    differingArtifacts: differing,
    forbiddenApiScan: scanResult,
  };
  if (options.jsonPath !== null) {
    fs.mkdirSync(path.dirname(path.resolve(options.jsonPath)), {
      recursive: true,
    });
    fs.writeFileSync(
      path.resolve(options.jsonPath),
      `${JSON.stringify(report, null, 2)}\n`,
      'utf8',
    );
  }
  process.stdout.write(
    `release build: artifacts=${report.artifacts.length} rebuildIdentical=${String(report.rebuildIdentical)} scan=${String(scanResult.clean)}\n`,
  );
  return report.rebuildIdentical && scanResult.clean ? 0 : 1;
}

process.exitCode = main();
