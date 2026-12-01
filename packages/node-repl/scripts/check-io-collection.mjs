#!/usr/bin/env node
/**
 * @license
 * Copyright 2025 Qwen
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Acceptance-derived collection check for `tests/io`.
 *
 * The planned manifest is derived from the acceptance matrix and an explicit
 * list of case registrations. It is never derived from what Vitest happened to
 * collect: discovery is compared against the plan, so an unimplemented clause
 * cannot become a pass and an unexpected test cannot hide inside the suite.
 *
 * Usage:
 *   node scripts/check-io-collection.mjs                 development subset
 *   node scripts/check-io-collection.mjs --require-complete
 *   node scripts/check-io-collection.mjs --write-plan    regenerate the plan
 *   node scripts/check-io-collection.mjs --verify-plan   detect plan drift
 *   node scripts/check-io-collection.mjs --collected <file>
 *   ... --json for machine output
 *
 * `--write-plan` is the only mode that reads the acceptance matrix. Every other
 * mode reads the committed plan, so collection never redefines the plan.
 */

import { createRequire } from 'node:module';
import { spawnSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const SCRIPT_DIR = path.dirname(fileURLToPath(import.meta.url));
export const PACKAGE_ROOT = path.resolve(SCRIPT_DIR, '..');
const REPO_ROOT = path.resolve(PACKAGE_ROOT, '..', '..');

export const PLAN_PATH = path.join(
  PACKAGE_ROOT,
  'tests',
  'io',
  'planned-tests.json',
);
const DEFAULT_MATRIX = path.join(REPO_ROOT, '.audit', 'acceptance-matrix.json');
const EVIDENCE_ROOT = path.join(
  REPO_ROOT,
  'docs',
  'node-repl-io',
  'evidence',
  'runs',
);
const SELECTOR_PLATFORMS = ['win32', 'darwin', 'linux'];
const ACCEPTANCE_DOCUMENT = 'docs/node-repl-io/ACCEPTANCE.md';
const VITEST_CONFIG = 'vitest.io.config.ts';
const TEST_FILE_PATTERN = /^tests\/io\/[a-z0-9-]+\.test\.ts$/;

/**
 * Cases whose vitest selector is implemented and must be collected. Adding a
 * test means registering it here and running `--write-plan`; that keeps the
 * manifest a declaration rather than a snapshot of discovery.
 *
 * A selector may carry `platforms` (Node platform names) for a test file that
 * only exists or runs on those hosts. It is then required only on matching
 * hosts and reported as not applicable elsewhere.
 */
export const IMPLEMENTED_SELECTORS = {
  'TEST-01.1': [{ file: 'tests/io/evidence.test.ts', namePrefix: 'TEST-01.1' }],
  'API-01.1': [{ file: 'tests/io/contracts.test.ts', namePrefix: 'API-01.1' }],
  'API-02.1': [{ file: 'tests/io/contracts.test.ts', namePrefix: 'API-02.1' }],
  'CAP-01.1': [
    { file: 'tests/io/shell.test.ts', namePrefix: 'CAP-01.1' },
    { file: 'tests/io/unix-contract.test.ts', namePrefix: 'CAP-01.1' },
  ],
  'CAP-04.deferred': [
    { file: 'tests/io/helpers.test.ts', namePrefix: 'CAP-04.deferred' },
  ],
  'CAP-04.drain': [
    { file: 'tests/io/helpers.test.ts', namePrefix: 'CAP-04.drain' },
  ],
  'CAP-05.1': [{ file: 'tests/io/helpers.test.ts', namePrefix: 'CAP-05.1' }],
  'SHL-09.1': [{ file: 'tests/io/pipeline.test.ts', namePrefix: 'SHL-09.1' }],
  'ART-01.1': [
    { file: 'tests/io/catalog.test.ts', namePrefix: 'ART-01.1' },
    { file: 'tests/io/output.test.ts', namePrefix: 'ART-01.1' },
  ],
  'ART-06.1': [
    { file: 'tests/io/catalog.test.ts', namePrefix: 'ART-06.1' },
    { file: 'tests/io/output.test.ts', namePrefix: 'ART-06.1' },
  ],
  'ART-02.1': [{ file: 'tests/io/output.test.ts', namePrefix: 'ART-02.1' }],
  'ART-03.1': [{ file: 'tests/io/output.test.ts', namePrefix: 'ART-03.1' }],
  'ART-04.1': [
    { file: 'tests/io/output.test.ts', namePrefix: 'ART-04.1' },
    { file: 'tests/io/quota.test.ts', namePrefix: 'ART-04.1' },
  ],
  'ART-05.1': [{ file: 'tests/io/output.test.ts', namePrefix: 'ART-05.1' }],
  'ART-07.1': [{ file: 'tests/io/output.test.ts', namePrefix: 'ART-07.1' }],
  'ART-08.1': [{ file: 'tests/io/output.test.ts', namePrefix: 'ART-08.1' }],
  'ART-11.1': [{ file: 'tests/io/output.test.ts', namePrefix: 'ART-11.1' }],
  'ART-09.1': [{ file: 'tests/io/output.test.ts', namePrefix: 'ART-09.1' }],
  'ART-10.1': [{ file: 'tests/io/output.test.ts', namePrefix: 'ART-10.1' }],
  'TIME-02.7': [{ file: 'tests/io/output.test.ts', namePrefix: 'TIME-02.7' }],
  'TIME-02.8': [{ file: 'tests/io/output.test.ts', namePrefix: 'TIME-02.8' }],
  'DED-01.1': [{ file: 'tests/io/operations.test.ts', namePrefix: 'DED-01.1' }],
  'DED-02.1': [{ file: 'tests/io/operations.test.ts', namePrefix: 'DED-02.1' }],
  'DED-03.1': [{ file: 'tests/io/operations.test.ts', namePrefix: 'DED-03.1' }],
  'DED-04.1': [{ file: 'tests/io/operations.test.ts', namePrefix: 'DED-04.1' }],
  'DED-05.1': [{ file: 'tests/io/operations.test.ts', namePrefix: 'DED-05.1' }],
  'DED-06.1': [
    { file: 'tests/io/bounded-memory.test.ts', namePrefix: 'DED-06.1' },
  ],
  'DED-07.1': [{ file: 'tests/io/operations.test.ts', namePrefix: 'DED-07.1' }],
  'DED-08.1': [{ file: 'tests/io/operations.test.ts', namePrefix: 'DED-08.1' }],
  'DED-09.1': [{ file: 'tests/io/operations.test.ts', namePrefix: 'DED-09.1' }],
  'DED-10.1': [{ file: 'tests/io/operations.test.ts', namePrefix: 'DED-10.1' }],
  'DED-10.2': [{ file: 'tests/io/operations.test.ts', namePrefix: 'DED-10.2' }],
  'DED-10.3': [{ file: 'tests/io/operations.test.ts', namePrefix: 'DED-10.3' }],
  'DED-10.4': [{ file: 'tests/io/operations.test.ts', namePrefix: 'DED-10.4' }],
  'DED-10.5': [{ file: 'tests/io/operations.test.ts', namePrefix: 'DED-10.5' }],
  'DED-10.6': [{ file: 'tests/io/operations.test.ts', namePrefix: 'DED-10.6' }],
  'DED-10.7': [{ file: 'tests/io/operations.test.ts', namePrefix: 'DED-10.7' }],
  'DED-10.8': [{ file: 'tests/io/operations.test.ts', namePrefix: 'DED-10.8' }],
  'CUA-02.1': [{ file: 'tests/io/cua.test.ts', namePrefix: 'CUA-02.1' }],
  'CUA-03.1': [{ file: 'tests/io/cua.test.ts', namePrefix: 'CUA-03.1' }],
  'CUA-04.1': [{ file: 'tests/io/cua.test.ts', namePrefix: 'CUA-04.1' }],
  'CUA-07.1': [{ file: 'tests/io/cua.test.ts', namePrefix: 'CUA-07.1' }],
  'CUA-05.1': [{ file: 'tests/io/cua.test.ts', namePrefix: 'CUA-05.1' }],
  'PERF-06.1': [{ file: 'tests/io/perf.test.ts', namePrefix: 'PERF-06.1' }],
  'CAP-07.1': [
    { file: 'tests/io/native-contract.test.ts', namePrefix: 'CAP-07.1' },
    { file: 'tests/io/capabilities.test.ts', namePrefix: 'CAP-07.1' },
  ],
  'RCV-06.1': [{ file: 'tests/io/recovery.test.ts', namePrefix: 'RCV-06.1' }],
  'PLT-02.1': [{ file: 'tests/io/platform.test.ts', namePrefix: 'PLT-02.1' }],
  'PLT-03.1': [{ file: 'tests/io/platform.test.ts', namePrefix: 'PLT-03.1' }],
  'PLT-07.1': [{ file: 'tests/io/platform.test.ts', namePrefix: 'PLT-07.1' }],
  'PLT-06.1': [{ file: 'tests/io/drain.test.ts', namePrefix: 'PLT-06.1' }],
  'PLT-09.1': [{ file: 'tests/io/drain.test.ts', namePrefix: 'PLT-09.1' }],
  'BYT-10.1': [
    { file: 'tests/io/process-seams.test.ts', namePrefix: 'BYT-10.1' },
  ],
  'BYT-11.1': [
    { file: 'tests/io/bytes-frames.test.ts', namePrefix: 'BYT-11.1' },
    { file: 'tests/io/bytes.test.ts', namePrefix: 'BYT-11.1' },
    { file: 'tests/io/process-seams.test.ts', namePrefix: 'BYT-11.1' },
  ],
  'CUA-06.macos': [
    {
      file: 'tests/io/desktop-macos.test.ts',
      namePrefix: 'CUA-06.macos',
      platforms: ['darwin'],
    },
  ],
  ...Object.fromEntries(
    [
      ['PTY-03.unix', 'tests/io/pty-unix.test.ts'],
      ['SHL-01.posix-paths', 'tests/io/shell-unix.test.ts'],
      ['SHL-02.unix', 'tests/io/shell-unix.test.ts'],
      ['SHL-03.posix', 'tests/io/shell-unix.test.ts'],
      ['SHL-03.pwsh-unix', 'tests/io/shell-unix.test.ts'],
      ['SHL-04.pwsh-unix', 'tests/io/shell-unix.test.ts'],
      ['SHL-04.unix', 'tests/io/shell-unix.test.ts'],
      ['SHL-05.pwsh-unix', 'tests/io/shell-unix.test.ts'],
      ['SHL-05.unix', 'tests/io/shell-unix.test.ts'],
    ].map(([id, file]) => [
      id,
      [{ file, namePrefix: id, platforms: ['darwin', 'linux'] }],
    ]),
  ),
  'CAP-02.unix': [
    {
      file: 'tests/io/unix-contract.test.ts',
      namePrefix: 'CAP-02.unix',
      platforms: ['darwin', 'linux'],
    },
  ],
  ...Object.fromEntries(
    [
      ['UJG-01.1', ['darwin', 'linux']],
      ['UJG-02.1', ['darwin', 'linux']],
      ['UJG-03.1', ['darwin', 'linux']],
      ['UJG-06.1', ['darwin', 'linux']],
      ['UJG-07.1', ['darwin']],
    ].map(([id, platforms]) => [
      id,
      [{ file: 'tests/io/ujg.test.ts', namePrefix: id, platforms }],
    ]),
  ),
  'PTY-01.1': [{ file: 'tests/io/terminal.test.ts', namePrefix: 'PTY-01.1' }],
  'PTY-02.1': [{ file: 'tests/io/terminal.test.ts', namePrefix: 'PTY-02.1' }],
  'PTY-03.win': [
    { file: 'tests/io/terminal.test.ts', namePrefix: 'PTY-03.win' },
  ],
  'PTY-04.1': [{ file: 'tests/io/terminal.test.ts', namePrefix: 'PTY-04.1' }],
  'PTY-05.1': [{ file: 'tests/io/ssh.test.ts', namePrefix: 'PTY-05.1' }],
  ...Object.fromEntries(
    [
      'TIME-02.1',
      'TIME-02.2',
      'TIME-02.3',
      'TIME-02.4',
      'TIME-02.5',
      'TIME-02.6',
    ].map((id) => [id, [{ file: 'tests/io/output.test.ts', namePrefix: id }]]),
  ),
  'BYT-08.1': [{ file: 'tests/io/bytes.test.ts', namePrefix: 'BYT-08.1' }],
  'BYT-09.1': [{ file: 'tests/io/bytes.test.ts', namePrefix: 'BYT-09.1' }],
  'BYT-01.1': [
    { file: 'tests/io/bytes.test.ts', namePrefix: 'BYT-01.1' },
    { file: 'tests/io/bytes-frames.test.ts', namePrefix: 'BYT-01.1' },
  ],
  'BYT-12.1': [
    { file: 'tests/io/bytes.test.ts', namePrefix: 'BYT-12.1' },
    { file: 'tests/io/bytes-frames.test.ts', namePrefix: 'BYT-12.1' },
  ],
  'BYT-07.1': [
    { file: 'tests/io/bytes.test.ts', namePrefix: 'BYT-07.1' },
    { file: 'tests/io/bytes-frames.test.ts', namePrefix: 'BYT-07.1' },
  ],
  'BYT-13.1': [
    { file: 'tests/io/bytes.test.ts', namePrefix: 'BYT-13.1' },
    { file: 'tests/io/bytes-frames.test.ts', namePrefix: 'BYT-13.1' },
  ],
  'PRC-01.1': [{ file: 'tests/io/process.test.ts', namePrefix: 'PRC-01.1' }],
  'PRC-02.1': [
    {
      file: 'tests/io/process-job.test.ts',
      namePrefix: 'PRC-02.1',
      platforms: ['win32'],
    },
  ],
  'PRC-09.1': [{ file: 'tests/io/process.test.ts', namePrefix: 'PRC-09.1' }],
  'PRC-04.1': [{ file: 'tests/io/process.test.ts', namePrefix: 'PRC-04.1' }],
  'PRC-06.1': [
    { file: 'tests/io/process.test.ts', namePrefix: 'PRC-06.1' },
    { file: 'tests/io/cancel-escalation.test.ts', namePrefix: 'PRC-06.1' },
  ],
  'PRC-05.1': [
    { file: 'tests/io/process.test.ts', namePrefix: 'PRC-05.1' },
    { file: 'tests/io/process-native.test.ts', namePrefix: 'PRC-05.1' },
    {
      file: 'tests/io/process-job.test.ts',
      namePrefix: 'PRC-05.1',
      platforms: ['win32'],
    },
  ],
  ...Object.fromEntries(
    ['BYT-02.1', 'BYT-03.1', 'BYT-04.1', 'BYT-05.1', 'BYT-06.1'].map((id) => [
      id,
      [
        { file: 'tests/io/bytes.test.ts', namePrefix: id },
        { file: 'tests/io/bytes-frames.test.ts', namePrefix: id },
      ],
    ]),
  ),
  'PRC-07.1': [
    { file: 'tests/io/process.test.ts', namePrefix: 'PRC-07.1' },
    { file: 'tests/io/process-seams.test.ts', namePrefix: 'PRC-07.1' },
  ],
  'PRC-08.1': [
    { file: 'tests/io/process.test.ts', namePrefix: 'PRC-08.1' },
    { file: 'tests/io/process-native.test.ts', namePrefix: 'PRC-08.1' },
    { file: 'tests/io/output-eof.test.ts', namePrefix: 'PRC-08.1' },
  ],
  'PRC-10.1': [
    { file: 'tests/io/process.test.ts', namePrefix: 'PRC-10.1' },
    { file: 'tests/io/process-native.test.ts', namePrefix: 'PRC-10.1' },
  ],
  'PRC-03.1': [
    { file: 'tests/io/process.test.ts', namePrefix: 'PRC-03.1' },
    { file: 'tests/io/process-native.test.ts', namePrefix: 'PRC-03.1' },
  ],
  'CUA-06.headless': [
    { file: 'tests/io/cua.test.ts', namePrefix: 'CUA-06.headless' },
  ],
  'CUA-06.win': [
    {
      file: 'tests/io/cua.test.ts',
      namePrefix: 'CUA-06.win',
      platforms: ['win32'],
    },
  ],
  'PLT-01.1': [{ file: 'tests/io/upgrade.test.ts', namePrefix: 'PLT-01.1' }],
  'PLT-04.1': [{ file: 'tests/io/upgrade.test.ts', namePrefix: 'PLT-04.1' }],
  'PLT-05.1': [{ file: 'tests/io/upgrade.test.ts', namePrefix: 'PLT-05.1' }],
  'PLT-08.1': [{ file: 'tests/io/upgrade.test.ts', namePrefix: 'PLT-08.1' }],
  'SHL-01.argv': [
    { file: 'tests/io/shell.test.ts', namePrefix: 'SHL-01.argv' },
  ],
  'SHL-01.win-paths': [
    {
      file: 'tests/io/shell.test.ts',
      namePrefix: 'SHL-01.win-paths',
      platforms: ['win32'],
    },
  ],
  'SHL-02.win': [
    {
      file: 'tests/io/shell.test.ts',
      namePrefix: 'SHL-02.win',
      platforms: ['win32'],
    },
  ],
  'SHL-03.win': [
    {
      file: 'tests/io/shell.test.ts',
      namePrefix: 'SHL-03.win',
      platforms: ['win32'],
    },
  ],
  'SHL-03.win-gitbash': [
    {
      file: 'tests/io/shell.test.ts',
      namePrefix: 'SHL-03.win-gitbash',
      platforms: ['win32'],
    },
  ],
  'SHL-04.win': [
    {
      file: 'tests/io/shell.test.ts',
      namePrefix: 'SHL-04.win',
      platforms: ['win32'],
    },
  ],
  'SHL-04.win-gitbash': [
    {
      file: 'tests/io/shell.test.ts',
      namePrefix: 'SHL-04.win-gitbash',
      platforms: ['win32'],
    },
  ],
  'SHL-05.win': [
    {
      file: 'tests/io/shell.test.ts',
      namePrefix: 'SHL-05.win',
      platforms: ['win32'],
    },
  ],
  'SHL-05.win-gitbash': [
    {
      file: 'tests/io/shell.test.ts',
      namePrefix: 'SHL-05.win-gitbash',
      platforms: ['win32'],
    },
  ],
  'SHL-06.win': [
    {
      file: 'tests/io/shell.test.ts',
      namePrefix: 'SHL-06.win',
      platforms: ['win32'],
    },
    { file: 'tests/io/pwsh-encoding.test.ts', namePrefix: 'SHL-06.win' },
  ],
  'SHL-06.all': [{ file: 'tests/io/shell.test.ts', namePrefix: 'SHL-06.all' }],
  'TIME-01.1': [
    { file: 'tests/io/client-matrix.test.ts', namePrefix: 'TIME-01.1' },
  ],
  'TIME-01.2': [
    { file: 'tests/io/client-matrix.test.ts', namePrefix: 'TIME-01.2' },
  ],
  'TIME-01.3': [
    { file: 'tests/io/client-matrix.test.ts', namePrefix: 'TIME-01.3' },
  ],
  'TIME-01.4': [
    { file: 'tests/io/client-matrix.test.ts', namePrefix: 'TIME-01.4' },
  ],
  'TIME-01.5': [
    { file: 'tests/io/client-matrix.test.ts', namePrefix: 'TIME-01.5' },
  ],
  'TIME-01.6': [
    { file: 'tests/io/client-matrix.test.ts', namePrefix: 'TIME-01.6' },
  ],
  'TIME-01.7': [
    { file: 'tests/io/client-matrix.test.ts', namePrefix: 'TIME-01.7' },
  ],
  'CAP-06.1': [
    { file: 'tests/io/client-matrix.test.ts', namePrefix: 'CAP-06.1' },
  ],
  'CAP-02.win': [
    { file: 'tests/io/unix-contract.test.ts', namePrefix: 'CAP-02.win' },
    { file: 'tests/io/capabilities.test.ts', namePrefix: 'CAP-02.win' },
  ],
  'CAP-02.all': [
    { file: 'tests/io/unix-contract.test.ts', namePrefix: 'CAP-02.all' },
    { file: 'tests/io/capabilities.test.ts', namePrefix: 'CAP-02.all' },
  ],
  'SHL-07.1': [{ file: 'tests/io/pipeline.test.ts', namePrefix: 'SHL-07.1' }],
  'SHL-08.1': [{ file: 'tests/io/pipeline.test.ts', namePrefix: 'SHL-08.1' }],
  'SHL-08.stage-deadlines': [
    { file: 'tests/io/pipeline.test.ts', namePrefix: 'SHL-08.stage-deadlines' },
  ],
  ...Object.fromEntries(
    [
      'IDN-01.1',
      'IDN-02.1',
      'IDN-03.1',
      'IDN-04.1',
      'IDN-05.1',
      'IDN-06.1',
      'IDN-07.1',
      'IDN-08.1',
      'IDN-09.1',
      'IDN-10.1',
      'IDN-11.1',
    ].map((id) => [
      id,
      [{ file: 'tests/io/identity.test.ts', namePrefix: id }],
    ]),
  ),
  ...Object.fromEntries(
    [
      'RCV-01.1',
      'RCV-02.1',
      'RCV-03.1',
      'RCV-04.1',
      'RCV-05.1',
      'RCV-07.1',
      'RCV-08.1',
    ].map((id) => [
      id,
      [{ file: 'tests/io/recovery.test.ts', namePrefix: id }],
    ]),
  ),
};

/**
 * Test files that exercise shared infrastructure rather than one acceptance
 * clause. They are declared support, not stray: an unregistered test in one of
 * them is reported as support coverage and never as EXTRA.
 */
export const SUPPORT_TEST_FILES = [
  'tests/io/managed-io.test.ts',
  'tests/io/managed-io-facade.test.ts',
  'tests/io/hub.test.ts',
  'tests/io/multi-session.test.ts',
  'tests/io/reconnect.test.ts',
  'tests/io/shell-unix.test.ts',
  'tests/io/ujg.test.ts',
  'tests/io/pty-unix.test.ts',
  'tests/io/desktop-macos.test.ts',
  'tests/io/desktop-linux.test.ts',
  'tests/io/process-job.test.ts',
];

/** Explicit development subset for this assignment. */
export const DEVELOPMENT_SUBSET = ['TEST-01.1', 'API-01.1', 'API-02.1'];

/**
 * Criteria whose evidence producer is a script or the qualification ledger
 * rather than a Vitest case. Naming them keeps the omission deliberate.
 */
const SCRIPT_PRODUCERS = {
  'PERF-01': 'node scripts/bench-io.mjs --workload <workloadId>',
  'PERF-02': 'node scripts/bench-io.mjs --paired',
  'PERF-03': 'node scripts/bench-io.mjs --mixed-load',
  'PERF-04': 'node scripts/bench-io.mjs --bulk',
  'PERF-05': 'node scripts/bench-io.mjs --cancel-under-load',
  'PERF-07': 'node scripts/bench-io.mjs --soak',
  'PERF-08': 'node scripts/bench-io.mjs --metrics',
  'PERF-09': 'node scripts/bench-io.mjs --memory-calibration',
  'PERF-11': 'node scripts/bench-io.mjs --line-timestamps',
  'RUST-01':
    'cargo check --manifest-path packages/node-repl/native-io/Cargo.toml',
  'RUST-02':
    'cargo clippy --manifest-path packages/node-repl/native-io/Cargo.toml --all-targets -- -D warnings',
  'RUST-04':
    'cargo build --release --manifest-path packages/node-repl/native-io/Cargo.toml',
};

/**
 * Criteria with no `tests/io/*.test.ts` fixture. Their future case is still a
 * Vitest case, so it needs a declared home instead of a guessed one.
 */
const VITEST_FALLBACKS = {
  'TEST-01': 'tests/io/evidence.test.ts',
  'API-01': 'tests/io/contracts.test.ts',
  'API-02': 'tests/io/contracts.test.ts',
  'PLT-01': 'tests/io/upgrade.test.ts',
  'PLT-02': 'tests/io/upgrade.test.ts',
  'PLT-03': 'tests/io/upgrade.test.ts',
  'PLT-05': 'tests/io/upgrade.test.ts',
  'PLT-07': 'tests/io/upgrade.test.ts',
  'PLT-08': 'tests/io/upgrade.test.ts',
  'PERF-06': 'tests/io/client-matrix.test.ts',
  'PERF-10': 'tests/io/client-matrix.test.ts',
};

const CLAUSE_POLICIES = [
  'required-native',
  'optional-with-fallback',
  'intentionally-unsupported',
];

function fail(message) {
  throw new Error(message);
}

function toPosix(value) {
  return value.replaceAll('\\', '/');
}

function packageRelative(file) {
  const absolute = path.isAbsolute(file) ? file : path.resolve(file);
  return toPosix(path.relative(PACKAGE_ROOT, absolute));
}

function assertPlatformScope(selector, caseId) {
  if (selector.platforms === undefined) {
    return;
  }
  const { platforms } = selector;
  if (
    !Array.isArray(platforms) ||
    platforms.length === 0 ||
    platforms.some((platform) => !SELECTOR_PLATFORMS.includes(platform))
  ) {
    fail(
      `case ${caseId} selector ${selector.file} declares invalid platforms ${JSON.stringify(platforms)}; use a non-empty subset of ${SELECTOR_PLATFORMS.join(', ')}`,
    );
  }
}

/**
 * The acceptance target this process runs on, or null when it is none of the
 * six targets (for example a musl Linux host).
 */
export function hostTargetId() {
  const { platform, arch } = process;
  if (arch !== 'x64' && arch !== 'arm64') {
    return null;
  }
  if (platform === 'win32') {
    return `windows-${arch}`;
  }
  if (platform === 'darwin') {
    return `macos-${arch}`;
  }
  if (platform === 'linux') {
    const header = process.report?.getReport()?.header;
    return header?.glibcVersionRuntime === undefined
      ? null
      : `linux-glibc-${arch}`;
  }
  return null;
}

/* -------------------------------------------------------------------------- */
/* Derivation                                                                 */
/* -------------------------------------------------------------------------- */

export function derivePlan({
  matrixPath = DEFAULT_MATRIX,
  acceptanceDocument = ACCEPTANCE_DOCUMENT,
} = {}) {
  if (!fs.existsSync(matrixPath)) {
    fail(
      `acceptance matrix not found at ${matrixPath}; the plan is derived from the matrix, never from collection`,
    );
  }
  const matrix = JSON.parse(fs.readFileSync(matrixPath, 'utf8'));
  const entries = [...(matrix.gates ?? []), ...(matrix.criteria ?? [])];
  if (entries.length === 0) {
    fail('acceptance matrix declares no gates or criteria');
  }

  const cases = [];
  const knownCriterionIds = new Set();
  for (const criterion of entries) {
    knownCriterionIds.add(criterion.id);
    const clauses = criterion.clauses ?? [];
    if (clauses.length === 0) {
      fail(`criterion ${criterion.id} declares no clauses`);
    }
    const testFixture = (criterion.fixtures ?? []).find((fixture) =>
      TEST_FILE_PATTERN.test(fixture),
    );
    const fallbackFile =
      testFixture ?? VITEST_FALLBACKS[criterion.id] ?? undefined;
    const scriptCommand = SCRIPT_PRODUCERS[criterion.id];
    if (fallbackFile === undefined && scriptCommand === undefined) {
      fail(
        `criterion ${criterion.id} has no tests/io fixture, no declared Vitest fallback and no declared script producer`,
      );
    }
    if (fallbackFile !== undefined && !TEST_FILE_PATTERN.test(fallbackFile)) {
      fail(
        `criterion ${criterion.id} declares an invalid test file ${fallbackFile}`,
      );
    }
    for (const clause of clauses) {
      if (!CLAUSE_POLICIES.includes(clause.policy)) {
        fail(
          `clause ${clause.clauseId} declares unknown policy ${clause.policy}`,
        );
      }
      if (!Array.isArray(clause.platforms) || clause.platforms.length === 0) {
        fail(`clause ${clause.clauseId} declares no applicable targets`);
      }
      const implemented = IMPLEMENTED_SELECTORS[clause.clauseId];
      const selectors =
        implemented ??
        (fallbackFile === undefined
          ? []
          : [{ file: fallbackFile, namePrefix: clause.clauseId }]);
      if (scriptCommand !== undefined && implemented !== undefined) {
        fail(
          `criterion ${criterion.id} is declared as a script producer and as an implemented Vitest case`,
        );
      }
      for (const selector of selectors) {
        assertPlatformScope(selector, clause.clauseId);
      }
      const evidence = criterion.evidence ?? [];
      if (evidence.length === 0) {
        fail(`criterion ${criterion.id} declares no evidence bindings`);
      }
      cases.push({
        caseId: clause.clauseId,
        criterionId: criterion.id,
        criterionTitle: criterion.title,
        clauseId: clause.clauseId,
        clausePolicy: clause.policy,
        planTask: criterion.planTask ?? null,
        cohort: clause.cohort ?? null,
        targets: [...clause.platforms],
        state: implemented === undefined ? 'planned' : 'implemented',
        producer:
          scriptCommand === undefined
            ? { type: 'vitest', selectors }
            : { type: 'script', command: scriptCommand },
        evidence: [...evidence],
      });
    }
  }

  const caseIds = new Set();
  for (const entry of cases) {
    if (caseIds.has(entry.caseId)) {
      fail(`duplicate case ID ${entry.caseId}`);
    }
    caseIds.add(entry.caseId);
  }
  for (const clauseId of Object.keys(IMPLEMENTED_SELECTORS)) {
    if (!caseIds.has(clauseId)) {
      fail(
        `implemented selector ${clauseId} does not correspond to an acceptance clause`,
      );
    }
  }
  for (const criterionId of Object.keys(SCRIPT_PRODUCERS)) {
    if (!knownCriterionIds.has(criterionId)) {
      fail(`script producer ${criterionId} is not an acceptance criterion`);
    }
  }

  const vitestCases = cases.filter((entry) => entry.producer.type === 'vitest');
  const implementedCases = cases.filter(
    (entry) => entry.state === 'implemented',
  );
  const slots = cases.reduce((total, entry) => total + entry.targets.length, 0);
  const implementedSlots = implementedCases.reduce(
    (total, entry) => total + entry.targets.length,
    0,
  );

  return {
    schemaVersion: 1,
    kind: 'node-repl-io.acceptance-plan',
    derivedFrom: {
      acceptanceDocument,
      acceptanceArtifact: matrix.artifact,
      acceptanceRevision: matrix.revision,
      acceptanceSourceDate: matrix.sourceDate,
      matrixPath: toPosix(path.relative(REPO_ROOT, matrixPath)),
    },
    targets: [...(matrix.targets ?? []).map((target) => target.id ?? target)],
    slotIdentity: '<caseId>@<targetId>',
    namingConvention:
      'Each future Vitest case name begins with its clause ID, for example "IDN-01.1 <subject>".',
    developmentSubset: {
      explicit: true,
      caseIds: [...DEVELOPMENT_SUBSET],
      note: 'Only these cases must be implemented for the development subset. Every other case remains required for full acceptance and blocks qualification until implemented and collected.',
    },
    counts: {
      cases: cases.length,
      implementedCases: implementedCases.length,
      plannedCases: cases.length - implementedCases.length,
      vitestCases: vitestCases.length,
      scriptCases: cases.length - vitestCases.length,
      slots,
      implementedSlots,
      plannedSlots: slots - implementedSlots,
    },
    cases,
  };
}

export function stringifyPlan(plan) {
  return `${JSON.stringify(plan, null, 2)}\n`;
}

/**
 * The gating path must not trust a hand-edited plan: the manifest is compared
 * against the matrix before collection is judged.
 */
export function verifyCommittedPlan({
  planText = '',
  matrixPath = DEFAULT_MATRIX,
  acceptanceDocument = ACCEPTANCE_DOCUMENT,
} = {}) {
  if (!fs.existsSync(matrixPath)) {
    return { status: 'unavailable', matrixPath: toPosix(matrixPath) };
  }
  const derived = derivePlan({ matrixPath, acceptanceDocument });
  return {
    status: plansEqual(planText, derived) ? 'match' : 'drift',
    matrixPath: toPosix(path.relative(REPO_ROOT, matrixPath)),
  };
}

/**
 * TEST-01.1 requires package scripts and CI to invoke both configs explicitly.
 * The coordinator owns those files, so this reports the exact gap instead of
 * letting a green suite imply the clause is satisfied.
 */
export function auditWiring({ packageJsonText, workflowTexts }) {
  let scripts = {};
  try {
    const parsed = JSON.parse(packageJsonText);
    scripts = parsed.scripts ?? {};
  } catch {
    return { ok: false, missing: ['package.json does not parse'] };
  }
  const scriptText = Object.values(scripts).join('\n');
  const joinedWorkflows = workflowTexts.join('\n');
  const missing = [];
  for (const target of ['vitest.io.config.ts', 'tsconfig.io.json']) {
    if (!scriptText.includes(target)) {
      missing.push(`package.json: no script invokes ${target}`);
    }
  }
  for (const target of ['vitest.io.config.ts', 'tsconfig.io.json']) {
    if (!joinedWorkflows.includes(target)) {
      missing.push(`workflows: no workflow invokes ${target}`);
    }
  }
  return { ok: missing.length === 0, missing };
}

export function readWiring() {
  const packageJsonPath = path.join(PACKAGE_ROOT, 'package.json');
  const workflowDirectory = path.join(REPO_ROOT, '.github', 'workflows');
  const workflowTexts = fs.existsSync(workflowDirectory)
    ? fs
        .readdirSync(workflowDirectory)
        .filter((name) => name.endsWith('.yml') || name.endsWith('.yaml'))
        .map((name) =>
          fs.readFileSync(path.join(workflowDirectory, name), 'utf8'),
        )
    : [];
  return auditWiring({
    packageJsonText: fs.readFileSync(packageJsonPath, 'utf8'),
    workflowTexts,
  });
}

function sortKeys(value) {
  if (Array.isArray(value)) {
    return value.map(sortKeys);
  }
  if (value !== null && typeof value === 'object') {
    const out = {};
    for (const key of Object.keys(value).sort()) {
      out[key] = sortKeys(value[key]);
    }
    return out;
  }
  return value;
}

/**
 * Compare generated content, not bytes: the repository formatter may reflow the
 * manifest without changing what was derived.
 */
export function plansEqual(committedText, derived) {
  let parsed;
  try {
    parsed = JSON.parse(committedText);
  } catch {
    return false;
  }
  return JSON.stringify(sortKeys(parsed)) === JSON.stringify(sortKeys(derived));
}

/* -------------------------------------------------------------------------- */
/* Collection comparison                                                      */
/* -------------------------------------------------------------------------- */

export function normalizeCollected(collected) {
  if (!Array.isArray(collected)) {
    fail('collected input must be an array of {file, name} entries');
  }
  return collected.map((entry) => {
    if (
      entry === null ||
      typeof entry !== 'object' ||
      typeof entry.name !== 'string' ||
      typeof entry.file !== 'string'
    ) {
      fail(
        `collected entry must carry file and name strings: ${JSON.stringify(entry)}`,
      );
    }
    return { file: packageRelative(entry.file), name: entry.name };
  });
}

function matchesSelector(entry, selector) {
  // The case name must begin with the clause ID as a whole token, so
  // 'AAA-01.1' cannot be satisfied by 'AAA-01.10 ...'.
  const boundary =
    entry.name === selector.namePrefix ||
    entry.name.startsWith(`${selector.namePrefix} `);
  return entry.file === selector.file && boundary;
}

/**
 * Read every `<runRecordId>/run-record.json` under the evidence root. Each
 * document is checked by `validate` (returning error strings) and must sit in
 * the directory its own `runRecordId` names; anything else is invalid, so a
 * file name alone never counts as evidence.
 *
 * @param {{ root?: string, validate: (document: unknown) => string[] }} options
 * @returns {{ records: Array<Record<string, any>>, invalid: Array<{ path: string, errors: string[] }> }}
 */
export function readRunRecords({ root = EVIDENCE_ROOT, validate }) {
  if (typeof validate !== 'function') {
    fail('readRunRecords needs a run-record validator');
  }
  const records = [];
  const invalid = [];
  if (!fs.existsSync(root)) {
    return { records, invalid };
  }
  const directories = fs
    .readdirSync(root, { withFileTypes: true })
    .filter((entry) => entry.isDirectory())
    .map((entry) => entry.name)
    .sort();
  for (const name of directories) {
    const file = path.join(root, name, 'run-record.json');
    if (!fs.existsSync(file)) {
      continue;
    }
    const where = `${name}/run-record.json`;
    let document;
    try {
      document = JSON.parse(fs.readFileSync(file, 'utf8'));
    } catch (error) {
      invalid.push({
        path: where,
        errors: [
          `does not parse: ${error instanceof Error ? error.message : String(error)}`,
        ],
      });
      continue;
    }
    const errors = [...validate(document)];
    if (errors.length === 0 && document.runRecordId !== name) {
      errors.push(
        `runRecordId ${JSON.stringify(document.runRecordId)} does not match its directory ${name}`,
      );
    }
    if (errors.length > 0) {
      invalid.push({ path: where, errors });
    } else {
      records.push(document);
    }
  }
  return { records, invalid };
}

/**
 * A script case is implemented on this host only when its latest valid run
 * qualification record for this host's target passed. A later failure reopens
 * it. Calibration passes never count; they are returned only for reporting.
 */
function judgeScriptCase(entry, records, hostTarget) {
  const forSlot = records.filter(
    (record) =>
      record.clauseId === entry.caseId &&
      record.criterionId === entry.criterionId &&
      record.targetId === hostTarget,
  );
  const runs = forSlot.filter(
    (record) =>
      record.role === 'qualification' &&
      typeof record.qualificationSetId === 'string',
  );
  const calibrationRecordIds = forSlot
    .filter(
      (record) => record.role === 'calibration' && record.result === 'PASS',
    )
    .map((record) => record.runRecordId);
  if (runs.length === 0) {
    return {
      passed: false,
      reason: `no qualification run record for target ${hostTarget}`,
      calibrationRecordIds,
    };
  }
  const endOf = (record) => Date.parse(record.startAndEndUtc.end);
  const latestEnd = Math.max(...runs.map(endOf));
  const latest = runs.filter((record) => endOf(record) === latestEnd);
  const failing = latest.find(
    (record) =>
      record.result !== 'PASS' || record.clauseDisposition === 'not-applicable',
  );
  if (failing !== undefined) {
    return {
      passed: false,
      reason: `latest qualification run record ${failing.runRecordId} is ${failing.result} (${failing.clauseDisposition})`,
      calibrationRecordIds,
    };
  }
  return {
    passed: true,
    runRecordIds: latest.map((record) => record.runRecordId),
  };
}

/**
 * Compare the plan with what collection actually produced.
 *
 * - `missing` lists declared-implemented selectors with no collected case.
 * - `extra` lists collected cases that no declared selector describes.
 * - `future` lists clauses still awaiting implementation; they block
 *   `requireComplete` and full acceptance, never a development check.
 * - `notApplicable` lists platform-scoped selectors and script cases that do
 *   not apply to this host; they are neither passes nor missing.
 * - Under `requireComplete`, a script case needs a passing qualification run
 *   record for `hostTarget` in `runEvidence` (see `readRunRecords`); a
 *   calibration pass is listed in `calibrationOnly` and never counts.
 *
 * @param {{
 *   plan: any,
 *   collected: unknown,
 *   requireComplete?: boolean,
 *   hostPlatform?: string,
 *   hostTarget?: string | null,
 *   runEvidence?: ReturnType<typeof readRunRecords>,
 * }} options
 */
export function compareCollection({
  plan,
  collected,
  requireComplete = false,
  hostPlatform = process.platform,
  hostTarget = hostTargetId(),
  runEvidence = { records: [], invalid: [] },
}) {
  const entries = normalizeCollected(collected);
  const zeroCollection = entries.length === 0;
  const vitestCases = (plan.cases ?? []).filter(
    (entry) => entry.producer?.type === 'vitest',
  );
  const scriptCases = (plan.cases ?? []).filter(
    (entry) => entry.producer?.type === 'script',
  );
  if (vitestCases.length === 0) {
    fail('the plan declares no Vitest cases; refusing a vacuous comparison');
  }

  const selectors = [];
  for (const entry of vitestCases) {
    for (const selector of entry.producer.selectors ?? []) {
      assertPlatformScope(selector, entry.caseId);
      selectors.push({ caseId: entry.caseId, state: entry.state, ...selector });
    }
  }
  const appliesToHost = (selector) =>
    selector.platforms === undefined ||
    selector.platforms.includes(hostPlatform);
  const caseTargetsHost = (entry) =>
    hostTarget === null || (entry.targets ?? []).includes(hostTarget);

  const missing = [];
  const notApplicable = [];
  const matchedCaseIds = new Set();
  for (const selector of selectors) {
    if (!appliesToHost(selector)) {
      notApplicable.push({
        caseId: selector.caseId,
        file: selector.file,
        namePrefix: selector.namePrefix,
        platforms: selector.platforms,
      });
      continue;
    }
    const hits = entries.filter((entry) => matchesSelector(entry, selector));
    if (hits.length > 0) {
      matchedCaseIds.add(selector.caseId);
    }
    const required =
      selector.state === 'implemented' || requireComplete === true;
    if (required && hits.length === 0) {
      missing.push({
        caseId: selector.caseId,
        file: selector.file,
        namePrefix: selector.namePrefix,
        state: selector.state,
      });
    }
  }
  // Platform scopes must not make a case vacuously complete: a required case
  // that targets this host but has no selector for its platform is missing.
  for (const entry of vitestCases) {
    const own = selectors.filter(
      (selector) => selector.caseId === entry.caseId,
    );
    const required = entry.state === 'implemented' || requireComplete === true;
    if (
      required &&
      own.length > 0 &&
      !own.some(appliesToHost) &&
      caseTargetsHost(entry)
    ) {
      missing.push({
        caseId: entry.caseId,
        file: null,
        namePrefix: null,
        state: entry.state,
        reason: `no selector applies to platform ${hostPlatform}`,
      });
    }
  }

  // A test in a declared case file is a candidate for that clause, not a
  // stray: its case registration may not be updated yet. A test in no declared
  // file is outside the plan entirely. Both are listed exactly; only the second
  // fails a development check.
  const declaredFiles = new Set(
    vitestCases.flatMap((entry) =>
      (entry.producer.selectors ?? []).map((selector) => selector.file),
    ),
  );
  const unmatched = entries.filter(
    (entry) => !selectors.some((selector) => matchesSelector(entry, selector)),
  );
  const support = unmatched.filter((entry) =>
    SUPPORT_TEST_FILES.includes(entry.file),
  );
  const extra = unmatched.filter(
    (entry) =>
      !declaredFiles.has(entry.file) &&
      !SUPPORT_TEST_FILES.includes(entry.file),
  );
  const unregistered = unmatched.filter(
    (entry) =>
      declaredFiles.has(entry.file) && !SUPPORT_TEST_FILES.includes(entry.file),
  );

  const future = vitestCases
    .filter(
      (entry) =>
        entry.state !== 'implemented' && !matchedCaseIds.has(entry.caseId),
    )
    .map((entry) => entry.caseId);
  const staleState = vitestCases
    .filter(
      (entry) =>
        entry.state !== 'implemented' && matchedCaseIds.has(entry.caseId),
    )
    .map((entry) => entry.caseId);

  const plannedSelectors = selectors.filter(
    (selector) => selector.state !== 'implemented',
  ).length;
  const missingProducers = [];
  const scriptEvidence = [];
  const calibrationOnly = [];
  if (requireComplete) {
    for (const entry of scriptCases) {
      if (hostTarget !== null && !caseTargetsHost(entry)) {
        notApplicable.push({
          caseId: entry.caseId,
          command: entry.producer.command,
          targets: entry.targets,
        });
        continue;
      }
      const verdict =
        hostTarget === null
          ? { passed: false, reason: 'this host is not an acceptance target' }
          : judgeScriptCase(entry, runEvidence.records, hostTarget);
      if (verdict.passed) {
        scriptEvidence.push({
          caseId: entry.caseId,
          targetId: hostTarget,
          runRecordIds: verdict.runRecordIds,
        });
      } else {
        missingProducers.push({
          caseId: entry.caseId,
          command: entry.producer.command,
          targetId: hostTarget,
          reason: verdict.reason,
        });
        if ((verdict.calibrationRecordIds ?? []).length > 0) {
          calibrationOnly.push({
            caseId: entry.caseId,
            targetId: hostTarget,
            runRecordIds: verdict.calibrationRecordIds,
          });
        }
      }
    }
  }
  const invalidRecords = requireComplete ? runEvidence.invalid : [];
  const ok =
    !zeroCollection &&
    missing.length === 0 &&
    missingProducers.length === 0 &&
    invalidRecords.length === 0 &&
    extra.length === 0 &&
    (requireComplete ? future.length === 0 && unregistered.length === 0 : true);

  return {
    ok,
    plannedSelectors,
    mode: requireComplete ? 'complete' : 'development',
    hostPlatform,
    hostTarget,
    zeroCollection,
    collectedCount: entries.length,
    implementedCases: vitestCases.filter(
      (entry) => entry.state === 'implemented',
    ).length,
    plannedVitestCases: vitestCases.filter(
      (entry) => entry.state !== 'implemented',
    ).length,
    scriptCases: scriptCases.length,
    declaredSelectors: selectors.length,
    missing,
    missingProducers,
    scriptEvidence,
    calibrationOnly,
    invalidRecords,
    notApplicable,
    extra,
    support,
    unregistered,
    future,
    staleState,
  };
}

function describe(result) {
  const lines = [];
  lines.push(
    `mode=${result.mode} host=${result.hostPlatform}/${result.hostTarget ?? 'none'} collected=${result.collectedCount} implementedCases=${result.implementedCases} plannedVitestCases=${result.plannedVitestCases} scriptCases=${result.scriptCases}`,
  );
  if (result.zeroCollection) {
    lines.push(
      'FAIL: zero collected cases. A zero-test run is never a pass; check vitest.io.config.ts include patterns.',
    );
  }
  for (const entry of result.missing) {
    lines.push(
      entry.file === null
        ? `MISSING case=${entry.caseId} state=${entry.state}: ${entry.reason}`
        : `MISSING case=${entry.caseId} file=${entry.file} namePrefix=${entry.namePrefix} state=${entry.state}`,
    );
  }
  for (const entry of result.missingProducers) {
    lines.push(
      `MISSING-PRODUCER case=${entry.caseId} command=${entry.command}: ${entry.reason}`,
    );
  }
  for (const entry of result.invalidRecords) {
    lines.push(`INVALID-RECORD ${entry.path}: ${entry.errors.join('; ')}`);
  }
  for (const entry of result.scriptEvidence) {
    lines.push(
      `SCRIPT-PASS case=${entry.caseId} target=${entry.targetId} records=${entry.runRecordIds.join(',')}`,
    );
  }
  for (const entry of result.calibrationOnly) {
    lines.push(
      `CALIBRATION-ONLY case=${entry.caseId} target=${entry.targetId} records=${entry.runRecordIds.join(',')}: calibration passes do not count toward completeness`,
    );
  }
  for (const entry of result.notApplicable) {
    lines.push(
      entry.command === undefined
        ? `NOT-APPLICABLE case=${entry.caseId} file=${entry.file} platforms=${entry.platforms.join(',')}`
        : `NOT-APPLICABLE case=${entry.caseId} command=${entry.command} targets=${entry.targets.join(',')}`,
    );
  }
  for (const entry of result.extra) {
    lines.push(`EXTRA file=${entry.file} name=${entry.name}`);
  }
  for (const entry of result.unregistered) {
    lines.push(`UNREGISTERED file=${entry.file} name=${entry.name}`);
  }
  for (const entry of result.wiring?.missing ?? []) {
    lines.push(`WIRING ${entry}`);
  }
  if (result.mode === 'development' && result.future.length > 0) {
    const preview =
      result.future.length <= 8
        ? `: ${result.future.join(', ')}`
        : '; rerun with --json for the complete list';
    lines.push(
      `FUTURE ${result.future.length} clause(s) await implementation${preview}`,
    );
  }
  if (result.staleState.length > 0) {
    lines.push(
      `STALE-PLAN ${result.staleState.length} case(s) declared planned but already collected: ${result.staleState.join(', ')}`,
    );
  }
  lines.push(result.ok ? 'COLLECTION OK' : 'COLLECTION FAILED');
  return lines.join('\n');
}

/* -------------------------------------------------------------------------- */
/* Collection                                                                 */
/* -------------------------------------------------------------------------- */

function resolveVitestCli() {
  const require = createRequire(path.join(PACKAGE_ROOT, 'package.json'));
  try {
    return require.resolve('vitest/vitest.mjs');
  } catch {
    return null;
  }
}

export function collectTests() {
  const cli = resolveVitestCli();
  // `--json` takes an OPTIONAL file argument, so it must come last: any
  // following positional would be consumed as the output path and silently
  // overwrite that file with collection JSON. The `=true` spelling is not
  // recognized and prints nothing.
  const args = ['list', '--config', VITEST_CONFIG, '--json'];
  const command = cli === null ? 'corepack' : process.execPath;
  const argv =
    cli === null ? ['pnpm', 'exec', 'vitest', ...args] : [cli, ...args];
  const result = spawnSync(command, argv, {
    cwd: PACKAGE_ROOT,
    encoding: 'utf8',
    env: { ...process.env, CI: '1' },
    maxBuffer: 64 * 1024 * 1024,
  });
  if (result.error !== undefined) {
    fail(`could not start the test collector: ${result.error.message}`);
  }
  if (result.status !== 0) {
    fail(
      `vitest list exited ${result.status}\n${result.stderr ?? ''}\n${result.stdout ?? ''}`,
    );
  }
  const stdout = result.stdout ?? '';
  const start = stdout.indexOf('[');
  const end = stdout.lastIndexOf(']');
  if (start === -1 || end === -1 || end < start) {
    fail(`vitest list produced no JSON array:\n${stdout.slice(0, 2000)}`);
  }
  return {
    collected: JSON.parse(stdout.slice(start, end + 1)),
    source: 'vitest list',
  };
}

function readCollectedFile(file) {
  const parsed = JSON.parse(fs.readFileSync(file, 'utf8'));
  if (Array.isArray(parsed)) {
    return {
      collected: parsed,
      source: toPosix(path.relative(REPO_ROOT, file)),
    };
  }
  if (Array.isArray(parsed.collected)) {
    return {
      collected: parsed.collected,
      source: toPosix(path.relative(REPO_ROOT, file)),
    };
  }
  fail(`collected file ${file} does not contain a JSON array`);
}

/* -------------------------------------------------------------------------- */
/* CLI                                                                        */
/* -------------------------------------------------------------------------- */

function parseArgs(argv) {
  const options = {
    requireComplete: false,
    json: false,
    writePlan: false,
    verifyPlan: false,
    collectedFile: null,
    matrixPath: DEFAULT_MATRIX,
    wiring: false,
  };
  for (let index = 0; index < argv.length; index += 1) {
    const arg = argv[index];
    if (arg === '--require-complete') {
      options.requireComplete = true;
    } else if (arg === '--json') {
      options.json = true;
    } else if (arg === '--wiring') {
      options.wiring = true;
    } else if (arg === '--write-plan') {
      options.writePlan = true;
    } else if (arg === '--verify-plan') {
      options.verifyPlan = true;
    } else if (arg === '--collected') {
      options.collectedFile =
        argv[index + 1] ?? fail('--collected needs a path');
      index += 1;
    } else if (arg === '--matrix') {
      options.matrixPath = path.resolve(
        argv[index + 1] ?? fail('--matrix needs a path'),
      );
      index += 1;
    } else if (arg === '--help' || arg === '-h') {
      process.stdout.write(
        'node scripts/check-io-collection.mjs [--require-complete] [--json] [--write-plan] [--verify-plan] [--collected <file>] [--matrix <file>]\n',
      );
      process.exit(0);
    } else {
      fail(`unknown argument ${arg}`);
    }
  }
  return options;
}

/**
 * The evidence validator is TypeScript shared with record-io-run.mjs, so it is
 * loaded through tsx only when complete collection needs it.
 */
async function loadRunRecordValidator() {
  const { register } = await import('tsx/esm/api');
  process.noDeprecation = true;
  register();
  const { createEvidenceStore } = await import(
    new URL('../tests/io/helpers/evidence.ts', import.meta.url).href
  );
  const store = createEvidenceStore(EVIDENCE_ROOT);
  return (document) => {
    try {
      store.validateRunRecord(document);
      return [];
    } catch (error) {
      return [error instanceof Error ? error.message : String(error)];
    }
  };
}

export async function main(argv = process.argv.slice(2)) {
  const options = parseArgs(argv);

  if (options.writePlan) {
    const plan = derivePlan({ matrixPath: options.matrixPath });
    fs.mkdirSync(path.dirname(PLAN_PATH), { recursive: true });
    fs.writeFileSync(PLAN_PATH, stringifyPlan(plan), 'utf8');
    process.stdout.write(
      `wrote ${toPosix(path.relative(REPO_ROOT, PLAN_PATH))}: cases=${plan.counts.cases} implemented=${plan.counts.implementedCases} planned=${plan.counts.plannedCases} slots=${plan.counts.slots}\n`,
    );
    return 0;
  }

  if (options.verifyPlan) {
    const derived = derivePlan({ matrixPath: options.matrixPath });
    const actual = fs.existsSync(PLAN_PATH)
      ? fs.readFileSync(PLAN_PATH, 'utf8')
      : '';
    if (!plansEqual(actual, derived)) {
      process.stderr.write(
        'PLAN DRIFT: tests/io/planned-tests.json differs from the plan derived from the acceptance matrix. Run --write-plan and review the diff.\n',
      );
      return 1;
    }
    process.stdout.write(
      `plan matches the acceptance matrix: cases=${derived.counts.cases} slots=${derived.counts.slots}\n`,
    );
    return 0;
  }

  if (!fs.existsSync(PLAN_PATH)) {
    fail(
      `planned manifest missing at ${PLAN_PATH}; run --write-plan before comparing collection`,
    );
  }
  const planText = fs.readFileSync(PLAN_PATH, 'utf8');
  const planVerification = verifyCommittedPlan({
    planText,
    matrixPath: options.matrixPath,
  });
  if (planVerification.status === 'drift') {
    process.stderr.write(
      'PLAN DRIFT: the committed plan no longer matches the acceptance matrix, so it cannot be used to judge collection. Run --write-plan and review the diff.\n',
    );
    return 1;
  }
  if (
    planVerification.status === 'unavailable' &&
    options.requireComplete === true
  ) {
    process.stderr.write(
      'PLAN UNVERIFIED: the acceptance matrix is unavailable, so complete collection cannot be asserted.\n',
    );
    return 1;
  }
  const plan = JSON.parse(planText);
  const collection =
    options.collectedFile === null
      ? collectTests()
      : readCollectedFile(path.resolve(options.collectedFile));
  const runEvidence = options.requireComplete
    ? readRunRecords({ validate: await loadRunRecordValidator() })
    : undefined;
  const result = compareCollection({
    plan,
    collected: collection.collected,
    requireComplete: options.requireComplete,
    runEvidence,
  });
  result.source = collection.source;
  result.planPath = toPosix(path.relative(REPO_ROOT, PLAN_PATH));
  result.planVerification = planVerification.status;
  const wiring = readWiring();
  result.wiring = wiring;
  if (options.requireComplete && !wiring.ok) {
    result.ok = false;
  }

  if (options.json) {
    process.stdout.write(`${JSON.stringify(result, null, 2)}\n`);
  } else {
    process.stdout.write(`${describe(result)}\n`);
  }

  if (result.ok) {
    return 0;
  }
  if (result.extra.length > 0) {
    process.stderr.write(
      'A collected file no case declares is outside the plan: add it to the acceptance fixture list or to a declared case file.\n',
    );
  }
  if (result.unregistered.length > 0) {
    process.stderr.write(
      'Unregistered tests verify real behaviour but are not yet claimed: register the clause selectors in IMPLEMENTED_SELECTORS and run --write-plan when the clause is complete.\n',
    );
  }
  return 1;
}

if (
  process.argv[1] !== undefined &&
  path.resolve(process.argv[1]).toLowerCase() ===
    fileURLToPath(import.meta.url).toLowerCase()
) {
  try {
    process.exitCode = await main();
  } catch (error) {
    process.stderr.write(
      `${error instanceof Error ? error.message : String(error)}\n`,
    );
    process.exitCode = 1;
  }
}
