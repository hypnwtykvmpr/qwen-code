/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Qualification ledger enforcer: may this release claim be made?
 *
 * The ledger is one row per (target, case) attempt. The rules are the release
 * clause, not a scoring heuristic:
 *
 * - all six declared targets must be present for a release claim;
 * - a criterion is satisfied only by a PASS observed on physical hardware with
 *   `nativeHardwareFlag: true`; vm-native and container-native never substitute,
 *   and a record with the flag false never counts as native;
 * - packaging criteria (case ids beginning `PLT-`) accept cross-compiled or
 *   container-native records; nothing else does;
 * - a valid FAIL blocks even when a later PASS exists for the same slot;
 * - UNQUALIFIED and BLOCKED stay distinct from each other and from FAIL.
 *
 * Input: `--ledger <file>` (JSON {setId, rows[]}), `--json <path>`, `--quiet`.
 * Exit codes: 0 a release claim is supported, 3 blocked, 4 malformed/missing
 * input.
 */

import fs from 'node:fs';
import path from 'node:path';

const TARGET_IDS = [
  'windows-x64',
  'windows-arm64',
  'macos-x64',
  'macos-arm64',
  'linux-glibc-x64',
  'linux-glibc-arm64',
];
const RESULTS = ['PASS', 'FAIL', 'UNQUALIFIED', 'BLOCKED'];
const COHORTS = ['physical', 'vm-native', 'container-native'];

function parseArguments(argv) {
  const options = { ledger: null, jsonPath: null, quiet: false };
  for (let index = 0; index < argv.length; index += 1) {
    const argument = argv[index];
    const next = argv[index + 1];
    if (argument === '--ledger' && next !== undefined) {
      options.ledger = next;
      index += 1;
    } else if (argument === '--json' && next !== undefined) {
      options.jsonPath = next;
      index += 1;
    } else if (argument === '--quiet') {
      options.quiet = true;
    } else {
      throw new Error(`unknown argument: ${argument}`);
    }
  }
  if (options.ledger === null) throw new Error('--ledger is required');
  return options;
}

function isPackagingCase(caseId) {
  return typeof caseId === 'string' && caseId.startsWith('PLT-');
}

function readLedger(file) {
  const ledger = JSON.parse(fs.readFileSync(file, 'utf8'));
  if (
    ledger === null ||
    typeof ledger !== 'object' ||
    !Array.isArray(ledger.rows)
  ) {
    throw new Error('ledger has no rows array');
  }
  for (const [index, row] of ledger.rows.entries()) {
    if (!TARGET_IDS.includes(row?.target)) {
      throw new Error(
        `row ${index} has an unknown target: ${String(row?.target)}`,
      );
    }
    if (!RESULTS.includes(row?.result)) {
      throw new Error(
        `row ${index} has an unknown result: ${String(row?.result)}`,
      );
    }
    if (!COHORTS.includes(row?.cohort)) {
      throw new Error(
        `row ${index} has an unknown cohort: ${String(row?.cohort)}`,
      );
    }
    if (typeof row.caseId !== 'string' || row.caseId.length === 0) {
      throw new Error(`row ${index} has no case id`);
    }
  }
  return ledger;
}

function satisfiesRelease(row) {
  if (row.result !== 'PASS') return false;
  if (row.nativeHardwareFlag !== true) return false;
  if (row.cohort === 'physical') return true;
  return isPackagingCase(row.caseId);
}

function evaluate(ledger) {
  const reasons = [];
  const presentTargets = new Set(ledger.rows.map((row) => row.target));
  for (const target of TARGET_IDS) {
    if (!presentTargets.has(target)) {
      reasons.push({
        code: 'MISSING_TARGET',
        detail: `${target} has no recorded qualification row`,
      });
    }
  }

  const byTarget = new Map(
    TARGET_IDS.map((target) => [target, { satisfied: 0, rows: 0 }]),
  );
  const failures = new Map();
  for (const row of ledger.rows) {
    const bucket = byTarget.get(row.target);
    bucket.rows += 1;
    if (satisfiesRelease(row)) bucket.satisfied += 1;
    if (row.result === 'FAIL') {
      const key = `${row.target}:${row.caseId}`;
      failures.set(key, row);
    }
    if (row.result === 'UNQUALIFIED') {
      reasons.push({
        code: 'UNQUALIFIED',
        detail: `${row.target} ${row.caseId} is UNQUALIFIED, which is distinct from BLOCKED`,
      });
    }
    if (row.result === 'BLOCKED') {
      reasons.push({
        code: 'BLOCKED',
        detail: `${row.target} ${row.caseId} is BLOCKED`,
      });
    }
    if (row.result === 'PASS' && !satisfiesRelease(row)) {
      reasons.push({
        code: 'SUBSTITUTE_COHORT',
        detail:
          row.cohort === 'physical'
            ? `${row.target} ${row.caseId} passes without native hardware evidence`
            : `${row.target} ${row.caseId} leans on a ${row.cohort} record that this criterion does not accept`,
      });
    }
  }
  for (const [key, row] of failures) {
    reasons.push({
      code: 'VALID_FAIL',
      detail: `${key} has a valid FAIL (${row.cohort}); a later PASS does not erase it`,
    });
  }

  const table = TARGET_IDS.map((target) => ({
    target,
    rows: byTarget.get(target).rows,
    satisfied: byTarget.get(target).satisfied,
    present: presentTargets.has(target),
  }));
  const claim = reasons.length === 0 ? 'release' : 'blocked';
  return {
    schemaVersion: 1,
    generatedAt: new Date().toISOString(),
    setId: ledger.setId ?? null,
    claim,
    table,
    reasons,
  };
}

function main() {
  const options = parseArguments(process.argv.slice(2));
  let report;
  try {
    report = evaluate(readLedger(path.resolve(options.ledger)));
  } catch (error) {
    process.stderr.write(
      `qualification ledger: ${error instanceof Error ? error.message : 'unreadable'}\n`,
    );
    return 4;
  }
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
  if (!options.quiet) {
    for (const row of report.table) {
      process.stdout.write(
        `  ${row.target.padEnd(20)} rows=${String(row.rows)} satisfied=${String(row.satisfied)} present=${String(row.present)}\n`,
      );
    }
    for (const reason of report.reasons) {
      process.stdout.write(`  ${reason.code} ${reason.detail}\n`);
    }
    process.stdout.write(`qualification ledger: claim=${report.claim}\n`);
  }
  return report.claim === 'release' ? 0 : 3;
}

process.exitCode = main();
