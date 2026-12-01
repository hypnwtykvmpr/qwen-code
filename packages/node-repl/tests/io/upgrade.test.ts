/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Platform tooling acceptance cases PLT-01.1, PLT-04.1, PLT-05.1, PLT-08.1.
 *
 * Every assertion drives a producer that ships with the product (the
 * forbidden-API scan, the OS floor check, the registration producer, the
 * qualification ledger) against the real provisioned bundle or a scratch copy.
 * Nothing here re-implements a check inside the test.
 */

import { execFileSync } from 'node:child_process';
import crypto from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

import { afterEach, describe, expect, it } from 'vitest';

const PACKAGE_ROOT = path.resolve(
  path.dirname(fileURLToPath(import.meta.url)),
  '..',
  '..',
);
const FIXTURES = path.join(PACKAGE_ROOT, 'tests', 'io', 'fixtures', 'platform');
const scratchRoots: string[] = [];

function scratch(prefix: string): string {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
  scratchRoots.push(directory);
  return directory;
}

afterEach(() => {
  for (const directory of scratchRoots.splice(0)) {
    fs.rmSync(directory, { recursive: true, force: true, maxRetries: 5 });
  }
});

interface ScriptRun {
  readonly status: number;
  readonly stdout: string;
  readonly stderr: string;
}

function runScript(script: string, args: readonly string[]): ScriptRun {
  try {
    const stdout = execFileSync(
      process.execPath,
      [path.join(PACKAGE_ROOT, 'scripts', script), ...args],
      {
        cwd: PACKAGE_ROOT,
        encoding: 'utf8',
        stdio: ['ignore', 'pipe', 'pipe'],
      },
    );
    return { status: 0, stdout, stderr: '' };
  } catch (error) {
    const failure = error as {
      status?: number;
      stdout?: string;
      stderr?: string;
    };
    return {
      status: failure.status ?? -1,
      stdout: failure.stdout ?? '',
      stderr: failure.stderr ?? '',
    };
  }
}

describe('PLT-01.1 native build, protocol pairing and forbidden-API scan', () => {
  it('case assertions', async () => {
    const scan = scratch('plt01-scan-');
    const reportPath = path.join(scan, 'scan.json');
    const clean = runScript('scan-forbidden-apis.mjs', [
      '--json',
      reportPath,
      '--quiet',
    ]);
    expect(clean.status).toBe(0);
    const report = JSON.parse(fs.readFileSync(reportPath, 'utf8')) as {
      scannedFiles: number;
      missingRoots: string[];
      hits: unknown[];
      signatures: string[];
    };
    expect(report.hits).toEqual([]);
    expect(report.missingRoots).toEqual([]);
    expect(report.scannedFiles).toBeGreaterThan(100);
    expect(report.signatures.length).toBeGreaterThan(0);

    // The scan must be able to fail: one planted invocation is detected.
    const planted = scratch('plt01-planted-');
    fs.writeFileSync(
      path.join(planted, 'planted.ps1'),
      [
        ['Get-Cim' + 'Instance', '-ClassName Win32_' + 'Process'].join(' '),
        '| Select-Object ProcessId',
      ].join(' ') + '\n',
      'utf8',
    );
    const detected = runScript('scan-forbidden-apis.mjs', [
      '--roots',
      planted,
      '--json',
      path.join(planted, 'scan.json'),
      '--quiet',
    ]);
    expect(detected.status).toBe(1);
    const plantedReport = JSON.parse(
      fs.readFileSync(path.join(planted, 'scan.json'), 'utf8'),
    ) as { hits: Array<{ signature: string }> };
    expect(plantedReport.hits.map((hit) => hit.signature)).toContain(
      'cim-cmdlet',
    );

    // One provisioned bundle carries worker, protocol and wrapper together,
    // each with its own digest, and every declared artifact is present.
    const target = `${process.platform === 'win32' ? 'win32' : process.platform}-${process.arch}`;
    const bundle = path.join(PACKAGE_ROOT, 'dist', 'native', target);
    const manifest = JSON.parse(
      fs.readFileSync(path.join(bundle, 'native-io.manifest.json'), 'utf8'),
    ) as {
      buildVersion: string;
      protocolVersion: string;
      addon: { file: string; sha256: string };
      worker: { file: string; sha256: string };
      runtimeAssets: Array<{ file: string; sha256: string }>;
    };
    expect(manifest.buildVersion).toMatch(/^\d+\.\d+\.\d+$/);
    expect(manifest.protocolVersion).toMatch(/^\d+\.\d+$/);
    // addon and worker live in the target bundle; the runtime wrapper assets are
    // resolved by the loader against the package's own runtime directory.
    const declared = [
      { artifact: manifest.addon, base: bundle },
      { artifact: manifest.worker, base: bundle },
      ...manifest.runtimeAssets.map((artifact) => ({
        artifact,
        base: path.join(PACKAGE_ROOT, 'dist'),
      })),
    ];
    expect(declared.length).toBeGreaterThanOrEqual(3);
    for (const { artifact, base } of declared) {
      const file = path.join(base, artifact.file);
      expect(fs.existsSync(file)).toBe(true);
      const digest = crypto
        .createHash('sha256')
        .update(fs.readFileSync(file))
        .digest('hex');
      expect(digest).toBe(artifact.sha256);
    }

    // The toolchain and lockfile are pinned, and the provisioner's recorded
    // build argv is offline and locked.
    const toolchain = fs.readFileSync(
      path.join(PACKAGE_ROOT, 'native-io', 'rust-toolchain.toml'),
      'utf8',
    );
    expect(toolchain).toMatch(/channel\s*=\s*"\d+\.\d+\.\d+"/);
    expect(
      fs.statSync(path.join(PACKAGE_ROOT, 'native-io', 'Cargo.lock')).size,
    ).toBeGreaterThan(100);
    const provisioner = fs.readFileSync(
      path.join(PACKAGE_ROOT, 'scripts', 'provision-native-io.mjs'),
      'utf8',
    );
    expect(provisioner).toContain("'--offline'");
    expect(provisioner).toContain("'--locked'");
    // Nothing in the manifest names a remote location: an ordinary call can
    // only use what is already on disk.
    expect(JSON.stringify(manifest)).not.toMatch(/https?:\/\//);
  }, 120_000);
});

const NODE_REPL_ENTRY = {
  command: 'node',
  args: ['<experimental-server-entry>'],
  env: { NODE_REPL_IO_EXPERIMENTAL: '1' },
} as const;

type RegisterReport = {
  beforeNames: string[];
  afterNames: string[];
  registeredName: string;
  removedAliases: string[];
  priorEntriesUntouched: boolean;
};

function writeConfig(
  configPath: string,
  servers: Record<string, unknown>,
): Buffer {
  const body = `${JSON.stringify({ mcpServers: servers }, null, 2)}\n`;
  fs.writeFileSync(configPath, body);
  return Buffer.from(body);
}

function register(
  configPath: string,
  workspace: string,
  jsonName: string,
): RegisterReport {
  const registered = runScript('registration-report.mjs', [
    '--config',
    configPath,
    '--scratch',
    workspace,
    '--json',
    path.join(workspace, jsonName),
  ]);
  expect(registered.status).toBe(0);
  return JSON.parse(
    fs.readFileSync(path.join(workspace, jsonName), 'utf8'),
  ) as RegisterReport;
}

describe('PLT-04.1 install and rollback registration', () => {
  it('replaces an existing node-repl entry and refuses live configs', async () => {
    const workspace = scratch('plt04-reg-');
    const configPath = path.join(workspace, 'config.json');
    const original = fs.readFileSync(
      path.join(FIXTURES, 'registration.config.json'),
    );
    fs.writeFileSync(configPath, original);

    const registerReport = register(configPath, workspace, 'register.json');
    expect(registerReport.beforeNames).toEqual(['node-repl']);
    expect(registerReport.afterNames).toEqual(['node-repl']);
    expect(registerReport.registeredName).toBe('node-repl');
    expect(registerReport.removedAliases).toEqual([]);
    expect(registerReport.priorEntriesUntouched).toBe(true);
    const installed = JSON.parse(fs.readFileSync(configPath, 'utf8')) as {
      mcpServers: Record<string, unknown>;
    };
    expect(Object.keys(installed.mcpServers)).toEqual(['node-repl']);
    expect(installed.mcpServers['node-repl']).toEqual(NODE_REPL_ENTRY);

    const rolledBack = runScript('registration-report.mjs', [
      '--config',
      configPath,
      '--scratch',
      workspace,
      '--rollback',
      '--json',
      path.join(workspace, 'rollback.json'),
    ]);
    expect(rolledBack.status).toBe(0);
    const rollbackReport = JSON.parse(
      fs.readFileSync(path.join(workspace, 'rollback.json'), 'utf8'),
    ) as { byteIdenticalToSnapshot: boolean; restoredNames: string[] };
    expect(rollbackReport.byteIdenticalToSnapshot).toBe(true);
    expect(rollbackReport.restoredNames).toEqual(['node-repl']);
    expect(fs.readFileSync(configPath).equals(original)).toBe(true);

    // A config outside the scratch directory is refused before it is read, so
    // a live registration is unreachable from this producer.
    const outside = runScript('registration-report.mjs', [
      '--config',
      path.join(PACKAGE_ROOT, 'package.json'),
      '--scratch',
      workspace,
    ]);
    expect(outside.status).toBe(2);
    expect(outside.stderr).toContain('REGISTRATION_OUTSIDE_SCRATCH');
  }, 120_000);

  it('retires a node-repl-io-only config into node-repl', async () => {
    const workspace = scratch('plt04-alias-io-');
    const configPath = path.join(workspace, 'config.json');
    writeConfig(configPath, {
      'node-repl-io': {
        command: 'node',
        args: ['<old-setup-entry>'],
      },
    });
    const report = register(configPath, workspace, 'register.json');
    expect(report.beforeNames).toEqual(['node-repl-io']);
    expect(report.afterNames).toEqual(['node-repl']);
    expect(report.registeredName).toBe('node-repl');
    expect(report.removedAliases).toEqual(['node-repl-io']);
    expect(report.priorEntriesUntouched).toBe(true);
    const installed = JSON.parse(fs.readFileSync(configPath, 'utf8')) as {
      mcpServers: Record<string, unknown>;
    };
    expect(Object.keys(installed.mcpServers)).toEqual(['node-repl']);
    expect(installed.mcpServers['node-repl']).toEqual(NODE_REPL_ENTRY);
  }, 120_000);

  it('retires a node-repl-io-experimental-only config into node-repl', async () => {
    const workspace = scratch('plt04-alias-exp-');
    const configPath = path.join(workspace, 'config.json');
    writeConfig(configPath, {
      'node-repl-io-experimental': {
        command: 'node',
        args: ['<old-experimental-entry>'],
      },
    });
    const report = register(configPath, workspace, 'register.json');
    expect(report.beforeNames).toEqual(['node-repl-io-experimental']);
    expect(report.afterNames).toEqual(['node-repl']);
    expect(report.registeredName).toBe('node-repl');
    expect(report.removedAliases).toEqual(['node-repl-io-experimental']);
    expect(report.priorEntriesUntouched).toBe(true);
  }, 120_000);

  it('retires both aliases, replaces node-repl, and leaves unrelated entries', async () => {
    const workspace = scratch('plt04-alias-mixed-');
    const configPath = path.join(workspace, 'config.json');
    const unrelated = {
      command: 'node',
      args: ['<unrelated-entry>'],
      env: { KEEP: '1' },
    };
    const original = writeConfig(configPath, {
      'node-repl': {
        command: 'node',
        args: ['<prior-node-repl>'],
      },
      'node-repl-io': {
        command: 'node',
        args: ['<old-setup-entry>'],
      },
      'node-repl-io-experimental': {
        command: 'node',
        args: ['<old-experimental-entry>'],
      },
      fetch: unrelated,
    });
    const report = register(configPath, workspace, 'register.json');
    expect(report.beforeNames).toEqual([
      'fetch',
      'node-repl',
      'node-repl-io',
      'node-repl-io-experimental',
    ]);
    expect(report.afterNames).toEqual(['fetch', 'node-repl']);
    expect(report.registeredName).toBe('node-repl');
    expect(report.removedAliases).toEqual([
      'node-repl-io',
      'node-repl-io-experimental',
    ]);
    expect(report.priorEntriesUntouched).toBe(true);
    const installed = JSON.parse(fs.readFileSync(configPath, 'utf8')) as {
      mcpServers: Record<string, unknown>;
    };
    expect(installed.mcpServers['node-repl']).toEqual(NODE_REPL_ENTRY);
    expect(installed.mcpServers['fetch']).toEqual(unrelated);

    const rolledBack = runScript('registration-report.mjs', [
      '--config',
      configPath,
      '--scratch',
      workspace,
      '--rollback',
      '--json',
      path.join(workspace, 'rollback.json'),
    ]);
    expect(rolledBack.status).toBe(0);
    const rollbackReport = JSON.parse(
      fs.readFileSync(path.join(workspace, 'rollback.json'), 'utf8'),
    ) as { byteIdenticalToSnapshot: boolean; restoredNames: string[] };
    expect(rollbackReport.byteIdenticalToSnapshot).toBe(true);
    expect(rollbackReport.restoredNames).toEqual([
      'fetch',
      'node-repl',
      'node-repl-io',
      'node-repl-io-experimental',
    ]);
    expect(fs.readFileSync(configPath).equals(original)).toBe(true);
  }, 120_000);

  it('keeps the first rollback snapshot across a second register', async () => {
    const workspace = scratch('plt04-double-reg-');
    const configPath = path.join(workspace, 'config.json');
    const original = writeConfig(configPath, {
      'node-repl-io': {
        command: 'node',
        args: ['<old-setup-entry>'],
      },
      fetch: {
        command: 'node',
        args: ['<unrelated-entry>'],
      },
    });
    const first = register(configPath, workspace, 'register-1.json');
    expect(first.removedAliases).toEqual(['node-repl-io']);
    const second = register(configPath, workspace, 'register-2.json');
    expect(second.registeredName).toBe('node-repl');
    expect(second.removedAliases).toEqual([]);
    expect(second.afterNames).toEqual(['fetch', 'node-repl']);

    const rolledBack = runScript('registration-report.mjs', [
      '--config',
      configPath,
      '--scratch',
      workspace,
      '--rollback',
      '--json',
      path.join(workspace, 'rollback.json'),
    ]);
    expect(rolledBack.status).toBe(0);
    const rollbackReport = JSON.parse(
      fs.readFileSync(path.join(workspace, 'rollback.json'), 'utf8'),
    ) as { byteIdenticalToSnapshot: boolean; restoredNames: string[] };
    expect(rollbackReport.byteIdenticalToSnapshot).toBe(true);
    expect(rollbackReport.restoredNames).toEqual(['fetch', 'node-repl-io']);
    expect(fs.readFileSync(configPath).equals(original)).toBe(true);
  }, 120_000);
});

describe('PLT-05.1 OS floor check on the current host', () => {
  it('case assertions', async () => {
    const workspace = scratch('plt05-floor-');
    const reportPath = path.join(workspace, 'floor.json');
    const supported = runScript('check-os-floor.mjs', [
      '--json',
      reportPath,
      '--quiet',
    ]);
    expect(supported.status).toBe(0);
    const report = JSON.parse(fs.readFileSync(reportPath, 'utf8')) as {
      verdict: string;
      required: number;
      actual: number | null;
      evidence: { platform: string; release: string; nodeVersion: string };
    };
    expect(report.verdict).toBe('supported');
    // The declared floor is per platform: a Windows build or a macOS major.
    // PLT-05 proposes macOS 14 or later and os-floor.json declares it.
    expect(report.required).toBe(process.platform === 'win32' ? 26_100 : 14);
    expect(report.evidence.platform).toBe(process.platform);
    expect(report.evidence.nodeVersion).toBe(process.version);
    if (process.platform === 'win32') {
      expect(report.actual).toBeGreaterThanOrEqual(26_100);
      expect(report.evidence.release).toMatch(/^10\.0\.\d+$/);
    } else if (process.platform === 'darwin') {
      expect(report.actual).toBeGreaterThanOrEqual(14);
      expect(report.evidence.release).toMatch(/^\d+\.\d+\.\d+$/);
    }

    // The comparison can fail: a floor one build above this host is refused.
    const above = runScript('check-os-floor.mjs', [
      '--floor',
      '26301',
      '--quiet',
    ]);
    if (process.platform === 'win32' || process.platform === 'darwin')
      expect(above.status).toBe(3);

    // A platform this check does not evaluate is reported, never passed.
    const other = runScript('check-os-floor.mjs', [
      '--platform',
      'linux',
      '--quiet',
    ]);
    expect(other.status).toBe(2);
  }, 120_000);
});

describe('PLT-08.1 release claim over the qualification ledger', () => {
  it('case assertions', async () => {
    const workspace = scratch('plt08-ledger-');
    const base = JSON.parse(
      fs.readFileSync(path.join(FIXTURES, 'qualification-rows.json'), 'utf8'),
    ) as { rows: Array<Record<string, unknown>> };

    const evaluate = (
      rows: Array<Record<string, unknown>>,
      name: string,
    ): {
      status: number;
      report: { claim: string; reasons: Array<{ code: string }> };
    } => {
      const ledgerPath = path.join(workspace, `${name}.json`);
      const reportPath = path.join(workspace, `${name}-report.json`);
      fs.writeFileSync(
        ledgerPath,
        `${JSON.stringify({ schemaVersion: 1, setId: name, rows }, null, 2)}\n`,
      );
      const run = runScript('qualify-release.mjs', [
        '--ledger',
        ledgerPath,
        '--json',
        reportPath,
        '--quiet',
      ]);
      return {
        status: run.status,
        report: JSON.parse(fs.readFileSync(reportPath, 'utf8')),
      };
    };

    const complete = evaluate(base.rows, 'complete');
    expect(complete.status).toBe(0);
    expect(complete.report.claim).toBe('release');
    expect(complete.report.reasons).toEqual([]);

    // Dropping one target blocks the whole claim.
    const missing = evaluate(
      base.rows.filter((row) => row['target'] !== 'linux-glibc-arm64'),
      'missing-target',
    );
    expect(missing.status).toBe(3);
    expect(missing.report.reasons.map((reason) => reason.code)).toContain(
      'MISSING_TARGET',
    );

    // A vm-native record cannot substitute for a native criterion.
    const substituted = evaluate(
      base.rows.map((row) =>
        row['caseId'] === 'DED-01.1' && row['target'] === 'macos-arm64'
          ? { ...row, cohort: 'vm-native' }
          : row,
      ),
      'vm-substitute',
    );
    expect(substituted.status).toBe(3);
    expect(substituted.report.reasons.map((reason) => reason.code)).toContain(
      'SUBSTITUTE_COHORT',
    );

    // A container record is accepted for a packaging criterion only.
    const packagingContainer = evaluate(
      base.rows.map((row) =>
        row['caseId'] === 'PLT-01.1' && row['target'] === 'linux-glibc-x64'
          ? { ...row, cohort: 'container-native' }
          : row,
      ),
      'packaging-container',
    );
    expect(packagingContainer.report.claim).toBe('release');

    // Emulation never counts as native hardware.
    const emulated = evaluate(
      base.rows.map((row) =>
        row['caseId'] === 'PLT-05.1' && row['target'] === 'windows-arm64'
          ? { ...row, nativeHardwareFlag: false }
          : row,
      ),
      'emulated',
    );
    expect(emulated.status).toBe(3);
    expect(emulated.report.reasons.map((reason) => reason.code)).toContain(
      'SUBSTITUTE_COHORT',
    );

    // A valid FAIL blocks even when a later PASS exists for the same slot.
    const withFailure = evaluate(
      [
        ...base.rows,
        {
          target: 'windows-x64',
          caseId: 'PLT-01.1',
          criterionId: 'PLT-01',
          result: 'FAIL',
          cohort: 'physical',
          nativeHardwareFlag: true,
        },
      ],
      'valid-fail',
    );
    expect(withFailure.status).toBe(3);
    expect(withFailure.report.reasons.map((reason) => reason.code)).toContain(
      'VALID_FAIL',
    );

    // UNQUALIFIED and BLOCKED are distinct outcomes, and both block.
    const unqualified = evaluate(
      base.rows.map((row) =>
        row['caseId'] === 'PLT-04.1' && row['target'] === 'macos-x64'
          ? { ...row, result: 'UNQUALIFIED' }
          : row,
      ),
      'unqualified',
    );
    expect(unqualified.report.reasons.map((reason) => reason.code)).toContain(
      'UNQUALIFIED',
    );
    const blocked = evaluate(
      base.rows.map((row) =>
        row['caseId'] === 'PLT-04.1' && row['target'] === 'macos-x64'
          ? { ...row, result: 'BLOCKED' }
          : row,
      ),
      'blocked',
    );
    expect(blocked.report.reasons.map((reason) => reason.code)).toContain(
      'BLOCKED',
    );
    expect(blocked.report.reasons.map((reason) => reason.code)).not.toContain(
      'UNQUALIFIED',
    );
  }, 180_000);
});
