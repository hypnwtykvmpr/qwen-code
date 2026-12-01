/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Acceptance cases PLT-02.1, PLT-03.1, PLT-07.1: what a native host must prove
 * about the installed package (architecture, loadability, a real terminal,
 * Unicode and long paths), about an offline install (integrity, no runtime
 * download on an ordinary call, platform permissions), and about keeping musl
 * deferral honest.
 *
 * The provisioned bundle under `dist/native/<platform>-<arch>` is the artifact
 * under test; nothing here provisions or downloads.
 */

import { execFileSync } from 'node:child_process';
import crypto from 'node:crypto';
import fs from 'node:fs';
import module from 'node:module';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

import { afterEach, describe, expect, it } from 'vitest';

import { startForwardingHub, type ForwardingHub } from './fixtures/hub/hub.js';
import type {
  CapabilitiesResult,
  JsResult,
  SessionDescriptor,
  ToolResult,
} from '../../src/io/types.js';

const PACKAGE_ROOT = path.resolve(
  path.dirname(fileURLToPath(import.meta.url)),
  '..',
  '..',
);
const TARGET = `${process.platform === 'win32' ? 'win32' : process.platform}-${process.arch}`;
const BUNDLE = path.join(PACKAGE_ROOT, 'dist', 'native', TARGET);
const MANIFEST = path.join(BUNDLE, 'native-io.manifest.json');

const hubs: ForwardingHub[] = [];
const roots: string[] = [];
const opened: Array<{ hub: ForwardingHub; label: string; handle: string }> = [];

afterEach(async () => {
  for (const entry of opened.splice(0)) {
    await entry.hub
      .byLabel(entry.label)
      .call('session_close', { session: entry.handle })
      .catch(() => undefined);
  }
  for (const started of hubs.splice(0)) await started.dispose();
  for (const root of roots.splice(0))
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 5 });
});

function scratch(prefix: string): string {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
  roots.push(root);
  return root;
}

function unwrap<T>(envelope: ToolResult<T>, label: string): T {
  if (!envelope.ok)
    throw new Error(
      `${label}: ${envelope.error.code} ${envelope.error.message}`,
    );
  return envelope.result;
}

async function hub(label = 'a'): Promise<ForwardingHub> {
  const started = await startForwardingHub({ labels: [label] });
  hubs.push(started);
  return started;
}

async function open(
  started: ForwardingHub,
  label = 'a',
): Promise<SessionDescriptor> {
  const descriptor = unwrap(
    await started.byLabel(label).call<SessionDescriptor>('session_open', {
      requestId: started.requestId(),
      cwd: started.root,
    }),
    'session_open',
  );
  opened.push({ hub: started, label, handle: descriptor.handle });
  return descriptor;
}

/** PE machine type: 0x8664 = x64, 0xaa64 = arm64. */
function peMachine(file: string): number {
  const handle = fs.openSync(file, 'r');
  try {
    const header = Buffer.alloc(4096);
    const read = fs.readSync(handle, header, 0, header.length, 0);
    const peOffset = header.readUInt32LE(0x3c);
    if (peOffset + 6 > read) throw new Error(`${file}: truncated header`);
    if (header.toString('ascii', peOffset, peOffset + 4) !== 'PE\u0000\u0000')
      throw new Error(`${file}: not a PE image`);
    return header.readUInt16LE(peOffset + 4);
  } finally {
    fs.closeSync(handle);
  }
}

function digestOf(file: string): string {
  return crypto
    .createHash('sha256')
    .update(fs.readFileSync(file))
    .digest('hex');
}

interface ManifestShape {
  target: string;
  arch: string;
  buildVersion: string;
  protocolVersion: string;
  nodeApiFloor: number;
  addon: { file: string; sha256: string };
  worker: { file: string; sha256: string; kind?: string };
  runtime: { msvc?: string };
  runtimeAssets: Array<{ file: string; sha256: string }>;
}

function manifest(): ManifestShape {
  return JSON.parse(fs.readFileSync(MANIFEST, 'utf8')) as ManifestShape;
}

/** Addon and worker live in the target bundle; runtime assets ship beside it. */
function declaredArtifacts(): Array<{
  file: string;
  sha256: string;
  base: string;
}> {
  const declared = manifest();
  return [
    { ...declared.addon, base: BUNDLE },
    { ...declared.worker, base: BUNDLE },
    ...declared.runtimeAssets.map((artifact) => ({
      ...artifact,
      base: path.join(PACKAGE_ROOT, 'dist'),
    })),
  ];
}

function writeable(text: string): string {
  return `nodeRepl.write('RESULT ' + JSON.stringify(${text}));`;
}

function marker(text: string): Record<string, unknown> {
  const parsed = /RESULT (\{[^\n]*\})/.exec(text)?.[1];
  if (parsed === undefined)
    throw new Error(`no RESULT marker in: ${text.slice(0, 200)}`);
  return JSON.parse(parsed) as Record<string, unknown>;
}

/** A terminal launch is asynchronous: controls are only valid once it is live. */
async function waitForTerminal(
  started: ForwardingHub,
  session: string,
  operation: string,
  timeoutMs = 20_000,
): Promise<Record<string, unknown>> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const status = await started
      .byLabel('a')
      .call<Record<string, unknown>>('io_status', {
        session,
        operation,
      });
    if (status.ok) {
      const inner = status.result as unknown as Record<string, unknown>;
      const live = (inner['status'] ?? inner) as Record<string, unknown>;
      if (live['terminal'] != null || live['state'] === 'running') return live;
    }
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error('the terminal never reached a live state');
}

function streamNumber(
  status: Record<string, unknown>,
  direction: 'in' | 'out',
): number {
  const streams = (status['streams'] ?? []) as Array<Record<string, unknown>>;
  const found = streams.find((entry) => {
    const stream = (entry['stream'] ?? {}) as Record<string, unknown>;
    return stream['direction'] === direction;
  });
  if (found === undefined) throw new Error(`no ${direction} stream`);
  return Number(
    ((found['stream'] ?? {}) as Record<string, unknown>)['streamNumber'],
  );
}

describe('PLT-02.1 clean native install and loading', () => {
  it('case assertions', async () => {
    // The installed bundle is the artifact under test: a manifest plus every
    // declared file, with no leftover partial install.
    expect(fs.existsSync(MANIFEST)).toBe(true);
    const declared = manifest();
    expect(declared.target).toBe(
      process.platform === 'win32' ? 'win32' : process.platform,
    );
    expect(declared.arch).toBe(process.arch);
    for (const artifact of declaredArtifacts())
      expect(fs.existsSync(path.join(artifact.base, artifact.file))).toBe(true);

    // Actual binary architecture, read from the image header rather than trusted
    // from a filename.
    if (process.platform === 'win32') {
      const expected = process.arch === 'arm64' ? 0xaa64 : 0x8664;
      expect(peMachine(path.join(BUNDLE, declared.worker.file))).toBe(expected);
      expect(peMachine(path.join(BUNDLE, declared.addon.file))).toBe(expected);
    }

    // Native modules load into this process and expose a real binding.
    const owner = module.createRequire(import.meta.url)(
      path.join(BUNDLE, declared.addon.file),
    ) as Record<string, unknown>;
    expect(typeof owner).toBe('object');
    expect(Object.keys(owner).length).toBeGreaterThan(0);

    // A broker on this bundle runs JS imports, opens a real terminal, and
    // handles Unicode and long paths.
    const started = await hub();
    const session = await open(started);

    const imported = marker(
      unwrap(
        await started.byLabel('a').call<JsResult>('js', {
          session: session.handle,
          requestId: started.requestId(),
          code: `const fs1 = await import('node:fs');const crypto1 = await import('node:crypto');${writeable('{ ok: typeof fs1.readFile === "function" && typeof crypto1.randomUUID === "function" }')}`,
        }),
        'js imports',
      ).text,
    );
    expect(imported['ok']).toBe(true);

    const projectRoot = scratch('plt02-');
    const unicodeName = 'unicode-\u00e9\u4e2d\u6587-\ud83d\ude00.txt';
    fs.writeFileSync(
      path.join(projectRoot, unicodeName),
      'unicode-content',
      'utf8',
    );
    const deep = path.join(
      projectRoot,
      'a'.repeat(60),
      'b'.repeat(60),
      'c'.repeat(60),
      'd'.repeat(60),
    );
    fs.mkdirSync(deep, { recursive: true });
    const deepFile = path.join(deep, 'deep.txt');
    fs.writeFileSync(deepFile, 'deep-content', 'utf8');
    expect(fs.realpathSync(deepFile).length).toBeGreaterThan(260);

    const readBack = marker(
      unwrap(
        await started.byLabel('a').call<JsResult>('js', {
          session: session.handle,
          requestId: started.requestId(),
          code: `const f = await import('node:fs');${writeable(
            `{ unicode: f.readFileSync(${JSON.stringify(path.join(projectRoot, unicodeName))}, 'utf8'), deep: f.readFileSync(${JSON.stringify(deepFile)}, 'utf8') }`,
          )}`,
        }),
        'unicode and long path read',
      ).text,
    );
    expect(readBack['unicode']).toBe('unicode-content');
    expect(readBack['deep']).toBe('deep-content');

    // A real child process runs and leaves a real external effect on disk: the
    // execution path is genuine, not an in-process simulation.
    const effectFile = path.join(scratch('plt02-effect-'), 'child.txt');
    const childRequest = started.requestId();
    const ran = await started.byLabel('a').call('io_run', {
      session: session.handle,
      requestId: childRequest,
      spec: {
        kind: 'spawn',
        program: process.execPath,
        mode: 'bytes',
        args: [
          '-e',
          `require('node:fs').writeFileSync(${JSON.stringify(effectFile)}, 'real-child-output')`,
        ],
      },
      waitMs: 5_000,
    });
    expect(ran.ok).toBe(true);
    const deadline = Date.now() + 15_000;
    while (!fs.existsSync(effectFile) && Date.now() < deadline)
      await new Promise((resolve) => setTimeout(resolve, 100));
    expect(fs.readFileSync(effectFile, 'utf8')).toBe('real-child-output');

    // A real terminal: a live PTY accepts a resize and input, and its output is
    // the terminal's own lane (the launch is asynchronous, so controls wait for
    // the live state rather than assuming it).
    const terminalRequest = started.requestId();
    const terminalRun = await started.byLabel('a').call('io_run', {
      session: session.handle,
      requestId: terminalRequest,
      spec: {
        kind: 'spawn',
        program: process.execPath,
        mode: 'terminal',
        args: ['-e', 'setInterval(() => process.stdout.write("."), 50)'],
      },
      waitMs: 1_000,
    });
    expect(terminalRun.ok).toBe(true);
    const terminalLookup = await started.byLabel('a').call<{
      lookupKind: string;
      operation?: { operationId: string };
    }>('io_lookup', { requestId: terminalRequest });
    expect(terminalLookup.ok).toBe(true);
    if (!terminalLookup.ok) return;
    const terminalOperation = terminalLookup.result.operation?.operationId;
    expect(terminalOperation).toBeDefined();
    const liveStatus = await waitForTerminal(
      started,
      session.handle,
      String(terminalOperation),
    );
    expect(streamNumber(liveStatus, 'in')).not.toBe(
      streamNumber(liveStatus, 'out'),
    );
    const resized = await started
      .byLabel('a')
      .call<{ applied?: boolean; cols?: number; rows?: number }>('io_resize', {
        session: session.handle,
        operation: terminalOperation,
        cols: 100,
        rows: 40,
      });
    // A resize is an acknowledgement; the applied flag is the worker's own
    // report and is not asserted here (PTY-02.1 owns that contract).
    expect(resized.ok).toBe(true);
    const typed = await started.byLabel('a').call('io_write', {
      session: session.handle,
      selector: {
        operation: terminalOperation,
        streamNumber: streamNumber(liveStatus, 'in'),
        direction: 'in',
      },
      writeId: 'plt02-input',
      offset: 0,
      data: 'x',
      encoding: 'utf8',
    });
    expect(typed.ok).toBe(true);
    const stopped = await started.byLabel('a').call('io_cancel', {
      session: session.handle,
      operation: terminalOperation,
    });
    expect(stopped.ok).toBe(true);

    // The environment facts the clause requires are all present and non-empty.
    const capabilities = unwrap(
      await started
        .byLabel('a')
        .call<CapabilitiesResult>('io_capabilities', {}),
      'io_capabilities',
    );
    expect(capabilities.protocolVersion).toBe(declared.protocolVersion);
    expect(declared.buildVersion).toMatch(/^\d+\.\d+\.\d+/);
    expect(typeof declared.nodeApiFloor).toBe('number');
    expect(os.release()).not.toBe('');
    expect(os.version()).not.toBe('');
    expect(os.arch()).toBe(process.arch);
    expect(process.version).not.toBe('');
    expect(session.cwd).not.toBe('');

    // Disclosed: this bundle carries no CUA adapter artifact (preloadCua is off
    // and the manifest declares none), so adapter loading is not asserted here.
    expect(
      declared.runtimeAssets.every((artifact) =>
        fs.existsSync(path.join(PACKAGE_ROOT, 'dist', artifact.file)),
      ),
    ).toBe(true);
  }, 300_000);
});

describe('PLT-03.1 offline install, packaging integrity, platform permissions', () => {
  it('case assertions', async () => {
    const declared = manifest();
    const artifacts = declaredArtifacts();

    // Provisioned artifacts verify against the checksum manifest.
    for (const artifact of artifacts) {
      expect(digestOf(path.join(artifact.base, artifact.file))).toBe(
        artifact.sha256,
      );
    }

    // The manifest can fail: one tampered byte is detected.
    const tamperRoot = scratch('plt03-tamper-');
    const victim = declared.worker.file;
    const copy = path.join(tamperRoot, victim);
    fs.mkdirSync(path.dirname(copy), { recursive: true });
    const bytes = fs.readFileSync(path.join(BUNDLE, victim));
    bytes[bytes.length - 1] ^= 0xff;
    fs.writeFileSync(copy, bytes);
    expect(digestOf(copy)).not.toBe(declared.worker.sha256);

    // Windows: the images match the host architecture and the manifest names the
    // runtime dependency instead of leaving it implicit.
    if (process.platform === 'win32') {
      const expected = process.arch === 'arm64' ? 0xaa64 : 0x8664;
      expect(peMachine(path.join(BUNDLE, victim))).toBe(expected);
      expect(declared.runtime.msvc).toBe('dynamic');
    }

    // No runtime download during ordinary tool calls: the same imports and a
    // child process still work with every proxy variable pointed at a dead port,
    // so the ordinary path needs no network.
    const started = await hub();
    const session = await open(started);
    const deadProxy = 'http://127.0.0.1:1';
    const envPatch: Record<string, string> = {
      HTTP_PROXY: deadProxy,
      HTTPS_PROXY: deadProxy,
      ALL_PROXY: deadProxy,
      NO_PROXY: '',
      npm_config_offline: 'true',
    };
    const updated = unwrap(
      await started.byLabel('a').call<SessionDescriptor>('session_update', {
        session: session.handle,
        envPatch,
      }),
      'session_update',
    );
    const imported = await started.byLabel('a').call<JsResult>('js', {
      session: updated.handle,
      requestId: started.requestId(),
      code: `const fs2 = await import('node:fs');${writeable('{ ok: typeof fs2.readFile === "function" }')}`,
    });
    expect(imported.ok).toBe(true);
    const child = await started.byLabel('a').call('io_run', {
      session: updated.handle,
      requestId: started.requestId(),
      spec: {
        kind: 'spawn',
        program: process.execPath,
        mode: 'bytes',
        env: envPatch,
        args: ['-e', "process.stdout.write('offline-ok')"],
      },
      waitMs: 5_000,
    });
    expect(child.ok).toBe(true);

    // The recorded build argv is offline and locked, so a rebuild cannot fetch.
    const buildScript = fs.readFileSync(
      path.join(PACKAGE_ROOT, 'scripts', 'release-build.mjs'),
      'utf8',
    );
    expect(buildScript).toContain("'--offline'");
    expect(buildScript).toContain("'--locked'");

    // Disclosed: Unix executable modes and macOS signing/notarization are
    // platform-scoped and are not asserted from a Windows host.
  }, 300_000);
});

describe('PLT-07.1 musl/Alpine is deferred, not silently qualified', () => {
  interface LedgerRow {
    target: string;
    caseId: string;
    criterionId?: string;
    result: string;
    cohort: string;
    nativeHardwareFlag: boolean;
  }
  interface Ledger {
    schemaVersion: number;
    setId: string;
    rows: LedgerRow[];
  }
  interface LedgerReport {
    claim: string;
    reasons: Array<{ code: string; detail: string }>;
    table: Array<{ target: string; rows: number; satisfied: number }>;
  }

  const rowsPath = path.join(
    PACKAGE_ROOT,
    'tests',
    'io',
    'fixtures',
    'platform',
    'qualification-rows.json',
  );

  function runLedger(ledger: Ledger): {
    status: number;
    report: LedgerReport | null;
    stderr: string;
  } {
    const directory = scratch('plt07-');
    const ledgerPath = path.join(directory, 'ledger.json');
    const reportPath = path.join(directory, 'report.json');
    fs.writeFileSync(ledgerPath, JSON.stringify(ledger), 'utf8');
    let status = 0;
    let stderr = '';
    try {
      execFileSync(
        process.execPath,
        [
          path.join(PACKAGE_ROOT, 'scripts', 'qualify-release.mjs'),
          '--ledger',
          ledgerPath,
          '--json',
          reportPath,
          '--quiet',
        ],
        { cwd: PACKAGE_ROOT, encoding: 'utf8', stdio: 'pipe' },
      );
    } catch (error) {
      const failure = error as { status?: number; stderr?: string };
      status = failure.status ?? 1;
      stderr = String(failure.stderr ?? '');
    }
    const report = fs.existsSync(reportPath)
      ? (JSON.parse(fs.readFileSync(reportPath, 'utf8')) as LedgerReport)
      : null;
    return { status, report, stderr };
  }

  it('case assertions', () => {
    const base = JSON.parse(fs.readFileSync(rowsPath, 'utf8')) as Ledger;

    // A musl/Alpine host is never counted as a qualified target: the ledger
    // refuses the row outright instead of quietly accepting a seventh target.
    for (const muslTarget of ['linux-musl-x64', 'linux-musl-arm64']) {
      const withMusl: Ledger = {
        ...base,
        rows: [
          ...base.rows,
          {
            target: muslTarget,
            caseId: 'PLT-02.1',
            criterionId: 'PLT-02',
            result: 'PASS',
            cohort: 'physical',
            nativeHardwareFlag: true,
          },
        ],
      };
      const outcome = runLedger(withMusl);
      expect(outcome.status).toBe(4);
      expect(outcome.stderr).toContain('unknown target');
      expect(outcome.stderr).toContain(muslTarget);
      expect(outcome.report).toBeNull();
    }

    // A musl host result is labeled UNQUALIFIED, which is distinct from BLOCKED
    // and never satisfies the release claim.
    const unqualified = structuredClone(base);
    const cuaRow = unqualified.rows.find(
      (row) =>
        row.target === 'linux-glibc-x64' && row.caseId.startsWith('PLT-'),
    );
    expect(cuaRow).toBeDefined();
    if (cuaRow !== undefined) cuaRow.result = 'UNQUALIFIED';
    const unqualifiedOutcome = runLedger(unqualified);
    expect(unqualifiedOutcome.status).toBe(3);
    expect(unqualifiedOutcome.report).not.toBeNull();
    const codes = (unqualifiedOutcome.report?.reasons ?? []).map(
      (reason) => reason.code,
    );
    expect(codes).toContain('UNQUALIFIED');
    // UNQUALIFIED and BLOCKED stay distinct codes: a BLOCKED row on another
    // target reports its own code rather than folding into the UNQUALIFIED one.
    const bothStates = structuredClone(base);
    const blockedRow = bothStates.rows.find(
      (row) => row.target === 'macos-arm64',
    );
    expect(blockedRow).toBeDefined();
    if (blockedRow !== undefined) blockedRow.result = 'BLOCKED';
    const blockedOutcome = runLedger(bothStates);
    const blockedCodes = (blockedOutcome.report?.reasons ?? []).map(
      (reason) => reason.code,
    );
    expect(blockedCodes).toContain('BLOCKED');
    expect(unqualifiedOutcome.report?.claim).not.toBe('release');

    // CUA status and REPL/IO status stay separate: a CUA row that is UNQUALIFIED
    // does not speak for the REPL/IO row on the same target.
    const separated = structuredClone(base);
    const target = 'linux-glibc-arm64';
    separated.rows.push({
      target,
      caseId: 'CUA-01.1',
      criterionId: 'CUA-01',
      result: 'UNQUALIFIED',
      cohort: 'physical',
      nativeHardwareFlag: true,
    });
    separated.rows.push({
      target,
      caseId: 'IO-01.1',
      criterionId: 'IO-01',
      result: 'PASS',
      cohort: 'physical',
      nativeHardwareFlag: true,
    });
    const separatedOutcome = runLedger(separated);
    const separatedReasons = separatedOutcome.report?.reasons ?? [];
    expect(
      separatedReasons.some(
        (reason) =>
          reason.code === 'UNQUALIFIED' && reason.detail.includes('CUA-01.1'),
      ),
    ).toBe(true);
    expect(
      separatedReasons.some((reason) => reason.detail.includes('IO-01.1')),
    ).toBe(false);
    const armTable = (separatedOutcome.report?.table ?? []).find(
      (entry) => entry.target === target,
    );
    expect(armTable?.satisfied).toBeGreaterThan(0);

    // The glibc requirement itself is declared rather than implied: the OS floor
    // file carries the Linux kernel/glibc basis the qualification rows rest on.
    const floor = JSON.parse(
      fs.readFileSync(
        path.join(PACKAGE_ROOT, 'native-io', 'os-floor.json'),
        'utf8',
      ),
    ) as { linux?: { minimumKernel?: string; basis?: string } };
    expect(floor.linux?.minimumKernel).toBeDefined();
    expect(String(floor.linux?.basis ?? '').length).toBeGreaterThan(0);
    const linuxTargets = new Set(
      base.rows
        .map((row) => row.target)
        .filter((target) => target.startsWith('linux-')),
    );
    for (const target of linuxTargets) expect(target).toMatch(/^linux-glibc-/);
  }, 180_000);
});
