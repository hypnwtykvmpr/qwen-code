/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

import { mkdir, mkdtemp, realpath, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { afterEach, describe, expect, it } from 'vitest';

import { createDefaultLimits } from './limits.js';
import type {
  CapturedProcessConfig,
  CleanupFacts,
  LaunchClaim,
  ProcessBackend,
  ProcessExitFact,
  ProcessStreamAllocation,
  SpawnInput,
} from './process-contract.js';
import {
  discoverShellEngines,
  fingerprintExecutable,
  gitInstallationRoot,
  isGitBashBinary,
  systemCmdPath,
  versionText,
  SHELL_PROBE_ARGV,
  SHELL_PROBE_DEADLINE_MS,
  SHELL_PROBE_OUTPUT_CAP_BYTES,
  type ShellEngineDiscoveryInput,
} from './shell-engines.js';
import type { Owner, StreamRef } from './types.js';

const owner: Owner = {
  hostId: 'h',
  brokerInstance: 'b',
  sessionId: 's-00000000-0000-7000-8000-000000000000',
  generation: 1,
};
const limits = createDefaultLimits();
const directories: string[] = [];

afterEach(async () => {
  for (const directory of directories.splice(0)) {
    await rm(directory, { recursive: true, force: true }).catch(
      () => undefined,
    );
  }
});

function proved(): CleanupFacts {
  return { scope: 'job', complete: true, certainty: 'proved', pending: [] };
}

function unproved(): CleanupFacts {
  return {
    scope: 'job',
    complete: false,
    certainty: 'uncertain',
    pending: ['claim'],
  };
}

const exit0: ProcessExitFact = {
  exitCode: 0,
  signal: null,
  atNativeMs: 1_000,
  certainty: 'proved',
};

interface ProbeScript {
  readonly stdout?: string;
  readonly stderr?: string;
  readonly exit?: ProcessExitFact | 'deadline' | 'hold' | 'spawn-error';
  readonly mutateOnSpawn?: boolean;
  readonly exitFirst?: boolean;
  readonly omitEnds?: boolean;
  readonly end?: 'forced-close';
  readonly offsetMismatch?: boolean;
}

class FakeBackend implements ProcessBackend {
  now = 1_000;
  readonly paths = new Map<string, string | null>();
  readonly scripts = new Map<string, ProbeScript>();
  readonly resolveCalls: Array<{ program: string; cwd: string }> = [];
  readonly claims: Array<{ operationId: string; requestId: string }> = [];
  readonly allocateCalls: CapturedProcessConfig[] = [];
  readonly spawnCalls: SpawnInput[] = [];
  readonly cleanupCalls: string[] = [];
  readonly releaseCalls: string[] = [];
  readonly cancelCalls: string[] = [];
  private readonly releases = new Map<string, CleanupFacts[]>();
  private readonly held = new Map<string, SpawnInput>();
  allocationGate: Promise<void> | null = null;
  launchGate: Promise<void> | null = null;
  resolveGate: Promise<void> | null = null;
  releaseGate: Promise<void> | null = null;
  clockStepOnAllocate = 0;

  caps = {
    byteSpawn: true,
    rawCommandLine: false,
    ownership: 'job' as const,
    clock: { kind: 'monotonic' as const, suspendAware: true },
    deadlineEnforcedNatively: true,
    detail: null as string | null,
  };
  capabilities() {
    return { ...this.caps };
  }

  async resolveProgram(input: {
    program: string;
    cwd: string;
    env: Readonly<Record<string, string>>;
  }) {
    this.resolveCalls.push({ program: input.program, cwd: input.cwd });
    if (this.resolveGate !== null) await this.resolveGate;
    return { path: this.paths.get(input.program) ?? null, error: null };
  }

  claim(
    _owner: Readonly<Owner>,
    operationId: string,
    requestId: string,
    leaseSignal: AbortSignal,
  ): LaunchClaim {
    this.claims.push({ operationId, requestId });
    let revoked = false;
    return {
      operationId,
      requestId,
      signal: leaseSignal,
      get revoked() {
        return revoked;
      },
      revoke() {
        revoked = true;
      },
    };
  }

  async allocateStreams(
    claim: LaunchClaim,
    config: CapturedProcessConfig,
  ): Promise<ProcessStreamAllocation> {
    this.allocateCalls.push(config);
    this.now += this.clockStepOnAllocate;
    if (this.allocationGate !== null) await this.allocationGate;
    const ref = (
      kind: StreamRef['kind'],
      direction: 'in' | 'out',
      streamNumber: number,
    ): StreamRef => ({
      owner,
      workerIncarnation: 'w1',
      operationId: null,
      endpointId: null,
      streamNumber,
      kind,
      direction,
      media: 'bytes',
      halfClose: 'unsupported',
      finalOffset: null,
    });
    void claim;
    return {
      workerIncarnation: 'w1',
      stdin: null,
      stdout: ref('process-stdout', 'out', 1),
      stderr: ref('process-stderr', 'out', 2),
      outputCredit: {
        stdout: {
          producerBufferedBytes: SHELL_PROBE_OUTPUT_CAP_BYTES,
          maxBatchBytes: SHELL_PROBE_OUTPUT_CAP_BYTES,
        },
        stderr: {
          producerBufferedBytes: SHELL_PROBE_OUTPUT_CAP_BYTES,
          maxBatchBytes: SHELL_PROBE_OUTPUT_CAP_BYTES,
        },
      },
    };
  }

  async spawn(input: SpawnInput): Promise<void> {
    this.spawnCalls.push(input);
    if (this.launchGate !== null) await this.launchGate;
    const script = this.scripts.get(input.config.program);
    if (script === undefined) {
      throw {
        code: 'NATIVE_ERROR',
        phase: 'launch',
        message: 'no fake script',
        retryable: false,
      };
    }
    if (script.exit === 'spawn-error') {
      throw {
        code: 'NATIVE_ERROR',
        phase: 'launch',
        message: 'spawn refused',
        retryable: false,
      };
    }
    if (script.mutateOnSpawn === true) {
      await writeFile(input.config.program, 'mutated executable');
    }
    if (script.exitFirst === true) {
      input.onExit(typeof script.exit === 'object' ? script.exit : exit0);
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
    const cursor = { stdout: 0, stderr: 0 };
    const emit = async (
      direction: 'stdout' | 'stderr',
      text: string | undefined,
    ): Promise<void> => {
      if (text === undefined) return;
      const bytes = new Uint8Array(Buffer.from(text, 'utf8'));
      const offset =
        script.offsetMismatch === true
          ? cursor[direction] + 4
          : cursor[direction];
      await input.onOutput(direction, { offset, bytes, observation: null });
      cursor[direction] += bytes.length;
    };
    await emit('stdout', script.stdout);
    await emit('stderr', script.stderr);
    if (script.omitEnds !== true) {
      if (script.end === 'forced-close') {
        input.onProducerEnd('stdout', {
          kind: 'forced-close',
          observedOffset: cursor.stdout,
          cause: 'stream-reset',
        });
      } else {
        input.onProducerEnd('stdout', {
          kind: 'eof',
          finalOffset: cursor.stdout,
        });
      }
      input.onProducerEnd('stderr', {
        kind: 'eof',
        finalOffset: cursor.stderr,
      });
    }
    if (script.exitFirst === true) {
      input.onCleanup(proved());
      return;
    }
    if (script.exit === 'hold') {
      this.held.set(input.claim.operationId, input);
      input.onDeadline(input.deadlineNativeMs);
      return;
    }
    if (script.exit === 'deadline') {
      input.onDeadline(input.deadlineNativeMs);
      return;
    }
    input.onExit(script.exit ?? exit0);
    input.onCleanup(proved());
  }

  finishHeld(operationId: string, exit: ProcessExitFact): void {
    const input = this.held.get(operationId);
    if (input === undefined) throw new Error('no held probe');
    input.onExit(exit);
    input.onCleanup(proved());
  }

  async cancel(claim: LaunchClaim): Promise<void> {
    this.cancelCalls.push(claim.operationId);
  }

  async cleanup(claim: LaunchClaim): Promise<CleanupFacts> {
    this.cleanupCalls.push(claim.operationId);
    return proved();
  }

  async release(claim: LaunchClaim): Promise<CleanupFacts> {
    this.releaseCalls.push(claim.operationId);
    if (this.releaseGate !== null) await this.releaseGate;
    const scripted = this.releases.get(claim.operationId);
    if (scripted !== undefined && scripted.length > 0) {
      return scripted.shift() as CleanupFacts;
    }
    return proved();
  }

  scriptReleases(operationId: string, facts: CleanupFacts[]): void {
    this.releases.set(operationId, facts);
  }

  async write(): Promise<never> {
    throw new Error('not used');
  }

  async closeStdin(): Promise<never> {
    throw new Error('not used');
  }

  async extendDeadline(_claim: LaunchClaim, nativeDeadlineMs: number) {
    return { accepted: true, nativeDeadlineMs };
  }

  clock() {
    return {
      capability: { kind: 'monotonic' as const, suspendAware: true },
      nowMs: () => this.now,
    };
  }
}

async function executable(
  name: string,
  content = 'fake executable',
): Promise<string> {
  const directory = await mkdtemp(join(tmpdir(), 'node-repl-engines-test-'));
  directories.push(directory);
  const path = join(directory, name);
  await writeFile(path, content);
  return path;
}

function discovery(
  backend: FakeBackend,
  cwd: string,
  platform: NodeJS.Platform = 'win32',
  probeDeadlineMs?: number,
): ShellEngineDiscoveryInput {
  let sequence = 0;
  return {
    backend,
    owner,
    env: { Path: 'captured-path' },
    cwd,
    limits,
    mintRequestId: () => {
      sequence += 1;
      return `r1.${1_760_000_000_000 + sequence}.${String(sequence).padStart(32, '0')}`;
    },
    platform,
    ...(probeDeadlineMs === undefined ? {} : { probeDeadlineMs }),
  };
}

async function setupTwinEngines(): Promise<{
  backend: FakeBackend;
  cwd: string;
  pwsh: string;
  powershell: string;
}> {
  const backend = new FakeBackend();
  const cwd = await mkdtemp(join(tmpdir(), 'node-repl-engines-cwd-'));
  directories.push(cwd);
  const pwsh = await executable('pwsh');
  const powershell = await executable('powershell');
  backend.paths.set('pwsh', pwsh);
  backend.paths.set('powershell', powershell);
  backend.scripts.set(await realpath(pwsh), {
    stdout: '7.4.6\n',
    exit: exit0,
  });
  backend.scripts.set(await realpath(powershell), {
    stdout: '5.1.19041.3031\r\n',
    exit: exit0,
  });
  return { backend, cwd, pwsh, powershell };
}

describe('shell engine discovery', () => {
  it.each([
    { stdout: 'node-repl-posix-sh\n', available: true },
    { stdout: 'node-repl-posix-sh\nunexpected\n', available: false },
  ])(
    'requires the exact POSIX probe output for Linux sh ($available)',
    async ({ stdout, available }) => {
      const { backend, cwd } = await setupTwinEngines();
      const sh = await executable('sh');
      const shPath = await realpath(sh);
      backend.paths.set('sh', sh);
      backend.scripts.set(shPath, { stdout, exit: exit0 });

      const inventory = await discoverShellEngines(
        discovery(backend, cwd, 'linux'),
      );
      const probe = backend.spawnCalls.find(
        (call) => call.config.program === shPath,
      );
      expect(probe?.config.argv).toEqual([
        '-c',
        "printf '%s\\n' 'node-repl-posix-sh'",
      ]);
      expect(inventory.engines.find((entry) => entry.engine === 'sh')).toEqual(
        available
          ? expect.objectContaining({ path: shPath, version: 'unversioned' })
          : undefined,
      );
      expect(backend.releaseCalls).toContain('shell.discover.sh');
    },
  );

  it('probes pwsh then windows-powershell sequentially with exact facts', async () => {
    const { backend, cwd, pwsh, powershell } = await setupTwinEngines();
    const inventory = await discoverShellEngines(discovery(backend, cwd));

    expect(inventory.engines.map((engine) => engine.engine)).toEqual([
      'pwsh',
      'windows-powershell',
    ]);
    expect(inventory.engines[0]?.version).toBe('7.4.6');
    expect(inventory.engines[0]?.path).toBe(await realpath(pwsh));
    expect(inventory.engines[1]?.version).toBe('5.1.19041.3031');
    expect(inventory.engines[1]?.path).toBe(await realpath(powershell));
    expect(
      inventory.engines.every((engine) => engine.platform === 'win32'),
    ).toBe(true);

    expect(backend.claims.map((claim) => claim.operationId)).toEqual([
      'shell.discover.pwsh',
      'shell.discover.windows-powershell',
    ]);
    expect(backend.spawnCalls).toHaveLength(2);
    for (const call of backend.spawnCalls) {
      expect(call.config.argv).toEqual(SHELL_PROBE_ARGV);
      expect(call.config.stdin).toBe('closed');
      expect(call.config.cwd).toBe(cwd);
      expect(call.config.env).toEqual({ Path: 'captured-path' });
      expect(call.config.output).toEqual({ capture: 'discard' });
      expect(call.deadlineNativeMs).toBe(1_000 + SHELL_PROBE_DEADLINE_MS);
    }
    expect(backend.releaseCalls).toEqual([
      'shell.discover.pwsh',
      'shell.discover.windows-powershell',
    ]);
    expect(backend.cancelCalls).toEqual([]);

    const beforeSpawn = backend.spawnCalls.length;
    const resolved = await inventory.resolve({
      engine: 'pwsh',
      cwd,
      env: { Path: 'requested-path' },
    });
    expect(resolved).toMatchObject({
      ok: true,
      value: { engine: 'pwsh', version: '7.4.6' },
    });
    expect(backend.spawnCalls).toHaveLength(beforeSpawn);
    expect(backend.allocateCalls).toHaveLength(2);
    expect(backend.resolveCalls.at(-1)?.program).toBe('pwsh');
  });

  it('enforces the shared 4096-byte output cap', async () => {
    const { backend, cwd, pwsh } = await setupTwinEngines();
    const real = await realpath(pwsh);
    backend.scripts.set(real, {
      stdout: 'x'.repeat(SHELL_PROBE_OUTPUT_CAP_BYTES) + '7.4.6',
      exit: exit0,
    });
    const inventory = await discoverShellEngines(
      discovery(backend, cwd, 'linux'),
    );
    expect(inventory.engines).toEqual([]);
    expect(backend.releaseCalls).toEqual(['shell.discover.pwsh']);
  });

  it('omits an engine with a nonzero exit or an invalid version', async () => {
    const { backend, cwd, pwsh, powershell } = await setupTwinEngines();
    backend.scripts.set(await realpath(pwsh), {
      stdout: 'not-a-version',
      exit: exit0,
    });
    backend.scripts.set(await realpath(powershell), {
      stdout: '5.1.19041.3031',
      exit: { ...exit0, exitCode: 1 },
    });
    const inventory = await discoverShellEngines(discovery(backend, cwd));
    expect(inventory.engines).toEqual([]);
    // Both probes ran; a failed probe with proved cleanup does not stop discovery.
    expect(backend.spawnCalls).toHaveLength(2);
  });

  it('omits an engine whose executable changes during the probe', async () => {
    const { backend, cwd, pwsh } = await setupTwinEngines();
    backend.scripts.set(await realpath(pwsh), {
      stdout: '7.4.6',
      exit: exit0,
      mutateOnSpawn: true,
    });
    const inventory = await discoverShellEngines(
      discovery(backend, cwd, 'linux'),
    );
    expect(inventory.engines).toEqual([]);
  });

  it('stops discovering after incomplete cleanup and retains the claim for dispose', async () => {
    const { backend, cwd } = await setupTwinEngines();
    backend.scriptReleases('shell.discover.pwsh', [unproved(), proved()]);
    const inventory = await discoverShellEngines(discovery(backend, cwd));

    expect(inventory.engines).toEqual([]);
    expect(backend.spawnCalls).toHaveLength(1);
    const disposed = await inventory.dispose();
    expect(disposed.complete).toBe(true);
    expect(disposed.pending).toEqual([]);
    expect(backend.cancelCalls).toContain('shell.discover.pwsh');
    expect(
      backend.releaseCalls.filter(
        (operationId) => operationId === 'shell.discover.pwsh',
      ),
    ).toHaveLength(2);
    await expect(inventory.dispose()).resolves.toEqual({
      complete: true,
      pending: [],
    });
  });

  it('cancels a deadline probe and retains an unproved claim', async () => {
    const { backend, cwd, pwsh } = await setupTwinEngines();
    backend.scripts.set(await realpath(pwsh), { exit: 'deadline' });
    backend.scriptReleases('shell.discover.pwsh', [unproved(), proved()]);
    const inventory = await discoverShellEngines(
      discovery(backend, cwd, 'linux'),
    );
    expect(inventory.engines).toEqual([]);
    expect(backend.cancelCalls).toContain('shell.discover.pwsh');

    const first = await inventory.dispose();
    expect(first.complete).toBe(true);
    expect(first.pending).toEqual([]);
  });

  it('owns a late completion after the probe deadline settles', async () => {
    const { backend, cwd, pwsh } = await setupTwinEngines();
    backend.scripts.set(await realpath(pwsh), { exit: 'hold' });
    backend.scriptReleases('shell.discover.pwsh', [unproved(), proved()]);
    const inventory = await discoverShellEngines(
      discovery(backend, cwd, 'linux'),
    );
    // The held probe timed out and retained its claim.
    expect(inventory.engines).toEqual([]);
    backend.finishHeld('shell.discover.pwsh', exit0);
    const disposed = await inventory.dispose();
    expect(disposed.complete).toBe(true);
    expect(disposed.pending).toEqual([]);
  });

  it('starts the deadline before resolve and creates no claim on a held resolution', async () => {
    const { backend, cwd } = await setupTwinEngines();
    backend.resolveGate = new Promise<void>(() => undefined);
    const inventory = await discoverShellEngines(
      discovery(backend, cwd, 'linux', 20),
    );
    expect(inventory.engines).toEqual([]);
    expect(backend.claims).toHaveLength(0);
    // Every platform target is resolved, but a held resolution claims nothing.
    expect(
      backend.resolveCalls.filter((call) => call.program === 'pwsh'),
    ).toHaveLength(1);
    expect(await inventory.dispose()).toEqual({ complete: true, pending: [] });
    expect(
      await inventory.resolve({ engine: 'pwsh', cwd, env: {} }),
    ).toMatchObject({
      ok: false,
      error: { code: 'DEADLINE_EXPIRED', retryable: true },
    });
  });

  it('rejects an allocation that resolves only in the former grace window', async () => {
    const { backend, cwd } = await setupTwinEngines();
    let open: () => void = () => undefined;
    backend.allocationGate = new Promise<void>((resolve) => {
      open = resolve;
    });
    setTimeout(() => {
      backend.now = 1100;
      open();
    }, 60);
    const inventory = await discoverShellEngines(
      discovery(backend, cwd, 'linux', 50),
    );
    expect(inventory.engines).toEqual([]);
    expect(backend.spawnCalls).toHaveLength(0);
    expect(backend.claims).toHaveLength(1);
    const disposed = await inventory.dispose();
    expect(disposed.complete).toBe(true);
    expect(disposed.pending).toEqual([]);
  });

  it('rejects a version completed only in the former grace window', async () => {
    const { backend, cwd } = await setupTwinEngines();
    backend.launchGate = new Promise<void>((resolve) => {
      setTimeout(resolve, 60);
    });
    const inventory = await discoverShellEngines(
      discovery(backend, cwd, 'linux', 50),
    );
    expect(inventory.engines).toEqual([]);
    expect(backend.spawnCalls).toHaveLength(1);
    const disposed = await inventory.dispose();
    expect(disposed.complete).toBe(true);
    expect(disposed.pending).toEqual([]);
  });

  it('cannot publish after a held post-exit fingerprint', async () => {
    const { backend, cwd } = await setupTwinEngines();
    let calls = 0;
    let open: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      open = resolve;
    });
    const inventory = await discoverShellEngines({
      ...discovery(backend, cwd, 'linux', 50),
      fingerprint: async (path) => {
        calls += 1;
        if (calls === 2) await gate;
        return fingerprintExecutable(path);
      },
    });
    expect(inventory.engines).toEqual([]);
    expect(calls).toBe(2);
    open();
    expect(await inventory.dispose()).toEqual({ complete: true, pending: [] });
  });

  it('invalidates a version when release outlives the deadline', async () => {
    const { backend, cwd } = await setupTwinEngines();
    backend.releaseGate = new Promise<void>((resolve) => {
      setTimeout(() => {
        backend.now = 1100;
        resolve();
      }, 60);
    });
    const inventory = await discoverShellEngines(
      discovery(backend, cwd, 'linux', 50),
    );
    expect(inventory.engines).toEqual([]);
    expect(backend.spawnCalls).toHaveLength(1);
    const disposed = await inventory.dispose();
    expect(disposed.complete).toBe(true);
    expect(disposed.pending).toEqual([]);
  });

  it('checks the native clock in inventory resolve before returning success', async () => {
    const { backend, cwd } = await setupTwinEngines();
    const inventory = await discoverShellEngines(
      discovery(backend, cwd, 'linux', 1_000),
    );
    expect(inventory.engines.map((engine) => engine.engine)).toEqual(['pwsh']);
    let open: () => void = () => undefined;
    backend.resolveGate = new Promise<void>((resolve) => {
      open = resolve;
    });
    setTimeout(() => {
      backend.now = 2_000;
      open();
    }, 10);
    expect(
      await inventory.resolve({ engine: 'pwsh', cwd, env: {} }),
    ).toMatchObject({
      ok: false,
      error: { code: 'DEADLINE_EXPIRED', retryable: true },
    });
  });

  it('bounds inventory resolve without publishing a missing engine', async () => {
    const { backend, cwd } = await setupTwinEngines();
    const inventory = await discoverShellEngines(
      discovery(backend, cwd, 'linux', 1_000),
    );
    expect(inventory.engines.map((engine) => engine.engine)).toEqual(['pwsh']);
    // The injected clock is host-controlled: advance it past the probe deadline
    // while the resolve is held, so the expiry is decided by the clock instead
    // of a real one-second timer under load.
    backend.resolveGate = new Promise<void>((resolve) => {
      setTimeout(() => {
        backend.now = 100_000;
        resolve();
      }, 10);
    });
    const started = Date.now();
    const result = await inventory.resolve({ engine: 'pwsh', cwd, env: {} });
    expect(result).toMatchObject({
      ok: false,
      error: { code: 'DEADLINE_EXPIRED', retryable: true },
    });
    expect(Date.now() - started).toBeLessThan(1_000);
  });

  it('bounds a held allocation without launching and reaps it on dispose', async () => {
    const { backend, cwd } = await setupTwinEngines();
    let open: () => void = () => undefined;
    backend.allocationGate = new Promise<void>((resolve) => {
      open = resolve;
    });
    const inventory = await discoverShellEngines(
      discovery(backend, cwd, 'linux', 50),
    );
    expect(inventory.engines).toEqual([]);
    expect(backend.spawnCalls).toHaveLength(0);
    expect(backend.cancelCalls).toContain('shell.discover.pwsh');

    open();
    const disposed = await inventory.dispose();
    expect(disposed.complete).toBe(true);
    expect(disposed.pending).toEqual([]);
  });

  it('bounds a held launch and reaps the late work on dispose', async () => {
    const { backend, cwd } = await setupTwinEngines();
    let open: () => void = () => undefined;
    backend.launchGate = new Promise<void>((resolve) => {
      open = resolve;
    });
    const inventory = await discoverShellEngines(
      discovery(backend, cwd, 'linux', 50),
    );
    expect(inventory.engines).toEqual([]);
    expect(backend.spawnCalls).toHaveLength(1);
    expect(backend.cancelCalls).toContain('shell.discover.pwsh');

    open();
    await new Promise((resolve) => setTimeout(resolve, 20));
    const disposed = await inventory.dispose();
    expect(disposed.complete).toBe(true);
    expect(disposed.pending).toEqual([]);
  });

  it('waits for producer EOF and settled callbacks before publishing', async () => {
    const { backend, cwd, pwsh } = await setupTwinEngines();
    backend.scripts.set(await realpath(pwsh), {
      stdout: '7.4.6',
      exit: exit0,
      exitFirst: true,
    });
    const inventory = await discoverShellEngines(
      discovery(backend, cwd, 'linux'),
    );
    expect(inventory.engines.map((engine) => engine.version)).toEqual([
      '7.4.6',
    ]);
  });

  it('does not publish without both producer ends', async () => {
    const { backend, cwd, pwsh } = await setupTwinEngines();
    backend.scripts.set(await realpath(pwsh), {
      stdout: '7.4.6',
      // Signal the probe deadline from the transcript so the assertion never
      // depends on the real timer beating resolution under load.
      exit: 'deadline',
      omitEnds: true,
    });
    const inventory = await discoverShellEngines(
      discovery(backend, cwd, 'linux', 50),
    );
    expect(inventory.engines).toEqual([]);
    expect(backend.cancelCalls).toContain('shell.discover.pwsh');
  });

  it('does not publish when a producer end is a forced close', async () => {
    const { backend, cwd, pwsh } = await setupTwinEngines();
    backend.scripts.set(await realpath(pwsh), {
      stdout: '7.4.6\n',
      exit: exit0,
      end: 'forced-close',
    });
    const inventory = await discoverShellEngines(
      discovery(backend, cwd, 'linux'),
    );
    expect(inventory.engines).toEqual([]);
    expect(backend.releaseCalls).toEqual(['shell.discover.pwsh']);
  });

  it('does not publish when an output batch offset is not contiguous', async () => {
    const { backend, cwd, pwsh } = await setupTwinEngines();
    backend.scripts.set(await realpath(pwsh), {
      stdout: '7.4.6\n',
      exit: exit0,
      offsetMismatch: true,
    });
    const inventory = await discoverShellEngines(
      discovery(backend, cwd, 'linux'),
    );
    expect(inventory.engines).toEqual([]);
    expect(backend.cancelCalls).toContain('shell.discover.pwsh');
  });

  it('samples one native deadline at claim registration and reuses it', async () => {
    const { backend, cwd, pwsh } = await setupTwinEngines();
    backend.scripts.set(await realpath(pwsh), {
      stdout: '7.4.6\n',
      exit: exit0,
    });
    backend.clockStepOnAllocate = 7;
    await discoverShellEngines(discovery(backend, cwd, 'linux'));
    expect(backend.now).toBe(1_007);
    expect(backend.spawnCalls[0]?.deadlineNativeMs).toBe(
      1_000 + SHELL_PROBE_DEADLINE_MS,
    );
  });

  it('refuses a valid-looking prefix after the shared cap overflows', async () => {
    const { backend, cwd, pwsh } = await setupTwinEngines();
    backend.scripts.set(await realpath(pwsh), {
      stdout: '7.4.6\n' + 'x'.repeat(SHELL_PROBE_OUTPUT_CAP_BYTES + 1),
      exit: exit0,
    });
    const inventory = await discoverShellEngines(
      discovery(backend, cwd, 'linux'),
    );
    expect(inventory.engines).toEqual([]);
    expect(backend.cancelCalls).toContain('shell.discover.pwsh');
  });

  it('keeps one held release job and does not duplicate cleanup', async () => {
    const { backend, cwd, pwsh } = await setupTwinEngines();
    backend.scripts.set(await realpath(pwsh), {
      stdout: '7.4.6',
      exit: exit0,
    });
    let open: () => void = () => undefined;
    backend.releaseGate = new Promise<void>((resolve) => {
      open = resolve;
    });
    const inventory = await discoverShellEngines(
      discovery(backend, cwd, 'linux'),
    );
    expect(inventory.engines).toEqual([]);
    const releasesBefore = backend.releaseCalls.length;

    const pending = await inventory.dispose();
    expect(pending.complete).toBe(false);
    expect(pending.pending).toEqual(['shell.discover.pwsh']);
    expect(backend.releaseCalls.length).toBe(releasesBefore);

    open();
    await new Promise((resolve) => setTimeout(resolve, 20));
    const completed = await inventory.dispose();
    expect(completed.complete).toBe(true);
    expect(backend.releaseCalls.length).toBe(releasesBefore);
  });

  it('reports available alternatives for a missing engine without substituting', async () => {
    const { backend, cwd, powershell } = await setupTwinEngines();
    backend.paths.set('pwsh', null);
    const inventory = await discoverShellEngines(discovery(backend, cwd));
    expect(inventory.engines.map((engine) => engine.engine)).toEqual([
      'windows-powershell',
    ]);
    const missing = await inventory.resolve({
      engine: 'pwsh',
      cwd,
      env: {},
    });
    expect(missing).toMatchObject({
      ok: false,
      error: {
        code: 'CAPABILITY_UNAVAILABLE',
        capability: 'io.shell',
        alternatives: ['windows-powershell'],
      },
    });
    expect(backend.spawnCalls).toHaveLength(1);
    expect(backend.spawnCalls[0]?.config.program).toBe(
      await realpath(powershell),
    );
  });

  it('the pwsh-absence control: refusal names pwsh and never substitutes', async () => {
    // The isolated resolver fixture for the documented absence behavior,
    // kept apart from the real-engine tests/io cases: with pwsh absent the
    // request is refused as CAPABILITY_UNAVAILABLE, the message names pwsh,
    // and no other engine is ever substituted for it.
    const { backend, cwd } = await setupTwinEngines();
    backend.paths.set('pwsh', null);
    const inventory = await discoverShellEngines(discovery(backend, cwd));
    const missing = await inventory.resolve({
      engine: 'pwsh',
      cwd,
      env: {},
    });
    expect(missing).toMatchObject({
      ok: false,
      error: {
        code: 'CAPABILITY_UNAVAILABLE',
        capability: 'io.shell',
        retryable: false,
      },
    });
    if (!missing.ok) {
      expect(missing.error.message).toContain('pwsh');
    }
    // Resolution never reached for a stand-in: no pwsh spawn was attempted.
    expect(
      backend.spawnCalls.filter((call) => /pwsh/.test(call.config.program)),
    ).toHaveLength(0);
  });

  it('rejects a changed executable on resolve instead of inventing a version', async () => {
    const { backend, cwd, pwsh } = await setupTwinEngines();
    const inventory = await discoverShellEngines(
      discovery(backend, cwd, 'linux'),
    );
    expect(inventory.engines[0]?.version).toBe('7.4.6');
    await writeFile(pwsh, 'replaced executable with a different size');
    const resolved = await inventory.resolve({ engine: 'pwsh', cwd, env: {} });
    expect(resolved).toMatchObject({
      ok: false,
      error: { code: 'CAPABILITY_UNAVAILABLE', capability: 'io.shell' },
    });
    if (!resolved.ok) {
      expect(resolved.error.message).toContain('changed since discovery');
      expect(resolved.error.message).not.toContain('7.4.6');
    }
    expect(backend.spawnCalls).toHaveLength(1);
  });

  it('probes windows-powershell only on win32', async () => {
    const { backend, cwd } = await setupTwinEngines();
    const inventory = await discoverShellEngines(
      discovery(backend, cwd, 'linux'),
    );
    expect(inventory.engines.map((engine) => engine.engine)).toEqual(['pwsh']);
    expect(backend.spawnCalls).toHaveLength(1);
    const resolved = await inventory.resolve({
      engine: 'windows-powershell',
      cwd,
      env: {},
    });
    expect(resolved).toMatchObject({
      ok: false,
      error: {
        code: 'CAPABILITY_UNAVAILABLE',
        alternatives: ['pwsh'],
      },
    });
  });

  it('disposes cleanly when no claim is pending', async () => {
    const { backend, cwd } = await setupTwinEngines();
    const inventory = await discoverShellEngines(
      discovery(backend, cwd, 'linux'),
    );
    await expect(inventory.dispose()).resolves.toEqual({
      complete: true,
      pending: [],
    });
    await expect(inventory.dispose()).resolves.toEqual({
      complete: true,
      pending: [],
    });
  });

  it('does not launch on malformed resolve input', async () => {
    const { backend, cwd } = await setupTwinEngines();
    const inventory = await discoverShellEngines(
      discovery(backend, cwd, 'linux'),
    );
    const before = backend.spawnCalls.length;
    const resolved = await inventory.resolve({
      engine: 'pwsh',
      cwd: '',
      env: {},
    });
    expect(resolved).toMatchObject({
      ok: false,
      error: { code: 'ARGUMENT_INVALID' },
    });
    expect(backend.spawnCalls).toHaveLength(before);
  });

  it('reports an engine this platform never probes as unavailable, not retryable', async () => {
    // A stopped discovery is not evidence about an engine the platform cannot
    // serve at all: absence there is a platform fact, not an unknown.
    const { backend, cwd } = await setupTwinEngines();
    backend.scriptReleases('shell.discover.pwsh', [unproved(), proved()]);
    const inventory = await discoverShellEngines(discovery(backend, cwd));

    expect(inventory.engines).toEqual([]);
    const missing = await inventory.resolve({ engine: 'zsh', cwd, env: {} });
    expect(missing).toMatchObject({
      ok: false,
      error: {
        code: 'CAPABILITY_UNAVAILABLE',
        capability: 'io.shell',
        message: expect.stringContaining("'zsh'"),
        alternatives: [],
        retryable: false,
      },
    });
  });

  it('treats a released claim as settled and re-probes the engine', async () => {
    // The retained claim is released by dispose; a resolve must not keep
    // treating a proved release as an unknown.
    const { backend, cwd, pwsh } = await setupTwinEngines();
    const real = await realpath(pwsh);
    backend.scripts.set(real, { exit: 'deadline' });
    backend.scriptReleases('shell.discover.pwsh', [unproved()]);
    const inventory = await discoverShellEngines(
      discovery(backend, cwd, 'linux'),
    );
    expect(inventory.engines).toEqual([]);
    await inventory.dispose();

    backend.scripts.set(real, { stdout: '7.4.6\n', exit: exit0 });
    const resolved = await inventory.resolve({ engine: 'pwsh', cwd, env: {} });
    expect(resolved).toMatchObject({
      ok: true,
      value: { engine: 'pwsh', version: '7.4.6' },
    });
  });

  it('re-probes a timed-out engine and serves it instead of declaring absence', async () => {
    // A probe that outlived its budget is not evidence of absence: the engine
    // exists, so a later resolve must decide from a real probe result.
    const { backend, cwd, pwsh } = await setupTwinEngines();
    const real = await realpath(pwsh);
    backend.scripts.set(real, { exit: 'deadline' });
    backend.scriptReleases('shell.discover.pwsh', [unproved(), proved()]);
    const inventory = await discoverShellEngines(
      discovery(backend, cwd, 'linux'),
    );
    expect(inventory.engines).toEqual([]);

    backend.scripts.set(real, { stdout: '7.4.6\n', exit: exit0 });
    const resolved = await inventory.resolve({ engine: 'pwsh', cwd, env: {} });
    expect(resolved).toMatchObject({
      ok: true,
      value: { engine: 'pwsh', version: '7.4.6' },
    });
  });

  it('proves absence when a re-probe completes without a version', async () => {
    const { backend, cwd, pwsh } = await setupTwinEngines();
    const real = await realpath(pwsh);
    backend.scripts.set(real, { exit: 'deadline' });
    backend.scriptReleases('shell.discover.pwsh', [unproved(), proved()]);
    const inventory = await discoverShellEngines(
      discovery(backend, cwd, 'linux'),
    );
    expect(inventory.engines).toEqual([]);

    backend.scripts.set(real, { stdout: 'not-a-version\n', exit: exit0 });
    const resolved = await inventory.resolve({ engine: 'pwsh', cwd, env: {} });
    expect(resolved).toMatchObject({
      ok: false,
      error: {
        code: 'CAPABILITY_UNAVAILABLE',
        capability: 'io.shell',
        retryable: false,
      },
    });
  });

  it('resumes discovery for a target a stopped loop never reached', async () => {
    // On win32 the loop probes pwsh first; an unproved pwsh release stops it
    // before windows-powershell is ever attempted. A request for that engine
    // must resume discovery and decide from a real probe, not stay unknown.
    const { backend, cwd, powershell } = await setupTwinEngines();
    backend.scriptReleases('shell.discover.pwsh', [unproved(), proved()]);
    const inventory = await discoverShellEngines(discovery(backend, cwd));
    expect(inventory.engines).toEqual([]);
    expect(backend.spawnCalls).toHaveLength(1);

    const resolved = await inventory.resolve({
      engine: 'windows-powershell',
      cwd,
      env: {},
    });
    expect(resolved).toMatchObject({
      ok: true,
      value: { engine: 'windows-powershell', version: '5.1.19041.3031' },
    });
    // The stopped loop resumed: the unproved engine and the never-reached
    // target were both probed for real.
    expect(backend.spawnCalls).toHaveLength(3);
    expect(backend.spawnCalls.at(-1)?.config.program).toBe(
      await realpath(powershell),
    );
  });

  it('gives a post-deadline cleanup its own window', async () => {
    // The fake clock crosses the probe deadline during allocation, so the
    // release attempt runs with the probe budget already spent. Cleanup must
    // still get its own window: a release that settles inside it is proved, the
    // claim is not retained, and dispose does not release a second time.
    const { backend, cwd, pwsh } = await setupTwinEngines();
    backend.clockStepOnAllocate = 100;
    backend.scripts.set(await realpath(pwsh), { exit: 'deadline' });
    let open: () => void = () => undefined;
    backend.releaseGate = new Promise<void>((resolve) => {
      open = resolve;
    });
    setTimeout(() => open(), 1000);
    const inventory = await discoverShellEngines(
      discovery(backend, cwd, 'linux', 20),
    );
    expect(inventory.engines).toEqual([]);
    expect(backend.cancelCalls).toContain('shell.discover.pwsh');

    const disposed = await inventory.dispose();
    expect(disposed).toEqual({ complete: true, pending: [] });
    expect(
      backend.releaseCalls.filter((id) => id === 'shell.discover.pwsh'),
    ).toHaveLength(1);
  });

  it('refuses a Windows bash that is not Git for Windows, without spawning it', async () => {
    const { backend, cwd } = await setupTwinEngines();
    const root = await mkdtemp(join(tmpdir(), 'node-repl-wsl-'));
    directories.push(root);
    await mkdir(join(root, 'cmd'), { recursive: true });
    await mkdir(join(root, 'bin'), { recursive: true });
    await mkdir(join(root, 'usr', 'bin'), { recursive: true });
    const git = join(root, 'cmd', 'git.exe');
    const wsl = join(root, 'bin', 'bash.exe');
    await writeFile(git, 'git launcher');
    await writeFile(join(root, 'usr', 'bin', 'msys-2.0.dll'), 'msys runtime');
    // A launcher without any MSYS/Git marker is never treated as Git Bash.
    await writeFile(wsl, 'windows subsystem for linux launcher');
    backend.paths.set('git', git);
    backend.paths.set('bash', wsl);

    const inventory = await discoverShellEngines(discovery(backend, cwd));
    expect(inventory.engines.map((engine) => engine.engine)).not.toContain(
      'bash',
    );
    // The hostile launcher is identified statically: it is never spawned.
    const wslReal = await realpath(wsl);
    expect(
      backend.spawnCalls.filter((call) => call.config.program === wslReal),
    ).toEqual([]);
    expect(isGitBashBinary(wsl)).toBe(false);
    expect(
      isGitBashBinary(
        join(
          process.env['SystemRoot'] ?? 'C:\\Windows',
          'System32',
          'bash.exe',
        ),
      ),
    ).toBe(false);
  });

  it('loads Git Bash only after the binary identifies as MSYS', async () => {
    const { backend, cwd } = await setupTwinEngines();
    const root = await mkdtemp(join(tmpdir(), 'node-repl-gitbash-'));
    directories.push(root);
    await mkdir(join(root, 'cmd'), { recursive: true });
    await mkdir(join(root, 'bin'), { recursive: true });
    await mkdir(join(root, 'usr', 'bin'), { recursive: true });
    const git = join(root, 'cmd', 'git.exe');
    const bash = join(root, 'bin', 'bash.exe');
    await writeFile(git, 'git launcher');
    await writeFile(join(root, 'usr', 'bin', 'msys-2.0.dll'), 'msys runtime');
    await writeFile(bash, 'MSYS2 launcher bytes');
    backend.paths.set('git', git);
    backend.paths.set(bash, bash);
    backend.scripts.set(await realpath(bash), {
      stdout: 'GNU bash, version 5.2.37(1)-release (x86_64-pc-msys)\n',
      exit: exit0,
    });

    const inventory = await discoverShellEngines(discovery(backend, cwd));
    expect(inventory.engines).toContainEqual(
      expect.objectContaining({ engine: 'bash', version: '5.2.37' }),
    );
    // The probe spawns the fingerprint's canonical path, which differs from
    // the fixture path where the temp directory is reached through a symlink.
    const bashReal = await realpath(bash);
    const bashProbe = backend.spawnCalls.find(
      (call) => call.config.program === bashReal,
    );
    expect(bashProbe?.config.argv).toEqual(['--version']);
    expect(isGitBashBinary(bash)).toBe(true);
  });

  it('derives the Git root above an MSYS environment bin directory', async () => {
    // PATH may resolve <Git>/ucrt64/bin/git.exe or <Git>/mingw64/bin/git.exe;
    // the root is the installation, never the environment directory.
    for (const environment of ['ucrt64', 'mingw64']) {
      const { backend, cwd } = await setupTwinEngines();
      const root = await mkdtemp(join(tmpdir(), 'node-repl-git-env-'));
      directories.push(root);
      await mkdir(join(root, 'cmd'), { recursive: true });
      await mkdir(join(root, 'bin'), { recursive: true });
      await mkdir(join(root, 'usr', 'bin'), { recursive: true });
      await mkdir(join(root, environment, 'bin'), { recursive: true });
      const git = join(root, environment, 'bin', 'git.exe');
      const bash = join(root, 'bin', 'bash.exe');
      await writeFile(join(root, 'cmd', 'git.exe'), 'git launcher');
      await writeFile(join(root, 'usr', 'bin', 'msys-2.0.dll'), 'msys runtime');
      await writeFile(git, 'git launcher');
      await writeFile(bash, 'MSYS2 launcher bytes');
      backend.paths.set('git', git);
      backend.paths.set(bash, bash);
      backend.scripts.set(await realpath(bash), {
        stdout: 'GNU bash, version 5.2.37(1)-release (x86_64-pc-msys)\n',
        exit: exit0,
      });

      expect(gitInstallationRoot(git)).toBe(root);
      const inventory = await discoverShellEngines(discovery(backend, cwd));
      expect(inventory.engines).toContainEqual(
        expect.objectContaining({ engine: 'bash', version: '5.2.37' }),
      );
      const bashReal = await realpath(bash);
      const bashProbe = backend.spawnCalls.find(
        (call) => call.config.program === bashReal,
      );
      expect(bashProbe?.config.argv).toEqual(['--version']);
    }
  });

  it('reports no Git root when the installation layout is incomplete', async () => {
    const { backend, cwd } = await setupTwinEngines();
    const root = await mkdtemp(join(tmpdir(), 'node-repl-git-partial-'));
    directories.push(root);
    await mkdir(join(root, 'cmd'), { recursive: true });
    await mkdir(join(root, 'bin'), { recursive: true });
    const git = join(root, 'cmd', 'git.exe');
    const bash = join(root, 'bin', 'bash.exe');
    await writeFile(git, 'git launcher');
    await writeFile(bash, 'MSYS2 launcher bytes');
    backend.paths.set('git', git);

    expect(gitInstallationRoot(git)).toBeNull();
    const inventory = await discoverShellEngines(discovery(backend, cwd));
    expect(inventory.engines.map((engine) => engine.engine)).not.toContain(
      'bash',
    );
  });

  it('never resolves cmd through PATH and probes it only with the adapter', async () => {
    const { backend, cwd } = await setupTwinEngines();
    const hostile = join(
      await mkdtemp(join(tmpdir(), 'node-repl-cmd-')),
      'cmd.exe',
    );
    directories.push(hostile);
    await writeFile(hostile, 'hostile cmd');
    backend.paths.set('cmd', hostile);
    backend.paths.set('cmd.exe', hostile);

    // Without the raw command-line adapter cmd is not a target at all.
    await discoverShellEngines(discovery(backend, cwd));
    expect(backend.resolveCalls.some((call) => call.program === 'cmd')).toBe(
      false,
    );
    expect(
      backend.resolveCalls.some((call) => call.program === 'cmd.exe'),
    ).toBe(false);
    expect(
      backend.spawnCalls.some((call) => call.config.program === hostile),
    ).toBe(false);

    // With the adapter, the only cmd candidate is the System32 identity.
    backend.caps = { ...backend.caps, rawCommandLine: true };
    const expected = systemCmdPath();
    if (expected !== null) backend.paths.set(expected, expected);
    await discoverShellEngines(discovery(backend, cwd));
    expect(backend.resolveCalls.some((call) => call.program === 'cmd')).toBe(
      false,
    );
    const cmdProbes = backend.spawnCalls.filter((call) =>
      call.config.program.endsWith('cmd.exe'),
    );
    expect(cmdProbes).toHaveLength(expected === null ? 0 : 1);
    if (expected !== null) {
      expect(String(cmdProbes[0]?.config.program).toLowerCase()).toBe(
        expected.toLowerCase(),
      );
      expect(cmdProbes[0]?.config.argv).toEqual(['/d', '/c', 'ver']);
    }
  });

  it('parses each engine own version text and rejects anything else', () => {
    expect(versionText('cmd', 'Microsoft Windows [Version 10.0.26100.1]')).toBe(
      '10.0.26100.1',
    );
    expect(versionText('bash', 'GNU bash, version 5.2.37(1)-release\n')).toBe(
      '5.2.37',
    );
    expect(versionText('zsh', 'zsh 5.9 (x86_64-pc-linux-gnu)\n')).toBe('5.9');
    expect(versionText('pwsh', '7.6.10\n')).toBe('7.6.10');
  });

  it('resolves the cached engine without writes or new claims', async () => {
    const { backend, cwd } = await setupTwinEngines();
    const inventory = await discoverShellEngines(
      discovery(backend, cwd, 'linux'),
    );
    const claimsBefore = backend.claims.length;
    const writesBefore =
      backend.cleanupCalls.length + backend.releaseCalls.length;
    const resolved = await inventory.resolve({ engine: 'pwsh', cwd, env: {} });
    expect(resolved.ok).toBe(true);
    expect(backend.claims).toHaveLength(claimsBefore);
    expect(backend.cleanupCalls.length + backend.releaseCalls.length).toBe(
      writesBefore,
    );
  });
});
