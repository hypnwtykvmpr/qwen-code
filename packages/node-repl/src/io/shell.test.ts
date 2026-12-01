/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

import { mkdir, mkdtemp, readFile, rm, stat, unlink } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { basename, dirname, join, resolve } from 'node:path';

import { afterEach, describe, expect, it } from 'vitest';

import { createDefaultLimits } from './limits.js';
import { normalizeSpawn } from './operations.js';
import {
  cmdFileInvocationRequirement,
  planShell,
  type PlannedShell,
  type ShellCapture,
  type ShellPlanInput,
  type ShellProcessSettlement,
} from './shell.js';
import type { Owner, ShellSpec } from './types.js';
import { shellSpawnSpec } from './shell-runtime.js';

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

async function captureDir(): Promise<string> {
  const directory = await mkdtemp(join(tmpdir(), 'node-repl-shell-test-'));
  directories.push(directory);
  return directory;
}

async function operationDir(): Promise<string> {
  const directory = join(await captureDir(), 'operation');
  await mkdir(directory, { recursive: true });
  return directory;
}

function engineFor(engine: ShellSpec['engine'], platform: NodeJS.Platform) {
  return {
    engine,
    path: resolve(tmpdir(), `fake-${engine}-engine`),
    version: '1.2.3',
    platform,
  };
}

function planInput(
  spec: ShellSpec,
  capture: ShellCapture,
  operationDirectory: string,
  faults?: ShellPlanInput['faults'],
): ShellPlanInput {
  return {
    operationId: 'op-1',
    operationDirectory,
    requestId: 'r1.1760000000000.0123456789abcdef0123456789abcdef',
    configVersion: 1,
    engine: engineFor(
      spec.engine,
      spec.engine === 'cmd' || spec.engine === 'windows-powershell'
        ? 'win32'
        : 'linux',
    ),
    capture,
    spec,
    ...(faults === undefined ? {} : { faults }),
  };
}

function planFor(
  spec: ShellSpec,
  capture: ShellCapture,
  operationDirectory: string,
  faults?: ShellPlanInput['faults'],
): PlannedShell {
  const result = planShell(
    planInput(spec, capture, operationDirectory, faults),
  );
  if (!result.ok) throw result.error;
  return result.value;
}

function thrownCode(call: () => unknown): string | null {
  try {
    call();
    return null;
  } catch (error) {
    if (
      typeof error === 'object' &&
      error !== null &&
      'code' in error &&
      typeof (error as { code?: unknown }).code === 'string'
    ) {
      return (error as { code: string }).code;
    }
    return null;
  }
}

const settled: ShellProcessSettlement = {
  kind: 'cleanup-proved',
  cleanup: {
    scope: 'job',
    complete: true,
    certainty: 'proved',
    pending: [],
  },
};

describe('shell planning', () => {
  it.each([
    { mode: 'script' as const, stdin: undefined, expected: 'closed' },
    { mode: 'terminal' as const, stdin: undefined, expected: 'pipe' },
    { mode: 'terminal' as const, stdin: 'closed' as const, expected: 'closed' },
    { mode: 'terminal' as const, stdin: 'pipe' as const, expected: 'pipe' },
    {
      mode: 'terminal' as const,
      stdin: { file: 'payload.bin' },
      expected: { file: 'payload.bin' },
    },
  ])(
    'preserves shell mode and its input default: $mode / $stdin',
    ({ mode, stdin, expected }) => {
      const spec: ShellSpec = {
        engine: 'pwsh',
        script: 'Write-Output ok',
        mode,
        ...(stdin === undefined ? {} : { stdin }),
        ...(mode === 'terminal' ? { interactive: true } : {}),
      };
      const shape = shellSpawnSpec({ kind: 'shell', ...spec });
      expect(shape.ok).toBe(true);
      if (!shape.ok) throw shape.error;
      expect(shape.value.mode).toBe(mode === 'terminal' ? 'terminal' : 'bytes');
      const planned = planFor(
        spec,
        { owner, cwd: tmpdir(), env: {}, limits },
        resolve(tmpdir(), 'shell-pure-plan'),
      );
      expect(planned.stdin).toEqual(expected);
      expect(planned.mode).toBe(mode);
    },
  );

  it('is pure and returns the stable owned script path before any write', async () => {
    const cwd = await captureDir();
    const missing = join(cwd, 'not-created', 'operation');
    const capture: ShellCapture = { owner, cwd, env: {}, limits };
    const plan = planFor(
      { engine: 'bash', script: 'echo ok', mode: 'script' },
      capture,
      missing,
    );
    expect(dirname(plan.script.path)).toBe(missing);
    expect(basename(plan.script.path)).toMatch(/^shell-[0-9a-f]{32}\.sh$/);
    const replay = planFor(
      { engine: 'bash', script: 'echo ok', mode: 'script' },
      capture,
      missing,
    );
    expect(replay.script.path).toBe(plan.script.path);
    await expect(stat(plan.script.path)).rejects.toMatchObject({
      code: 'ENOENT',
    });
    await expect(stat(missing)).rejects.toMatchObject({ code: 'ENOENT' });

    const materialized = await plan.materialize();
    expect(materialized).toMatchObject({
      ok: false,
      error: { code: 'INTERNAL' },
    });
  });

  it('hashes an opaque operation id so it cannot escape the directory', async () => {
    const capture: ShellCapture = {
      owner,
      cwd: await captureDir(),
      env: {},
      limits,
    };
    const directory = await operationDir();
    const plan = planShell({
      ...planInput(
        { engine: 'bash', script: 'echo ok', mode: 'script' },
        capture,
        directory,
      ),
      operationId: '../escape',
    });
    if (!plan.ok) throw plan.error;
    expect(dirname(plan.value.script.path)).toBe(directory);
    expect(basename(plan.value.script.path)).toMatch(
      /^shell-[0-9a-f]{32}\.sh$/,
    );
  });

  it('delivers Windows PowerShell 5.1 as an owned UTF-8 BOM file', async () => {
    const cwd = await captureDir();
    const capture: ShellCapture = {
      owner,
      cwd,
      env: { Path: resolve(tmpdir(), 'base'), KEEP: '1' },
      limits,
    };
    const plan = planFor(
      {
        engine: 'windows-powershell',
        script: 'Write-Output "hello"',
        mode: 'script',
        cwd: 'work',
        env: { path: resolve(tmpdir(), 'patched'), DROP: null },
        stdin: 'pipe',
      },
      capture,
      await operationDir(),
    );
    expect(plan.decoder).toBe('system-codepage');
    expect(plan.profile).toBe(false);
    expect(plan.interactive).toBe(false);
    expect(plan.cwd).toBe(resolve(cwd, 'work'));
    expect(plan.stdin).toBe('pipe');
    expect(plan.invocation.kind).toBe('argv');
    if (plan.invocation.kind !== 'argv') throw new Error('expected argv');
    expect(plan.invocation.program).toBe(plan.enginePath);
    expect(plan.invocation.argv).toEqual([
      '-NoProfile',
      '-File',
      plan.script.path,
    ]);
    expect(plan.invocation.argvParser).toBe('crt');
    expect(
      Object.keys(plan.env).filter((key) => key.toUpperCase() === 'PATH'),
    ).toHaveLength(1);
    expect(plan.env['path']).toBe(resolve(tmpdir(), 'patched'));
    expect(plan.env['DROP']).toBeUndefined();
    expect(plan.env['KEEP']).toBe('1');
    expect(plan.script.encoding).toBe('utf-8-bom');

    const materialized = await plan.materialize();
    if (!materialized.ok) throw materialized.error;
    expect(materialized.value.created).toBe(true);
    expect(materialized.value.sha256).toBe(plan.script.sha256);
    const bytes = await readFile(plan.script.path);
    expect([...bytes.subarray(0, 3)]).toEqual([0xef, 0xbb, 0xbf]);
    expect(bytes.subarray(3).toString('utf8')).toBe('Write-Output "hello"');
    expect(plan.script.bytes).toBe(bytes.length);

    const cleanup = await plan.cleanup(settled);
    expect(cleanup).toMatchObject({ removed: true, pending: false });
    await expect(readFile(plan.script.path)).rejects.toMatchObject({
      code: 'ENOENT',
    });
    const again = await plan.cleanup(settled);
    expect(again).toMatchObject({ removed: false, pending: false });
    const resurrect = await plan.materialize();
    expect(resurrect).toMatchObject({
      ok: false,
      error: { code: 'OPERATION_TERMINAL' },
    });
  });

  it('adopts an identical retained script instead of rewriting it', async () => {
    const cwd = await captureDir();
    const capture: ShellCapture = { owner, cwd, env: {}, limits };
    const directory = await operationDir();
    const spec: ShellSpec = {
      engine: 'bash',
      script: 'echo retained',
      mode: 'script',
    };
    const first = planFor(spec, capture, directory);
    const firstResult = await first.materialize();
    if (!firstResult.ok) throw firstResult.error;
    expect(firstResult.value.created).toBe(true);
    const before = await stat(first.script.path);

    // A retained retry re-plans the same operation; materialize must join the
    // existing exact script instead of creating new work.
    const second = planFor(spec, capture, directory);
    const secondResult = await second.materialize();
    if (!secondResult.ok) throw secondResult.error;
    expect(secondResult.value.created).toBe(false);
    expect(secondResult.value.sha256).toBe(first.script.sha256);
    const after = await stat(second.script.path);
    expect(after.mtimeMs).toBe(before.mtimeMs);

    const repeated = await second.materialize();
    if (!repeated.ok) throw repeated.error;
    expect(repeated.value.created).toBe(false);

    const conflicting = planFor(
      { engine: 'bash', script: 'echo different', mode: 'script' },
      capture,
      directory,
    );
    const conflict = await conflicting.materialize();
    expect(conflict).toMatchObject({
      ok: false,
      error: { code: 'REQUEST_CONFLICT' },
    });
    expect(await readFile(first.script.path, 'utf8')).toBe('echo retained');
    await first.cleanup(settled);
  });

  it('keeps pwsh UTF-8 without a BOM and honours profile/interactive controls', async () => {
    const capture: ShellCapture = {
      owner,
      cwd: await captureDir(),
      env: {},
      limits,
    };
    const plan = planFor(
      {
        engine: 'pwsh',
        script: 'param()',
        mode: 'terminal',
        profile: true,
        interactive: true,
      },
      capture,
      await operationDir(),
    );
    expect(plan.decoder).toBe('utf-8');
    expect(plan.script.encoding).toBe('utf-8');
    if (plan.invocation.kind !== 'argv') throw new Error('expected argv');
    expect(plan.invocation.argv).toEqual([
      '-NoExit',
      '-File',
      plan.script.path,
    ]);
    const materialized = await plan.materialize();
    if (!materialized.ok) throw materialized.error;
    const bytes = await readFile(plan.script.path);
    expect(bytes[0]).not.toBe(0xef);
    await plan.cleanup(settled);
  });

  it('removes BASH_ENV for profile:false and keeps it for profile:true', async () => {
    const cwd = await captureDir();
    const capture: ShellCapture = {
      owner,
      cwd,
      env: { BASH_ENV: resolve(tmpdir(), '.bash_env'), KEEP: '1' },
      limits,
    };
    const directory = await operationDir();
    const off = planFor(
      { engine: 'bash', script: 'echo ok', mode: 'script' },
      capture,
      directory,
    );
    if (off.invocation.kind !== 'argv') throw new Error('expected argv');
    expect(off.invocation.argv).toEqual([
      '--noprofile',
      '--norc',
      off.script.path,
    ]);
    expect(off.invocation.argvParser).toBe('direct-exec');
    expect(off.env['BASH_ENV']).toBeUndefined();
    expect(off.env['KEEP']).toBe('1');

    const on = planFor(
      { engine: 'bash', script: 'echo ok', mode: 'script', profile: true },
      capture,
      directory,
    );
    if (on.invocation.kind !== 'argv') throw new Error('expected argv');
    expect(on.invocation.argv).toEqual([on.script.path]);
    expect(on.env['BASH_ENV']).toBe(resolve(tmpdir(), '.bash_env'));
  });

  it('uses -f for zsh and -i only in terminal mode', async () => {
    const capture: ShellCapture = {
      owner,
      cwd: await captureDir(),
      env: {},
      limits,
    };
    const plan = planFor(
      {
        engine: 'zsh',
        script: 'print ok',
        mode: 'terminal',
        interactive: true,
      },
      capture,
      await operationDir(),
    );
    if (plan.invocation.kind !== 'argv') throw new Error('expected argv');
    expect(plan.invocation.argv).toEqual(['-f', '-i', plan.script.path]);
  });

  it('applies POSIX sh interactive flags and rejects a profile', async () => {
    const capture: ShellCapture = {
      owner,
      cwd: await captureDir(),
      env: {},
      limits,
    };
    const directory = await operationDir();
    const plan = planFor(
      { engine: 'sh', script: 'echo ok', mode: 'terminal', interactive: true },
      { ...capture, env: { ENV: resolve(tmpdir(), '.profile'), KEEP: '1' } },
      directory,
    );
    if (plan.invocation.kind !== 'argv') throw new Error('expected argv');
    expect(plan.invocation.argv).toEqual(['-i', plan.script.path]);
    expect(plan.env['ENV']).toBeUndefined();
    expect(plan.env['KEEP']).toBe('1');

    const result = planShell({
      ...planInput(
        { engine: 'sh', script: 'echo ok', mode: 'script', profile: true },
        capture,
        directory,
      ),
    });
    expect(result).toMatchObject({
      ok: false,
      error: { code: 'ARGUMENT_INVALID' },
    });
  });

  it('requires a raw command line for cmd and writes only the .cmd file', async () => {
    const capture: ShellCapture = {
      owner,
      cwd: await captureDir(),
      env: { ComSpec: resolve(tmpdir(), 'cmd.exe') },
      limits,
    };
    const plan = planFor(
      { engine: 'cmd', script: 'echo ok', mode: 'script' },
      capture,
      await operationDir(),
    );
    expect(plan.decoder).toBe('system-codepage');
    expect(plan.invocation.kind).toBe('raw-command-line-required');
    if (plan.invocation.kind !== 'raw-command-line-required') {
      throw new Error('expected a raw-command-line requirement');
    }
    expect(plan.invocation.seam.commandLine).toBeNull();
    expect(plan.invocation.seam.argvParser).toBe('crt');
    expect(plan.script.path.endsWith('.cmd')).toBe(true);
    const materialized = await plan.materialize();
    if (!materialized.ok) throw materialized.error;
    expect(await readFile(plan.script.path, 'utf8')).toBe('echo ok');
    await plan.cleanup(settled);
  });

  it('creates large sources as files, never as argv or environment text', async () => {
    const capture: ShellCapture = {
      owner,
      cwd: await captureDir(),
      env: {},
      limits,
    };
    const marker = '# large-fixture-marker';
    const scriptText = marker + '\n' + '#'.repeat(200_000);
    const plan = planFor(
      { engine: 'bash', script: scriptText, mode: 'script' },
      capture,
      await operationDir(),
    );
    if (plan.invocation.kind !== 'argv') throw new Error('expected argv');
    expect(JSON.stringify(plan.invocation.argv)).not.toContain(marker);
    expect(JSON.stringify(plan.env)).not.toContain(marker);
    expect(plan.invocation.argv).toContain(plan.script.path);
    expect(plan.script.bytes).toBe(Buffer.byteLength(scriptText));
    const materialized = await plan.materialize();
    if (!materialized.ok) throw materialized.error;
    expect(await readFile(plan.script.path, 'utf8')).toBe(scriptText);
    await plan.cleanup(settled);
  });

  it('keeps payload stdin separate from the script and validates it', async () => {
    const cwd = await captureDir();
    const stdinPath = resolve(cwd, 'payload.txt');
    const capture: ShellCapture = { owner, cwd, env: {}, limits };
    const directory = await operationDir();
    const plan = planFor(
      {
        engine: 'bash',
        script: 'cat',
        mode: 'script',
        stdin: { file: stdinPath },
      },
      capture,
      directory,
    );
    expect(plan.stdin).toEqual({ file: stdinPath });
    expect(plan.script.path).not.toBe(stdinPath);

    const nul = planShell(
      planInput(
        {
          engine: 'bash',
          script: 'cat',
          mode: 'script',
          stdin: { file: 'a\0b' },
        },
        capture,
        directory,
      ),
    );
    expect(nul).toMatchObject({ ok: false, error: { code: 'ARGUMENT_NUL' } });
  });

  it('refuses cleanup before settlement, before materialization, and on tampering', async () => {
    const capture: ShellCapture = {
      owner,
      cwd: await captureDir(),
      env: {},
      limits,
    };
    const directory = await operationDir();
    const early = planFor(
      { engine: 'bash', script: 'echo ok', mode: 'script' },
      capture,
      directory,
    );
    const beforeMaterialize = await early.cleanup(settled);
    expect(beforeMaterialize).toMatchObject({
      removed: false,
      pending: false,
      reason: 'not-materialized',
    });
    // Cleanup fences any later materialization, so a late file cannot appear.
    const late = await early.materialize();
    expect(late).toMatchObject({
      ok: false,
      error: { code: 'OPERATION_TERMINAL' },
    });

    const plan = planFor(
      { engine: 'bash', script: 'echo ok', mode: 'script' },
      capture,
      directory,
    );
    const materialized = await plan.materialize();
    if (!materialized.ok) throw materialized.error;
    // A direct exit observation is not cleanup proof and is not accepted by the
    // settlement type at all.
    const directExit = await plan.cleanup({
      // @ts-expect-error a direct exit observation is not cleanup proof
      settled: true,
      proof: 'exit-observed',
    });
    expect(directExit).toMatchObject({
      removed: false,
      pending: true,
      reason: 'cleanup-not-proved',
    });
    const unproved = await plan.cleanup({
      kind: 'cleanup-proved',
      cleanup: {
        scope: 'job',
        complete: false,
        certainty: 'uncertain',
        pending: ['child'],
      },
    });
    expect(unproved).toMatchObject({
      removed: false,
      pending: true,
      reason: 'cleanup-not-proved',
    });
    expect(await readFile(plan.script.path, 'utf8')).toBe('echo ok');

    await unlink(plan.script.path);
    await mkdir(plan.script.path);
    const tampered = await plan.cleanup(settled);
    expect(tampered).toMatchObject({
      removed: false,
      pending: true,
      reason: 'not-a-file',
    });
    await rm(plan.script.path, { recursive: true, force: true });
  });

  it('keeps a writer owned after its file identity is already known', async () => {
    let unblock!: () => void;
    let began!: () => void;
    const gate = new Promise<void>((resolve) => {
      unblock = resolve;
    });
    const started = new Promise<void>((resolve) => {
      began = resolve;
    });
    const plan = planFor(
      { engine: 'bash', script: 'echo delayed', mode: 'script' },
      { owner, cwd: await captureDir(), env: {}, limits },
      await operationDir(),
      {
        beforeWrite: async () => {
          began();
          await gate;
        },
      },
    );
    const writing = plan.materialize();
    await started;
    const pending = await plan.cleanup(settled);
    expect(pending).toMatchObject({
      pending: true,
      reason: 'materialization-in-flight',
    });
    expect((await stat(plan.script.path)).isFile()).toBe(true);
    unblock();
    expect((await writing).ok).toBe(true);
    expect(await plan.cleanup(settled)).toMatchObject({ pending: false });
    await expect(stat(plan.script.path)).rejects.toMatchObject({
      code: 'ENOENT',
    });
  });

  it('retains one cleanup job across an in-flight materialization', async () => {
    const capture: ShellCapture = {
      owner,
      cwd: await captureDir(),
      env: {},
      limits,
    };
    const plan = planFor(
      { engine: 'bash', script: 'echo late', mode: 'script' },
      capture,
      await operationDir(),
    );
    const materializing = plan.materialize();
    const first = await plan.cleanup(settled);
    // The observer is bounded; the retained job may still be materializing.
    expect(['materialization-in-flight', 'cleanup-in-flight', null]).toContain(
      first.reason,
    );

    const result = await materializing;
    if (!result.ok) throw result.error;
    for (let attempt = 0; attempt < 40; attempt += 1) {
      const observed = await plan.cleanup(settled);
      if (!observed.pending) break;
      await new Promise((resolve) => setTimeout(resolve, 25));
    }
    await expect(stat(plan.script.path)).rejects.toMatchObject({
      code: 'ENOENT',
    });
    const late = await plan.materialize();
    expect(late).toMatchObject({
      ok: false,
      error: { code: 'OPERATION_TERMINAL' },
    });
  });

  it('retries a settled pending cleanup instead of reusing that result', async () => {
    const capture: ShellCapture = {
      owner,
      cwd: await captureDir(),
      env: {},
      limits,
    };
    const plan = planFor(
      { engine: 'bash', script: 'echo retry', mode: 'script' },
      capture,
      await operationDir(),
    );
    const materialized = await plan.materialize();
    if (!materialized.ok) throw materialized.error;
    await unlink(plan.script.path);
    await mkdir(plan.script.path);

    const first = await plan.cleanup(settled);
    expect(first).toMatchObject({ pending: true, reason: 'not-a-file' });

    // Remove the tampering; a settled pending cleanup must be retried, not
    // reused. The retry observes exact absence.
    await rm(plan.script.path, { recursive: true, force: true });
    const retry = await plan.cleanup(settled);
    expect(retry).toMatchObject({
      removed: false,
      pending: false,
      reason: null,
    });
  });

  it('tracks creation uncertainty when the opened handle identity is unobservable', async () => {
    const capture: ShellCapture = {
      owner,
      cwd: await captureDir(),
      env: {},
      limits,
    };
    const plan = planFor(
      { engine: 'bash', script: 'echo uncertain', mode: 'script' },
      capture,
      await operationDir(),
      { stat: 'fail' },
    );
    const materialized = await plan.materialize();
    expect(materialized).toMatchObject({
      ok: false,
      error: { code: 'INTERNAL' },
    });
    const cleanup = await plan.cleanup({ kind: 'never-dispatched' });
    expect(cleanup).toMatchObject({
      removed: false,
      pending: true,
      reason: 'identity-unknown',
    });
    // The file was created and is never removed by path alone.
    await expect(stat(plan.script.path)).resolves.toBeTruthy();
  });

  it('removes a known partial on write/close failure but retains an unknown one', async () => {
    const capture: ShellCapture = {
      owner,
      cwd: await captureDir(),
      env: {},
      limits,
    };
    const directory = await operationDir();
    const writeFailure = planFor(
      { engine: 'bash', script: 'echo partial', mode: 'script' },
      capture,
      directory,
      { write: 'fail' },
    );
    expect(await writeFailure.materialize()).toMatchObject({
      ok: false,
      error: { code: 'INTERNAL' },
    });
    const known = await writeFailure.cleanup({ kind: 'never-dispatched' });
    expect(known.pending).toBe(false);
    await expect(stat(writeFailure.script.path)).rejects.toMatchObject({
      code: 'ENOENT',
    });

    const obscure = planFor(
      { engine: 'bash', script: 'echo hidden', mode: 'script' },
      capture,
      await operationDir(),
      { stat: 'fail', write: 'fail' },
    );
    expect(await obscure.materialize()).toMatchObject({ ok: false });
    const unknown = await obscure.cleanup({ kind: 'never-dispatched' });
    expect(unknown).toMatchObject({
      removed: false,
      pending: true,
      reason: 'identity-unknown',
    });
    await expect(stat(obscure.script.path)).resolves.toBeTruthy();

    const closeFailure = planFor(
      { engine: 'bash', script: 'echo close', mode: 'script' },
      capture,
      await operationDir(),
      { close: 'fail' },
    );
    expect(await closeFailure.materialize()).toMatchObject({ ok: false });
    const closed = await closeFailure.cleanup(settled);
    expect(closed.pending).toBe(false);
    await expect(stat(closeFailure.script.path)).rejects.toMatchObject({
      code: 'ENOENT',
    });
  });

  it('validates structural options and the operation identity before any write', async () => {
    const capture: ShellCapture = {
      owner,
      cwd: await captureDir(),
      env: {},
      limits,
    };
    const directory = await operationDir();
    const base = planInput(
      { engine: 'bash', script: 'x', mode: 'script' },
      capture,
      directory,
    );
    const invalid: Array<{
      input: ShellPlanInput;
      code: string;
    }> = [
      {
        input: { ...base, operationDirectory: 'relative' },
        code: 'ARGUMENT_INVALID',
      },
      {
        input: { ...base, engine: engineFor('zsh', 'linux') },
        code: 'ARGUMENT_INVALID',
      },
      {
        input: {
          ...base,
          engine: { ...engineFor('bash', 'linux'), path: 'relative-engine' },
        },
        code: 'ARGUMENT_INVALID',
      },
      {
        input: {
          ...base,
          spec: {
            engine: 'bash',
            script: 'x',
            mode: 'script',
            interactive: true,
          },
        },
        code: 'ARGUMENT_INVALID',
      },
      {
        input: {
          ...base,
          engine: engineFor('cmd', 'win32'),
          spec: { engine: 'cmd', script: 'x', mode: 'script', profile: true },
        },
        code: 'ARGUMENT_INVALID',
      },
      {
        input: {
          ...base,
          engine: engineFor('windows-powershell', 'linux'),
          spec: {
            engine: 'windows-powershell',
            script: 'x',
            mode: 'script',
          },
        },
        code: 'CAPABILITY_UNAVAILABLE',
      },
    ];
    for (const { input, code } of invalid) {
      expect(planShell(input)).toMatchObject({
        ok: false,
        error: { code },
      });
    }
  });

  it('reports a typed cmdFile command-line seam and validates argument shape', () => {
    const seam = cmdFileInvocationRequirement(
      { path: resolve(tmpdir(), 'shim.cmd'), args: ['', 'a b'] },
      resolve(tmpdir(), 'cmd.exe'),
    );
    expect(seam).toMatchObject({
      method: 'spawn-command-line',
      argvParser: 'crt',
      commandLine: null,
      requirement: 'cmd-c-parsing',
    });
    const cases: Array<[() => unknown, string]> = [
      [
        () =>
          cmdFileInvocationRequirement(
            { path: 'x.cmd', args: 'not-an-array' as never },
            'cmd.exe',
          ),
        'ARGUMENT_INVALID',
      ],
      [
        () =>
          cmdFileInvocationRequirement(
            { path: 'x.cmd', args: [1] as never },
            'cmd.exe',
          ),
        'ARGUMENT_INVALID',
      ],
      [
        () => cmdFileInvocationRequirement({ path: 'x.cmd' }, 7 as never),
        'ARGUMENT_INVALID',
      ],
      [
        () =>
          cmdFileInvocationRequirement(
            { path: 'x.cmd', args: ['a\0b'] },
            'cmd.exe',
          ),
        'ARGUMENT_NUL',
      ],
      [
        () => cmdFileInvocationRequirement({ path: 'x\0y.cmd' }, 'cmd.exe'),
        'ARGUMENT_NUL',
      ],
    ];
    for (const [call, code] of cases) {
      expect(thrownCode(call)).toBe(code);
    }
  });
});

describe('shell spec delivery', () => {
  it('carries the declared lifetime and output into the normalized spawn', () => {
    const shape = shellSpawnSpec({
      kind: 'shell',
      engine: 'bash',
      script: 'echo hello',
      mode: 'script',
      lifetime: 'cell',
      output: {
        capture: 'artifact',
        previewBytes: 512,
        digest: 'sha-256',
        lineTimestamps: 'observed',
      },
    });
    expect(shape.ok).toBe(true);
    if (!shape.ok) return;
    expect(shape.value.lifetime).toBe('cell');
    expect(shape.value.output).toEqual({
      capture: 'artifact',
      previewBytes: 512,
      digest: 'sha-256',
      lineTimestamps: 'observed',
    });

    const normalized = normalizeSpawn({
      owner,
      requestId: 'r1.1760000000000.0123456789abcdef0123456789abcdef',
      configVersion: 1,
      captureCwd: resolve(tmpdir()),
      spec: shape.value,
      limits,
      cellBinding: true,
      platform: 'linux',
    });
    expect(normalized.ok).toBe(true);
    if (!normalized.ok) return;
    expect(normalized.value.lifetime).toBe('cell');
    expect(normalized.value.output).toEqual({
      capture: 'artifact',
      previewBytes: 512,
      digest: 'sha-256',
      lineTimestamps: 'observed',
    });
    expect(normalized.value.capturePolicy).toEqual({
      capture: 'artifact',
      previewBytes: 512,
      tee: [],
      digest: true,
      timing: 'observed',
    });
  });
});
