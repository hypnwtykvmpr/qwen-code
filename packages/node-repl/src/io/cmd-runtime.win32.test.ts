/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

import {
  mkdir,
  mkdtemp,
  readdir,
  readFile,
  rm,
  writeFile,
} from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';

import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { cmdSpawnSpec, planCmdFile } from './cmd-runtime.js';
import type { IoSpec } from './types.js';
import { createDefaultLimits } from './limits.js';
import type { SpawnNormalizationInput } from './operations.js';
import type { Owner } from './types.js';

const control = vi.hoisted(() => ({
  gate: null as Promise<void> | null,
  gateCall: 0,
  calls: [] as Array<{ program: string; mode: string | undefined }>,
}));

vi.mock('./executable.js', async (importOriginal) => {
  const actual = await importOriginal<typeof import('./executable.js')>();
  return {
    ...actual,
    resolveExecutable: async (
      input: Parameters<typeof actual.resolveExecutable>[0],
    ) => {
      control.calls.push({ program: input.program, mode: input.mode });
      if (control.gate !== null && control.calls.length === control.gateCall) {
        await control.gate;
      }
      return actual.resolveExecutable(input);
    },
  };
});

const owner: Owner = {
  hostId: 'host',
  brokerInstance: 'broker',
  sessionId: 'session',
  generation: 1,
};
const requestId = `r1.1700000000000.${'e'.repeat(32)}`;
const limits = createDefaultLimits();
const roots: string[] = [];

beforeEach(() => {
  control.calls = [];
  control.gate = null;
  control.gateCall = 0;
});

afterEach(async () => {
  control.gate = null;
  control.gateCall = 0;
  for (const root of roots.splice(0)) {
    await rm(root, { recursive: true, force: true }).catch(() => undefined);
  }
});

async function fixture(): Promise<{
  root: string;
  bin: string;
  cmd: string;
  tool: string;
  base: Omit<SpawnNormalizationInput, 'spec'>;
}> {
  const root = await mkdtemp(path.join(os.tmpdir(), 'cmd-runtime-'));
  roots.push(root);
  const bin = path.join(root, 'bin');
  await mkdir(bin);
  const cmd = path.join(bin, 'cmd.exe');
  await writeFile(cmd, 'fixture; never executed');
  const tool = path.join(root, 'tool.cmd');
  await writeFile(tool, '@echo off\r\nexit /b 0\r\n');
  return {
    root,
    bin,
    cmd,
    tool,
    base: {
      owner,
      requestId,
      configVersion: 1,
      captureCwd: root,
      captureEnv: { Path: bin, ComSpec: cmd },
      limits,
      platform: 'win32' as NodeJS.Platform,
    },
  };
}

function cmdFile(spec: Record<string, unknown>) {
  return { kind: 'cmd-file', ...spec } as unknown as Extract<
    IoSpec,
    { kind: 'cmd-file' }
  >;
}

describe('command-file runtime', () => {
  it('plans a structured command line from captured cwd, environment and target', async () => {
    const f = await fixture();
    const result = await planCmdFile({
      ...f.base,
      captureEnv: { Path: `${f.bin};${f.root}`, ComSpec: f.cmd },
      spec: cmdFile({
        path: 'tool.cmd',
        args: ['a b', '%PATH%'],
        stdin: 'pipe',
      }),
    });
    if (!result.ok) throw result.error;
    const planned = result.value;
    expect(planned.target).toBe(path.resolve(f.tool));
    expect(planned.args).toEqual(['a b', '%PATH%']);
    expect(Object.isFrozen(planned.args)).toBe(true);
    expect(planned.normalized.program).toBe(path.resolve(f.cmd));
    expect(planned.normalized.argv).toEqual([]);
    expect(planned.normalized.cwd).toBe(path.resolve(f.root));
    expect(planned.normalized.stdin).toBe('pipe');
    expect(planned.normalized.env).toEqual({
      Path: `${f.bin};${f.root}`,
      ComSpec: f.cmd,
    });
    expect(Object.isFrozen(planned.normalized.env)).toBe(true);
    expect(planned.commandLine).toContain(`"${path.resolve(f.cmd)}"`);
    expect(planned.commandLine).toContain('/d /e:on /v:off /s /c');
    expect(planned.commandLine).toContain(`""${path.resolve(f.tool)}"`);
    expect(planned.commandLine).toContain('"%%cd:~,%PATH%%cd:~,%"');
    expect(control.calls).toEqual([
      { program: f.cmd, mode: undefined },
      { program: 'tool.cmd', mode: 'cmd-file' },
    ]);
  });

  it('keeps application stdin separate from the batch script and writes nothing', async () => {
    const f = await fixture();
    const payload = path.join(f.root, 'payload.txt');
    await writeFile(payload, 'payload bytes');
    const before = await readdir(f.root);
    const result = await planCmdFile({
      ...f.base,
      captureEnv: { Path: `${f.bin};${f.root}`, ComSpec: f.cmd },
      spec: cmdFile({ path: 'tool.cmd', stdin: { file: 'payload.txt' } }),
    });
    if (!result.ok) throw result.error;
    expect(result.value.normalized.stdin).toEqual({
      file: path.resolve(payload),
    });
    expect(result.value.commandLine).not.toContain('payload.txt');
    expect(await readFile(f.tool, 'utf8')).toBe('@echo off\r\nexit /b 0\r\n');
    expect(await readFile(payload, 'utf8')).toBe('payload bytes');
    expect(await readdir(f.root)).toEqual(before);
  });

  it('resolves the interpreter from captured PATH when ComSpec is absent', async () => {
    const f = await fixture();
    const result = await planCmdFile({
      ...f.base,
      captureEnv: { Path: f.bin },
      spec: cmdFile({ path: path.join(f.root, 'tool.cmd') }),
    });
    if (!result.ok) throw result.error;
    expect(result.value.normalized.program).toBe(path.resolve(f.cmd));
    expect(result.value.target).toBe(path.resolve(f.tool));
  });

  it('refuses a command-file interpreter instead of recursing into another batch', async () => {
    const f = await fixture();
    const shim = path.join(f.root, 'cmd-shim.cmd');
    await writeFile(shim, '@echo off\r\nexit /b 0\r\n');
    const result = await planCmdFile({
      ...f.base,
      captureEnv: { Path: f.bin, ComSpec: shim },
      spec: cmdFile({ path: 'tool.cmd' }),
    });
    expect(result.ok).toBe(false);
    if (!result.ok) expect(result.error.code).toBe('CMD_ADAPTER_REQUIRED');
    expect(control.calls).toHaveLength(1);
  });

  it('refuses an explicit non-batch target and a missing target', async () => {
    const f = await fixture();
    const exe = path.join(f.root, 'tool.exe');
    await writeFile(exe, 'fixture; never executed');
    const exeResult = await planCmdFile({
      ...f.base,
      captureEnv: { Path: `${f.bin};${f.root}`, ComSpec: f.cmd },
      spec: cmdFile({ path: 'tool.exe' }),
    });
    expect(exeResult.ok).toBe(false);
    if (!exeResult.ok) expect(exeResult.error.code).toBe('ARGUMENT_INVALID');

    const missing = await planCmdFile({
      ...f.base,
      captureEnv: { Path: `${f.bin};${f.root}`, ComSpec: f.cmd },
      spec: cmdFile({ path: 'absent.cmd' }),
    });
    expect(missing.ok).toBe(false);
    if (!missing.ok) expect(missing.error.code).toBe('PROGRAM_NOT_FOUND');
  });

  it('prefers the .cmd suffix for an extensionless target and resolves the dotted cwd form', async () => {
    const f = await fixture();
    const cmdTool = path.join(f.root, 'both.cmd');
    const batTool = path.join(f.root, 'both.bat');
    await writeFile(cmdTool, 'fixture; never executed');
    await writeFile(batTool, 'fixture; never executed');
    const env = { Path: `${f.bin};${f.root}`, ComSpec: f.cmd };
    const suffix = await planCmdFile({
      ...f.base,
      captureEnv: env,
      spec: cmdFile({ path: 'both' }),
    });
    if (!suffix.ok) throw suffix.error;
    expect(suffix.value.target).toBe(path.resolve(cmdTool));

    // Batch targets search the captured cwd before PATH; an explicit relative
    // spelling resolves to the same file.
    const bare = await planCmdFile({
      ...f.base,
      captureEnv: { Path: f.bin, ComSpec: f.cmd },
      spec: cmdFile({ path: 'tool.cmd' }),
    });
    expect(bare.ok).toBe(true);
    if (bare.ok) expect(bare.value.target).toBe(f.tool);
    const dotted = await planCmdFile({
      ...f.base,
      captureEnv: { Path: f.bin, ComSpec: f.cmd },
      spec: cmdFile({ path: `.${path.sep}tool.cmd` }),
    });
    if (!dotted.ok) throw dotted.error;
    expect(dotted.value.target).toBe(path.resolve(f.tool));
  });

  it('resolves Unicode executable directories and targets', async () => {
    const f = await fixture();
    const unicodeDir = path.join(f.root, 'λ bin');
    await mkdir(unicodeDir);
    const unicodeTool = path.join(unicodeDir, 'τool.cmd');
    await writeFile(unicodeTool, 'fixture; never executed');
    const result = await planCmdFile({
      ...f.base,
      captureEnv: { Path: `${f.bin};${unicodeDir}`, ComSpec: f.cmd },
      spec: cmdFile({ path: 'τool.cmd', args: ['漢字'] }),
    });
    if (!result.ok) throw result.error;
    expect(result.value.target).toBe(path.resolve(unicodeTool));
    expect(result.value.commandLine).toContain(path.resolve(unicodeTool));
    expect(result.value.commandLine).toContain('"漢字"');
  });

  it('refuses malformed specifications before any resolver call', async () => {
    const f = await fixture();
    const cases: Array<Record<string, unknown>> = [
      { path: '' },
      { path: 7 },
      { path: 'tool.cmd', args: 'not-an-array' },
      { path: 'tool.cmd', args: [7] },
    ];
    for (const spec of cases) {
      const result = await planCmdFile({
        ...f.base,
        spec: cmdFile(spec),
      });
      expect(result.ok).toBe(false);
      if (!result.ok) expect(result.error.code).toBe('ARGUMENT_INVALID');
    }
    expect(control.calls).toEqual([]);
    expect(cmdSpawnSpec(cmdFile({ path: 'tool.cmd' }), 'linux')).toMatchObject({
      ok: false,
      error: { code: 'CAPABILITY_UNAVAILABLE' },
    });
  });

  it('refuses NUL and line-break components instead of launching', async () => {
    const f = await fixture();
    const nul = await planCmdFile({
      ...f.base,
      spec: cmdFile({ path: 'tool.cmd', args: ['a\u0000b'] }),
    });
    expect(nul.ok).toBe(false);
    if (!nul.ok) expect(nul.error.code).toBe('ARGUMENT_NUL');

    const newline = await planCmdFile({
      ...f.base,
      captureEnv: { Path: `${f.bin};${f.root}`, ComSpec: f.cmd },
      spec: cmdFile({ path: 'tool.cmd', args: ['a\nb'] }),
    });
    expect(newline.ok).toBe(false);
    if (!newline.ok) expect(newline.error.code).toBe('ARGUMENT_INVALID');
  });

  it('resolves a relative target that carries a separator against the captured cwd', async () => {
    const f = await fixture();
    const sub = path.join(f.root, 'sub');
    await mkdir(sub);
    const nested = path.join(sub, 'nested.cmd');
    await writeFile(nested, 'fixture; never executed');
    const result = await planCmdFile({
      ...f.base,
      spec: cmdFile({ path: 'sub' + path.sep + 'nested.cmd' }),
    });
    if (!result.ok) throw result.error;
    expect(result.value.target).toBe(path.resolve(nested));
  });

  it('refuses a non-Windows platform before any resolver call', async () => {
    const f = await fixture();
    const result = await planCmdFile({
      ...f.base,
      platform: 'linux',
      spec: cmdFile({ path: 'tool.cmd' }),
    });
    expect(result).toMatchObject({
      ok: false,
      error: { code: 'CAPABILITY_UNAVAILABLE', capability: 'io.shell' },
    });
    expect(control.calls).toEqual([]);
  });

  it('bounds the encoded batch line after resolution', async () => {
    const f = await fixture();
    const result = await planCmdFile({
      ...f.base,
      captureEnv: { Path: `${f.bin};${f.root}`, ComSpec: f.cmd },
      spec: cmdFile({ path: 'tool.cmd', args: ['x'.repeat(9_000)] }),
    });
    expect(result.ok).toBe(false);
    if (!result.ok) expect(result.error.code).toBe('ARGUMENT_TOO_LONG');
    expect(control.calls).toHaveLength(2);
  });

  it('snapshots target and arguments before the first await', async () => {
    const f = await fixture();
    let release: () => void = () => undefined;
    control.gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    control.gateCall = 1;
    const spec = {
      kind: 'cmd-file' as const,
      path: 'tool.cmd',
      args: ['original'],
    };
    const pending = planCmdFile({
      ...f.base,
      captureEnv: { Path: `${f.bin};${f.root}`, ComSpec: f.cmd },
      spec: spec as never,
    });
    // Mutate every caller-owned input while the interpreter resolver is held.
    spec.path = 'absent.cmd';
    spec.args[0] = 'mutated';
    (spec as { env?: unknown }).env = { Path: '' };
    release();
    const result = await pending;
    if (!result.ok) throw result.error;
    expect(result.value.target).toBe(path.resolve(f.tool));
    expect(result.value.args).toEqual(['original']);
    expect(result.value.commandLine).toContain('"original"');
    expect(result.value.normalized.env['Path']).toBe(`${f.bin};${f.root}`);
  });

  it('bounds a held interpreter resolution with an uncertain expiry', async () => {
    const f = await fixture();
    control.gate = new Promise<void>(() => undefined);
    control.gateCall = 1;
    const started = performance.now();
    const result = await planCmdFile({
      ...f.base,
      spec: cmdFile({ path: 'tool.cmd', deadlineMs: 40 }),
    });
    expect(result.ok).toBe(false);
    if (!result.ok) {
      expect(result.error).toMatchObject({
        code: 'DEADLINE_EXPIRED',
        retryable: true,
        certainty: 'uncertain',
      });
    }
    expect(performance.now() - started).toBeLessThan(2_000);
    expect(control.calls).toHaveLength(1);
  });

  it('bounds a held target resolution after the interpreter resolved', async () => {
    const f = await fixture();
    control.gate = new Promise<void>(() => undefined);
    control.gateCall = 2;
    const result = await planCmdFile({
      ...f.base,
      captureEnv: { Path: `${f.bin};${f.root}`, ComSpec: f.cmd },
      spec: cmdFile({ path: 'tool.cmd', deadlineMs: 40 }),
    });
    expect(result.ok).toBe(false);
    if (!result.ok) expect(result.error.code).toBe('DEADLINE_EXPIRED');
    expect(control.calls.map((call) => call.mode)).toEqual([
      undefined,
      'cmd-file',
    ]);
  });
});
