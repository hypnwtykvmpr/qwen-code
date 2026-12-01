import { chmod, mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { afterEach, expect, it } from 'vitest';
import { resolveExecutable } from './executable.js';

const roots: string[] = [];
afterEach(async () => {
  for (const root of roots.splice(0))
    await rm(root, { recursive: true, force: true });
});
async function fixture() {
  const root = await mkdtemp(path.join(os.tmpdir(), 'executable-resolution-'));
  roots.push(root);
  const bin = path.join(root, 'bin with spaces');
  await mkdir(bin);
  const name = process.platform === 'win32' ? 'probe.exe' : 'probe';
  const program = path.join(bin, name);
  await writeFile(program, 'fixture; never executed');
  await chmod(program, 0o755);
  return { root, bin, name, program };
}

it('resolves solely against captured PATH and cwd without invoking a shell', async () => {
  const f = await fixture();
  const env: Record<string, string> =
    process.platform === 'win32' ? { Path: f.bin } : { PATH: f.bin };
  expect(
    await resolveExecutable({ program: 'probe', cwd: f.root, env }),
  ).toEqual({ path: f.program, error: null });
  expect(
    await resolveExecutable({
      program: path.join('bin with spaces', f.name),
      cwd: f.root,
      env: {},
    }),
  ).toEqual({ path: f.program, error: null });
  expect(
    (
      await resolveExecutable({
        program: 'probe; echo unexpected',
        cwd: f.root,
        env,
      })
    ).error?.code,
  ).toBe('PROGRAM_NOT_FOUND');
  expect(
    (await resolveExecutable({ program: 'probe', cwd: f.root, env: {} })).error
      ?.code,
  ).toBe('PROGRAM_NOT_FOUND');
});

it('rejects invalid and unbounded search input before any process effect', async () => {
  const f = await fixture();
  expect(
    (
      await resolveExecutable({
        program: 'probe',
        cwd: f.root,
        env: { PATH: 'x'.repeat(1_048_577) },
      })
    ).error?.code,
  ).toBe('RESOURCE_LIMIT');
  expect(
    (
      await resolveExecutable({
        program: 'probe',
        cwd: f.root,
        env: { PATH: 'x\0y' },
      })
    ).error?.code,
  ).toBe('ARGUMENT_INVALID');
  expect(
    (await resolveExecutable({ program: 'probe', cwd: 'relative', env: {} }))
      .error?.code,
  ).toBe('ARGUMENT_INVALID');
});

it('never resolves a direct-mode program through cwd by way of PATH', async () => {
  const f = await fixture();
  // The decoy lives only in the captured cwd: any resolution that finds it
  // used the cwd through an empty or relative PATH entry, which direct mode
  // must never do.
  const decoyName = process.platform === 'win32' ? 'decoy.exe' : 'decoy';
  const decoy = path.join(f.root, decoyName);
  await writeFile(decoy, 'decoy; never executed');
  await chmod(decoy, 0o755);
  const key = process.platform === 'win32' ? 'Path' : 'PATH';
  const delimiter = path.delimiter;
  const cases: Array<[string, string]> = [
    ['trailing separator', `${f.bin}${delimiter}`],
    ['double separator', `${delimiter}${delimiter}`],
    ['dot entry', `.${delimiter}${f.bin}`],
    ['empty PATH', ''],
    ['relative entry', `bin with spaces${delimiter}${f.bin}`],
  ];
  for (const [label, value] of cases) {
    const result = await resolveExecutable({
      program: 'decoy',
      cwd: f.root,
      env: { [key]: value },
    });
    expect(
      result.error?.code,
      `${label}: the cwd decoy is never a resolution result`,
    ).toBe('PROGRAM_NOT_FOUND');
    expect(result.path, label).toBeNull();
  }
  // The absolute entries in the same values still resolve the real program.
  for (const [, value] of [cases[0], cases[2], cases[4]]) {
    const result = await resolveExecutable({
      program: f.name.replace(/\.exe$/, ''),
      cwd: f.root,
      env: { [key]: value },
    });
    expect(result.error).toBeNull();
    expect(result.path).toBe(f.program);
  }
});
