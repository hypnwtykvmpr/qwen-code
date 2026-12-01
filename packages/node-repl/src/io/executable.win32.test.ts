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

async function searchFixture() {
  const root = await mkdtemp(path.join(os.tmpdir(), 'executable-cmd-'));
  roots.push(root);
  const first = path.join(root, 'first');
  const second = path.join(root, 'second');
  await mkdir(first);
  await mkdir(second);
  return { root, first, second };
}

it('never uses per-drive ambient cwd or silently launches command shims', async () => {
  const f = await fixture();
  expect(
    (
      await resolveExecutable({
        program: 'Z:probe.exe',
        cwd: f.root,
        env: {},
      })
    ).error?.code,
  ).toBe('ARGUMENT_INVALID');
  expect(
    (
      await resolveExecutable({
        program: 'probe.exe',
        cwd: f.root,
        env: { Path: 'Z:tools' },
      })
    ).error?.code,
  ).toBe('ARGUMENT_INVALID');
  expect(
    (await resolveExecutable({ program: 'probe.cmd', cwd: f.root, env: {} }))
      .error?.code,
  ).toBe('CMD_ADAPTER_REQUIRED');
});

it('prefers .cmd, accepts .bat and refuses .exe in command-file mode', async () => {
  const s = await searchFixture();
  await writeFile(path.join(s.first, 'tool.cmd'), 'fixture; never executed');
  await writeFile(path.join(s.first, 'tool.bat'), 'fixture; never executed');
  await writeFile(path.join(s.first, 'tool.exe'), 'fixture; never executed');
  const env = { Path: s.first };
  expect(
    await resolveExecutable({
      program: 'tool',
      cwd: s.root,
      env,
      mode: 'cmd-file',
    }),
  ).toEqual({ path: path.join(s.first, 'tool.cmd'), error: null });
  expect(
    await resolveExecutable({
      program: 'tool.bat',
      cwd: s.root,
      env,
      mode: 'cmd-file',
    }),
  ).toEqual({ path: path.join(s.first, 'tool.bat'), error: null });
  expect(
    (
      await resolveExecutable({
        program: 'tool.exe',
        cwd: s.root,
        env,
        mode: 'cmd-file',
      })
    ).error?.code,
  ).toBe('ARGUMENT_INVALID');
});

it('never resolves an extensionless batch shim in direct mode', async () => {
  const s = await searchFixture();
  await writeFile(path.join(s.first, 'shim.cmd'), 'fixture; never executed');
  expect(
    (
      await resolveExecutable({
        program: 'shim',
        cwd: s.root,
        env: { Path: s.first },
      })
    ).error?.code,
  ).toBe('PROGRAM_NOT_FOUND');
  expect(
    (
      await resolveExecutable({
        program: 'shim.cmd',
        cwd: s.root,
        env: { Path: s.first },
      })
    ).error?.code,
  ).toBe('CMD_ADAPTER_REQUIRED');
});

it('ignores a directory that carries the batch extension', async () => {
  const s = await searchFixture();
  await mkdir(path.join(s.first, 'folder.cmd'));
  expect(
    (
      await resolveExecutable({
        program: 'folder.cmd',
        cwd: s.root,
        env: { Path: s.first },
        mode: 'cmd-file',
      })
    ).error?.code,
  ).toBe('PROGRAM_NOT_FOUND');
});

it('resolves quoted PATH entries in directory order', async () => {
  const s = await searchFixture();
  await writeFile(path.join(s.first, 'dup.cmd'), 'fixture; never executed');
  await writeFile(path.join(s.second, 'dup.cmd'), 'fixture; never executed');
  expect(
    await resolveExecutable({
      program: 'dup',
      cwd: s.root,
      env: { Path: '"' + s.first + '";"' + s.second + '"' },
      mode: 'cmd-file',
    }),
  ).toEqual({ path: path.join(s.first, 'dup.cmd'), error: null });
});

it('resolves a Unicode command-file directory', async () => {
  const s = await searchFixture();
  const unicode = path.join(s.root, 'λ dir');
  await mkdir(unicode);
  await writeFile(path.join(unicode, 'τool.cmd'), 'fixture; never executed');
  expect(
    await resolveExecutable({
      program: 'τool',
      cwd: s.root,
      env: { Path: unicode },
      mode: 'cmd-file',
    }),
  ).toEqual({ path: path.join(unicode, 'τool.cmd'), error: null });
});

// Red until root lands cwd-before-PATH for a bare command-file target (F1).
// Ordinary direct resolution must stay PATH-only; that guard is asserted here.
it('searches the captured cwd before the captured PATH for a bare command-file target', async () => {
  const s = await searchFixture();
  const cwdTool = path.join(s.root, 'tool.cmd');
  const pathTool = path.join(s.first, 'tool.cmd');
  await writeFile(cwdTool, 'cwd copy; never executed');
  await writeFile(pathTool, 'path copy; never executed');
  // Both exist: the captured cwd wins.
  expect(
    await resolveExecutable({
      program: 'tool.cmd',
      cwd: s.root,
      env: { Path: s.first },
      mode: 'cmd-file',
    }),
  ).toEqual({ path: cwdTool, error: null });
  // Only the cwd has it: PATH alone must not be the whole search.
  await rm(cwdTool);
  await writeFile(cwdTool, 'cwd only; never executed');
  expect(
    await resolveExecutable({
      program: 'tool.cmd',
      cwd: s.root,
      env: { Path: s.second },
      mode: 'cmd-file',
    }),
  ).toEqual({ path: cwdTool, error: null });
  // An extensionless target still gains its suffix inside the captured cwd.
  const suffixTool = path.join(s.root, 'suffix.cmd');
  await writeFile(suffixTool, 'fixture; never executed');
  expect(
    await resolveExecutable({
      program: 'suffix',
      cwd: s.root,
      env: { Path: s.first },
      mode: 'cmd-file',
    }),
  ).toEqual({ path: suffixTool, error: null });
  // Direct resolution keeps its PATH-only rule.
  const directTool = path.join(s.root, 'direct.cmd');
  await writeFile(directTool, 'fixture; never executed');
  expect(
    await resolveExecutable({
      program: 'direct',
      cwd: s.root,
      env: { Path: s.first },
    }),
  ).toMatchObject({ path: null, error: { code: 'PROGRAM_NOT_FOUND' } });
});

// A qualified cwd must not require a network lookup just to validate its shape.
it('refuses a root-relative Windows cwd but accepts a fully qualified or UNC cwd', async () => {
  const rootRelative = path.win32.sep + 'captured';
  expect(
    await resolveExecutable({
      program: 'nothing.exe',
      cwd: rootRelative,
      env: { Path: '' },
    }),
  ).toMatchObject({ path: null, error: { code: 'ARGUMENT_INVALID' } });

  // Guard: a UNC cwd stays accepted (no drive-only regex).
  const uncCwd = path.win32.sep.repeat(2) + 'server' + path.win32.sep + 'share';
  expect(
    await resolveExecutable({
      program: process.execPath,
      cwd: uncCwd,
      env: { Path: '' },
    }),
  ).toMatchObject({ path: process.execPath, error: null });

  // Guard: a drive-qualified cwd stays accepted.
  expect(
    await resolveExecutable({
      program: process.execPath,
      cwd: path.dirname(process.execPath),
      env: { Path: '' },
    }),
  ).toMatchObject({ path: process.execPath, error: null });
});
