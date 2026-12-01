import { it, expect } from 'vitest';
import { tmpdir } from 'node:os';
import { join, basename } from 'node:path';
import { inspectInstalledShells } from './shell-inventory.js';

it('bounds a held startup filesystem observation without pretending engines are missing', async () => {
  let done!: (value: boolean) => void;
  const gate = new Promise<boolean>((resolve) => {
    done = resolve;
  });
  let calls = 0;
  const result = await inspectInstalledShells(
    { PATH: [join(tmpdir(), 'one'), join(tmpdir(), 'two')].join(';') },
    {
      platform: 'win32',
      budgetMs: 10,
      inspect: async () => {
        calls++;
        return gate;
      },
    },
  );
  expect(result).toEqual({ engines: [], complete: false });
  expect(calls).toBe(6);
  done(true);
  await Promise.resolve();
  await Promise.resolve();
  expect(result.engines).toEqual([]);
  expect(calls).toBe(6);
});

it('keeps deterministic observed inventory and distinguishes a complete empty scan', async () => {
  const env = { Path: tmpdir() };
  expect(
    await inspectInstalledShells(env, {
      platform: 'win32',
      inspect: async (file) => ['pwsh.exe', 'cmd.exe'].includes(basename(file)),
    }),
  ).toEqual({ engines: ['pwsh', 'cmd'], complete: true });
  expect(
    await inspectInstalledShells(env, {
      platform: 'win32',
      inspect: async () => false,
    }),
  ).toEqual({ engines: [], complete: true });
});
