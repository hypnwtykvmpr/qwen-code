import { mkdtemp, rm } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { afterEach, expect, it } from 'vitest';
import { resolveExecutable } from './executable.js';

const roots: string[] = [];
afterEach(async () => {
  for (const root of roots.splice(0))
    await rm(root, { recursive: true, force: true });
});

it('refuses command-file mode as a proved capability gap off Windows', async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), 'executable-cmd-'));
  roots.push(root);
  expect(
    await resolveExecutable({
      program: 'tool.cmd',
      cwd: root,
      env: { PATH: root },
      mode: 'cmd-file',
    }),
  ).toMatchObject({
    path: null,
    error: { code: 'CAPABILITY_UNAVAILABLE', certainty: 'proved' },
  });
});
