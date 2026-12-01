import { execFileSync } from 'node:child_process';
import { check, getFileInfo, resolveConfig } from 'prettier';

const paths = execFileSync(
  'git',
  ['diff', '--cached', '--name-only', '--diff-filter=ACMR', '-z'],
  { encoding: 'utf8' },
)
  .split('\0')
  .filter(Boolean);

for (const path of paths) {
  const info = await getFileInfo(path, { ignorePath: '.prettierignore' });
  if (info.ignored || !info.inferredParser) continue;

  const staged = execFileSync('git', ['show', `:${path}`], {
    encoding: 'utf8',
    maxBuffer: 16 * 1024 * 1024,
  });
  const config = await resolveConfig(path);
  if (!(await check(staged, { ...config, filepath: path }))) {
    console.error(`Format and restage ${path}.`);
    process.exitCode = 1;
  }
}
