import { constants } from 'node:fs';
import { access, stat } from 'node:fs/promises';
import path from 'node:path';
import type { ShellSpec } from './types.js';

/** Read-only startup inventory. A timeout means unknown, never proved absence. */
export async function inspectInstalledShells(
  env: NodeJS.ProcessEnv,
  options: {
    budgetMs?: number;
    platform?: NodeJS.Platform;
    /** Internal deterministic filesystem observation seam. */
    inspect?: (candidate: string) => Promise<boolean>;
  } = {},
): Promise<{ engines: Array<ShellSpec['engine']>; complete: boolean }> {
  const platform = options.platform ?? process.platform;
  const windows = platform === 'win32';
  const pathKey = Object.keys(env).find((key) =>
    windows ? key.toLowerCase() === 'path' : key === 'PATH',
  );
  const search = pathKey === undefined ? '' : (env[pathKey] ?? '');
  if (Buffer.byteLength(search, 'utf8') > 1_048_576)
    return { engines: [], complete: false };
  const directories = search.split(windows ? ';' : ':').filter(Boolean);
  if (directories.length > 4096) return { engines: [], complete: false };
  const candidates: Array<[ShellSpec['engine'], string]> = [
    ['pwsh', 'pwsh'],
    ['bash', 'bash'],
    ['zsh', 'zsh'],
    ['sh', 'sh'],
    ...(windows
      ? ([
          ['windows-powershell', 'powershell'],
          ['cmd', 'cmd'],
        ] as Array<[ShellSpec['engine'], string]>)
      : []),
  ];
  const present = new Set<ShellSpec['engine']>();
  let stopped = false;
  const inspect =
    options.inspect ??
    (async (candidate: string) => {
      try {
        await access(candidate, windows ? constants.F_OK : constants.X_OK);
        if (stopped) return false;
        return (await stat(candidate)).isFile();
      } catch {
        return false;
      }
    });
  // At most one outstanding filesystem observation per engine, six overall.
  const scans = Promise.all(
    candidates.map(async ([engine, name]) => {
      for (const directory of directories) {
        if (stopped) return;
        const candidate = path.join(
          directory.replace(/^"|"$/g, ''),
          windows ? name + '.exe' : name,
        );
        const found = await inspect(candidate).catch(() => false);
        if (stopped) return;
        if (found) {
          present.add(engine);
          return;
        }
      }
    }),
  ).then(() => true);
  let timer: ReturnType<typeof setTimeout> | undefined;
  const budget =
    Number.isFinite(options.budgetMs) && options.budgetMs! > 0
      ? Math.min(5000, options.budgetMs!)
      : 500;
  const timeout = new Promise<false>((resolve) => {
    timer = setTimeout(() => resolve(false), budget);
    timer.unref();
  });
  try {
    const complete = await Promise.race([scans, timeout]);
    return {
      engines: candidates.flatMap(([engine]) =>
        present.has(engine) ? [engine] : [],
      ),
      complete,
    };
  } finally {
    stopped = true;
    if (timer !== undefined) clearTimeout(timer);
  }
}
