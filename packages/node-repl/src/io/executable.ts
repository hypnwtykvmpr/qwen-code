import { constants } from 'node:fs';
import { access, stat } from 'node:fs/promises';
import path from 'node:path';
import type { OperationError } from './types.js';

export interface ExecutableInput {
  readonly program: string;
  readonly cwd: string;
  readonly env: Readonly<Record<string, string>>;
  /** Internal structured batch adapter; direct execution remains the default. */
  readonly mode?: 'direct' | 'cmd-file';
}

/** Resolution uses only the captured cwd/environment and the declared parser. */
export async function resolveExecutable(input: ExecutableInput): Promise<{
  path: string | null;
  error: OperationError | null;
}> {
  const refuse = (
    message: string,
    code: OperationError['code'] = 'ARGUMENT_INVALID',
  ) => ({
    path: null,
    error: {
      code,
      phase: 'launch' as const,
      message,
      retryable: false,
      certainty: 'proved' as const,
    },
  });
  if (
    !input.program ||
    input.program.includes('\0') ||
    input.cwd.includes('\0') ||
    !path.isAbsolute(input.cwd)
  )
    return refuse(
      'A nonempty executable and captured absolute cwd are required.',
    );
  const windows = process.platform === 'win32';
  if (windows && path.win32.parse(input.cwd).root.length <= 1)
    return refuse('A fully qualified drive or UNC cwd is required.');
  if (input.mode === 'cmd-file' && !windows)
    return refuse('Command files require Windows.', 'CAPABILITY_UNAVAILABLE');
  if (windows && /^[a-z]:($|[^\\/])/i.test(input.program))
    return refuse(
      'Drive-relative executables require a path relative to the captured cwd or a fully qualified path.',
    );
  const pathKey = Object.keys(input.env).find((key) =>
    windows ? key.toLowerCase() === 'path' : key === 'PATH',
  );
  const pathValue = pathKey === undefined ? '' : (input.env[pathKey] ?? '');
  if (pathValue.includes('\0'))
    return refuse('Captured PATH contains an invalid path character.');
  if (Buffer.byteLength(pathValue, 'utf8') > 1_048_576)
    return refuse(
      'Captured PATH exceeds the executable-resolution bound.',
      'RESOURCE_LIMIT',
    );
  const explicit =
    path.isAbsolute(input.program) ||
    input.program.includes('/') ||
    (windows && input.program.includes('\\'));
  if (
    windows &&
    input.mode !== 'cmd-file' &&
    /\.(?:bat|cmd)$/i.test(input.program)
  )
    return refuse(
      'Command files require the explicit shell or command-file operation.',
      'CMD_ADAPTER_REQUIRED',
    );
  const directories = explicit
    ? ['']
    : input.mode === 'cmd-file'
      ? ['', ...pathValue.split(path.delimiter)]
      : pathValue.split(path.delimiter);
  if (directories.length > 4096)
    return refuse(
      'Captured PATH has too many search entries.',
      'RESOURCE_LIMIT',
    );
  const suffixes =
    windows && path.extname(input.program) === ''
      ? input.mode === 'cmd-file'
        ? ['.cmd', '.bat']
        : ['.exe', '.com', '']
      : [''];
  for (const directory of directories) {
    const searchDirectory = windows
      ? directory.replace(/^"|"$/g, '')
      : directory;
    if (windows && /^[a-z]:($|[^\\/])/i.test(searchDirectory))
      return refuse(
        'Drive-relative search entries require a path relative to the captured cwd or a fully qualified path.',
      );
    // In direct mode a PATH entry only means anything when it is absolute:
    // an empty entry or a relative one would resolve through the captured
    // cwd, which is resolution the caller never asked for. Such entries are
    // skipped, never searched. The cmd-file adapter keeps its own entries
    // verbatim because the shell, not this resolver, owns its search rules.
    if (
      input.mode !== 'cmd-file' &&
      !explicit &&
      (searchDirectory === '' ||
        !(windows
          ? path.win32.isAbsolute(searchDirectory)
          : path.isAbsolute(searchDirectory)))
    )
      continue;
    const base = explicit
      ? path.resolve(input.cwd, input.program)
      : path.resolve(input.cwd, searchDirectory, input.program);
    for (const suffix of suffixes) {
      const candidate = base + suffix;
      if (input.mode === 'cmd-file' && !/\.(?:bat|cmd)$/i.test(candidate))
        return refuse(
          'The command-file adapter requires a .cmd or .bat target.',
        );
      if (
        windows &&
        input.mode !== 'cmd-file' &&
        /\.(?:bat|cmd)$/i.test(candidate)
      )
        return refuse(
          'Command files require the explicit shell or command-file operation.',
          'CMD_ADAPTER_REQUIRED',
        );
      try {
        if (!(await stat(candidate)).isFile()) continue;
        await access(candidate, windows ? constants.F_OK : constants.X_OK);
        return { path: candidate, error: null };
      } catch (error) {
        const code = (error as NodeJS.ErrnoException).code;
        if (!['ENOENT', 'ENOTDIR', 'EACCES', 'EPERM'].includes(code ?? ''))
          return refuse(
            'The executable location could not be inspected.',
            'INTERNAL',
          );
      }
    }
  }
  return refuse(
    'No executable file was found in the captured path.',
    'PROGRAM_NOT_FOUND',
  );
}
