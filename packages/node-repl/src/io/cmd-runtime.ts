import { performance } from 'node:perf_hooks';
import { planCmdCommandLine } from './cmd-line.js';
import { resolveExecutable } from './executable.js';
import {
  normalizeSpawn,
  type NormalizedSpawn,
  type OperationResult,
  type SpawnNormalizationInput,
} from './operations.js';
import type { IoSpec } from './types.js';

type CmdSpec = Extract<IoSpec, { kind: 'cmd-file' }>;
type SpawnSpec = Extract<IoSpec, { kind: 'spawn' }>;
export interface PreparedCmdOperation {
  readonly normalized: NormalizedSpawn;
  readonly target: string;
  readonly args: readonly string[];
  readonly commandLine: string;
}

export function cmdSpawnSpec(
  spec: CmdSpec,
  platform: NodeJS.Platform = process.platform,
): OperationResult<SpawnSpec> {
  const invalid = (message: string): OperationResult<never> => ({
    ok: false,
    error: {
      code: 'ARGUMENT_INVALID',
      phase: 'admission',
      message,
      retryable: false,
    },
  });
  if (typeof spec.path !== 'string' || !spec.path)
    return invalid('A command-file path is required.');
  if (
    spec.args !== undefined &&
    (!Array.isArray(spec.args) ||
      spec.args.some((arg) => typeof arg !== 'string'))
  )
    return invalid('Command-file arguments must be strings.');
  if (platform !== 'win32')
    return {
      ok: false,
      error: {
        code: 'CAPABILITY_UNAVAILABLE',
        phase: 'launch',
        message: 'Command files require the Windows native backend.',
        retryable: false,
        certainty: 'proved',
        capability: 'io.shell',
      },
    };
  return {
    ok: true,
    value: {
      kind: 'spawn',
      program: 'cmd.exe',
      args: [spec.path, ...(spec.args ?? [])],
      mode: 'bytes',
      ...(spec.cwd === undefined ? {} : { cwd: spec.cwd }),
      ...(spec.env === undefined ? {} : { env: spec.env }),
      ...(spec.stdin === undefined ? {} : { stdin: spec.stdin }),
      ...(spec.output === undefined ? {} : { output: spec.output }),
      ...(spec.deadlineMs === undefined ? {} : { deadlineMs: spec.deadlineMs }),
      ...(spec.lifetime === undefined ? {} : { lifetime: spec.lifetime }),
    },
  };
}

/** Resolve captured paths only; this planner never materializes or launches. */
export async function planCmdFile(
  input: SpawnNormalizationInput & { spec: CmdSpec },
): Promise<OperationResult<PreparedCmdOperation>> {
  const shape = cmdSpawnSpec(input.spec, input.platform);
  if (!shape.ok) return shape;
  const normalized = normalizeSpawn({ ...input, spec: shape.value });
  if (!normalized.ok) return normalized;
  const captured = normalized.value;
  const requestedTarget = captured.argv[0];
  const args = Object.freeze(captured.argv.slice(1));
  const deadline = performance.now() + Math.min(3000, captured.deadlineMs);
  const expired = (): OperationResult<never> => ({
    ok: false,
    error: {
      code: 'DEADLINE_EXPIRED',
      phase: 'launch',
      message: 'Command-file resolution exceeded its observation budget.',
      retryable: true,
      certainty: 'uncertain',
    },
  });
  const timed = async <T>(job: Promise<T>): Promise<T | undefined> => {
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      return await Promise.race([
        job,
        new Promise<undefined>((resolve) => {
          timer = setTimeout(
            () => resolve(undefined),
            Math.max(0, deadline - performance.now()),
          );
        }),
      ]);
    } finally {
      if (timer !== undefined) clearTimeout(timer);
    }
  };
  const commandKey = Object.keys(captured.env).find(
    (key) => key.toLowerCase() === 'comspec',
  );
  const command =
    commandKey === undefined ? 'cmd.exe' : captured.env[commandKey];
  const program = await timed(
    resolveExecutable({
      program: command,
      cwd: captured.cwd,
      env: captured.env,
    }),
  );
  if (program === undefined || performance.now() >= deadline) return expired();
  if (program.path === null) return { ok: false, error: program.error! };
  const target = await timed(
    resolveExecutable({
      program: requestedTarget,
      cwd: captured.cwd,
      env: captured.env,
      mode: 'cmd-file',
    }),
  );
  if (target === undefined || performance.now() >= deadline) return expired();
  if (target.path === null) return { ok: false, error: target.error! };
  const line = planCmdCommandLine({
    program: program.path,
    target: target.path,
    args,
  });
  if (!line.ok) return line;
  return {
    ok: true,
    value: {
      normalized: {
        ...captured,
        program: program.path,
        argv: Object.freeze([]),
      },
      target: target.path,
      args,
      commandLine: line.value.commandLine,
    },
  };
}
