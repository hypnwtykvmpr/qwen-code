/** Shell planning and storage composition. All native dispatch stays in the operation broker. */
import { extname } from 'node:path';
import type { OperationResult, SpawnNormalizationInput } from './operations.js';
import { normalizeSpawn } from './operations.js';
import { planCmdCommandLine } from './cmd-line.js';
import { planShell } from './shell.js';
import type { PlannedShell, ResolvedShellEngine } from './shell.js';
import type { CleanupFacts } from './process-contract.js';
import type { IoSpec, Owner, ShellSpec } from './types.js';

export interface ShellStorageLease {
  readonly directory: string;
  prepare(): Promise<OperationResult<void>>;
  rollbackUnsubmitted(): OperationResult<void>;
  cleanup(
    proof:
      | { scriptAbsent: boolean; processCleanup: CleanupFacts }
      | { scriptAbsent: true; neverDispatched: true },
  ): Promise<{ complete: boolean; pending: readonly string[] }>;
}

export interface ShellRuntimeServices {
  readonly engines: {
    resolve(input: {
      engine: ShellSpec['engine'];
      cwd: string;
      env: Readonly<Record<string, string>>;
    }): Promise<OperationResult<ResolvedShellEngine>>;
  };
  readonly store: {
    directoryFor(operationId: string): string;
    reserve(input: {
      owner: Owner;
      operationId: string;
      requestId: string;
      script: {
        bytes: number;
        sha256: string;
        extension: '.ps1' | '.sh' | '.zsh' | '.cmd';
      };
    }): OperationResult<ShellStorageLease>;
    pending(): ReadonlyArray<{
      operationId: string | null;
      requestId: string | null;
      directory: string;
      reason: string;
    }>;
  };
}

export interface PreparedShellOperation {
  readonly plan: PlannedShell;
  readonly normalized: import('./operations.js').NormalizedSpawn;
  readonly directory: string;
  /** cmd produces its own command line; other engines stay pure argv. */
  readonly commandLine?: string;
  /**
   * Byte-mode pwsh on Windows derives its console encoding from the console
   * code page, which a hidden console takes from the OEM code page. A UTF-8
   * decoder is only truthful when the child's console is UTF-8.
   */
  readonly consoleCodePage?: 65001;
}

const engines = new Set([
  'pwsh',
  'windows-powershell',
  'cmd',
  'bash',
  'zsh',
  'sh',
]);

/** Structural errors and unsupported modes precede executable discovery or reservations. */
export function shellSpawnSpec(
  spec: Extract<IoSpec, { kind: 'shell' }>,
): OperationResult<Extract<IoSpec, { kind: 'spawn' }>> {
  const bad = (message: string): OperationResult<never> => ({
    ok: false,
    error: {
      code: 'ARGUMENT_INVALID',
      phase: 'admission',
      message,
      retryable: false,
    },
  });
  if (!engines.has(spec.engine) || typeof spec.script !== 'string')
    return bad('A known shell engine and string script are required.');
  if (spec.profile !== undefined && typeof spec.profile !== 'boolean')
    return bad('profile must be a boolean.');
  if (spec.interactive !== undefined && typeof spec.interactive !== 'boolean')
    return bad('interactive must be a boolean.');
  if (spec.mode !== 'script' && spec.mode !== 'terminal')
    return bad('Shell mode must be script or terminal.');
  if (spec.interactive && spec.mode !== 'terminal')
    return bad('interactive requires terminal mode.');
  if (spec.profile && (spec.engine === 'sh' || spec.engine === 'cmd'))
    return bad('This engine has no configurable profile.');
  if (
    spec.decoder !== undefined &&
    !['utf-8', 'utf-8-lossy', 'utf-16le', 'system-codepage'].includes(
      spec.decoder,
    )
  )
    return bad('The shell decoder is invalid.');
  return {
    ok: true,
    value: {
      kind: 'spawn',
      program: spec.engine,
      args: [],
      mode: spec.mode === 'terminal' ? 'terminal' : 'bytes',
      ...(spec.cwd === undefined ? {} : { cwd: spec.cwd }),
      ...(spec.env === undefined ? {} : { env: spec.env }),
      ...(spec.stdin === undefined ? {} : { stdin: spec.stdin }),
      ...(spec.deadlineMs === undefined ? {} : { deadlineMs: spec.deadlineMs }),
      ...(spec.lifetime === undefined ? {} : { lifetime: spec.lifetime }),
      ...(spec.output === undefined ? {} : { output: spec.output }),
    },
  };
}

export class ManagedShellRuntime {
  constructor(private readonly services: ShellRuntimeServices) {}

  async plan(
    input: SpawnNormalizationInput & {
      operationId: string;
      spec: Extract<IoSpec, { kind: 'shell' }>;
    },
  ): Promise<OperationResult<PreparedShellOperation>> {
    const shape = shellSpawnSpec(input.spec);
    if (!shape.ok) return shape;
    const common = normalizeSpawn({ ...input, spec: shape.value });
    if (!common.ok) return common;
    // Bound source before allocating its encoded Buffer. This is storage capacity, not argv length.
    if (
      Buffer.byteLength(input.spec.script, 'utf8') +
        (input.spec.engine === 'windows-powershell' ? 3 : 0) >
      input.limits.artifacts.perOperationBytes
    )
      return {
        ok: false,
        error: {
          code: 'ARTIFACT_QUOTA_EXCEEDED',
          phase: 'admission',
          message: 'The shell source exceeds operation storage capacity.',
          retryable: false,
          dimension: 'artifacts.perOperationBytes',
        },
      };
    const engine = await this.services.engines.resolve({
      engine: input.spec.engine,
      cwd: common.value.cwd,
      env: common.value.env,
    });
    if (!engine.ok) return engine;
    const directory = this.services.store.directoryFor(input.operationId);
    const planned = planShell({
      operationId: input.operationId,
      operationDirectory: directory,
      requestId: input.requestId,
      configVersion: input.configVersion,
      engine: engine.value,
      capture: {
        owner: input.owner,
        cwd: input.captureCwd,
        env: input.captureEnv ?? {},
        limits: input.limits,
      },
      spec: input.spec,
    });
    if (!planned.ok) return planned;
    const plan = planned.value;
    if (plan.invocation.kind !== 'argv') {
      // cmd parses its own /c line. The pure adapter builds it from the
      // resolved System32 identity and the owned script path only; it is never
      // derived from argv or JSON quoting.
      const line = planCmdCommandLine({
        program: plan.invocation.program,
        target: plan.invocation.scriptPath,
      });
      if (!line.ok) return line;
      const raw = normalizeSpawn({
        ...input,
        captureCwd: plan.cwd,
        captureEnv: plan.env,
        spec: {
          ...shape.value,
          program: plan.invocation.program,
          args: [plan.invocation.scriptPath],
          cwd: plan.cwd,
          env: {},
          stdin: plan.stdin,
        },
      });
      if (!raw.ok) return raw;
      // A raw command line is mutually exclusive with argv at the backend, as
      // the command-file path already establishes.
      const normalized = {
        ...raw.value,
        argv: Object.freeze([] as string[]),
      };
      return {
        ok: true,
        value: {
          plan,
          normalized,
          directory,
          commandLine: line.value.commandLine,
        },
      };
    }
    const normalized = normalizeSpawn({
      ...input,
      captureCwd: plan.cwd,
      captureEnv: plan.env,
      spec: {
        ...shape.value,
        program: plan.invocation.program,
        args: [...plan.invocation.argv],
        cwd: plan.cwd,
        env: {},
        stdin: plan.stdin,
      },
    });
    if (!normalized.ok) return normalized;
    const utf8Console =
      engine.value.platform === 'win32' &&
      plan.engine === 'pwsh' &&
      plan.mode === 'script' &&
      (plan.decoder === 'utf-8' || plan.decoder === 'utf-8-lossy');
    return {
      ok: true,
      value: {
        plan,
        normalized: normalized.value,
        directory,
        ...(utf8Console ? { consoleCodePage: 65001 as const } : {}),
      },
    };
  }

  reserve(
    prepared: PreparedShellOperation,
  ): OperationResult<ShellStorageLease> {
    const extension = extname(prepared.plan.script.path);
    if (!['.ps1', '.sh', '.zsh', '.cmd'].includes(extension))
      return {
        ok: false,
        error: {
          code: 'INTERNAL',
          phase: 'admission',
          message: 'The planned script extension is inconsistent.',
          retryable: false,
        },
      };
    const held = this.services.store.reserve({
      owner: prepared.normalized.owner,
      operationId: prepared.plan.operationId,
      requestId: prepared.plan.requestId,
      script: {
        bytes: prepared.plan.script.bytes,
        sha256: prepared.plan.script.sha256,
        extension: extension as '.ps1' | '.sh' | '.zsh' | '.cmd',
      },
    });
    if (held.ok && held.value.directory !== prepared.directory) {
      held.value.rollbackUnsubmitted();
      return {
        ok: false,
        error: {
          code: 'INTERNAL',
          phase: 'admission',
          message: 'The storage lease does not match the planned directory.',
          retryable: false,
        },
      };
    }
    return held;
  }

  pending(): ReturnType<ShellRuntimeServices['store']['pending']> {
    return this.services.store.pending();
  }
}
