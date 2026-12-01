/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Shell preparation adapter.
 *
 * Two phases, split at durable admission:
 *  1. `planShell` is pure. It validates the request and returns the resolved
 *     engine facts, argv (or an explicit raw-command-line requirement), the
 *     merged environment, stdin, decoder, profile/interactive facts and a
 *     stable owned script path under the caller's operation directory. It
 *     performs no filesystem effect.
 *  2. `materialize` writes the planned script after the caller's durable
 *     admission and before native dispatch. It is idempotent and adopts an
 *     identical retained script instead of recreating it.
 *
 * `cleanup` removes only the exact owned script, only after the caller proves
 * process settlement. The caller owns the operation directory and its crash
 * recovery.
 *
 * This module never launches a shell, never interprets a script and never
 * changes script semantics. The unavoidable system startup distinctions are
 * documented next to the engine flags.
 */

import { constants } from 'node:fs';
import { lstat, open, readFile, unlink } from 'node:fs/promises';
import { createHash } from 'node:crypto';
import { isAbsolute, join, resolve } from 'node:path';

import type { CleanupFacts } from './process-contract.js';
import type {
  CmdFileSpec,
  LimitSet,
  OperationError,
  Owner,
  RequestId,
  ShellSpec,
} from './types.js';
import { mergeEnvironment, normalizeEnvPatch } from './operations.js';
import { isRequestId } from './validation.js';

export interface ResolvedShellEngine {
  readonly engine: ShellSpec['engine'];
  /** Already resolved executable path; this adapter never searches PATH. */
  readonly path: string;
  /** Already discovered version, reported unchanged. */
  readonly version: string;
  readonly platform: NodeJS.Platform;
}

export interface ShellCapture {
  readonly owner: Owner;
  /** Captured session working directory; relative request cwds resolve here. */
  readonly cwd: string;
  /** Captured environment baseline; never reread from process.env. */
  readonly env: Readonly<Record<string, string>>;
  readonly limits: LimitSet;
}

export interface ShellPlanInput {
  /** Caller-owned operation identity; also names the stable script file. */
  readonly operationId: string;
  /** Caller-owned, already resolved operation directory. */
  readonly operationDirectory: string;
  readonly requestId: RequestId;
  readonly configVersion: number;
  readonly engine: ResolvedShellEngine;
  readonly capture: ShellCapture;
  readonly spec: ShellSpec;
  /** @internal Deterministic fault injection for development probes only. */
  readonly faults?: {
    readonly beforeWrite?: () => Promise<void>;
    readonly stat?: 'fail';
    readonly write?: 'fail';
    readonly close?: 'fail';
  };
}

/**
 * A cmd.exe command line is parsed by cmd, not by the CRT. No argv vector is
 * produced for cmd: the backend must accept one exact command line built by a
 * tested cmd quoter. `commandLine` stays null until that adapter exists.
 */
export interface ShellRawCommandLineSeam {
  readonly method: 'spawn-command-line';
  readonly argvParser: 'crt';
  readonly commandLine: string | null;
  readonly requirement: 'cmd-c-parsing';
  readonly detail: string;
}

export interface ShellArgvInvocation {
  readonly kind: 'argv';
  readonly program: string;
  readonly argv: readonly string[];
  /**
   * Windows engines receive a single CreateProcessW command line, so the
   * backend must use the CRT-compatible serializer. POSIX passes argv directly.
   */
  readonly argvParser: 'crt' | 'direct-exec';
}

export interface ShellRawCommandLineInvocation {
  readonly kind: 'raw-command-line-required';
  readonly program: string;
  readonly scriptPath: string;
  readonly seam: ShellRawCommandLineSeam;
}

export type ShellInvocation =
  | ShellArgvInvocation
  | ShellRawCommandLineInvocation;

export interface ShellScriptPlan {
  readonly path: string;
  readonly bytes: number;
  readonly sha256: string;
  readonly encoding: 'utf-8' | 'utf-8-bom';
}

export type ShellProcessSettlement =
  /** Exact backend cleanup proof: complete, proved and empty pending. */
  | { readonly kind: 'cleanup-proved'; readonly cleanup: CleanupFacts }
  /** No native process was ever dispatched for this operation. */
  | { readonly kind: 'never-dispatched' };

export interface ShellMaterializeValue {
  readonly scriptPath: string;
  readonly scriptBytes: number;
  readonly sha256: string;
  /** False when an identical retained script was adopted. */
  readonly created: boolean;
}

export type ShellMaterializeResult =
  | { readonly ok: true; readonly value: ShellMaterializeValue }
  | { readonly ok: false; readonly error: OperationError };

export interface ShellCleanupResult {
  /** True only when this call removed the exact owned script. */
  readonly removed: boolean;
  readonly pending: boolean;
  readonly reason:
    | 'process-not-settled'
    | 'cleanup-not-proved'
    | 'not-materialized'
    | 'identity-unknown'
    | 'materialization-in-flight'
    | 'cleanup-in-flight'
    | 'identity-changed'
    | 'not-a-file'
    | 'io-error'
    | null;
}

export interface PlannedShell {
  readonly requestId: RequestId;
  readonly configVersion: number;
  readonly operationId: string;
  readonly engine: ShellSpec['engine'];
  readonly enginePath: string;
  readonly engineVersion: string;
  readonly profile: boolean;
  readonly interactive: boolean;
  readonly decoder: NonNullable<ShellSpec['decoder']>;
  readonly mode: ShellSpec['mode'];
  readonly cwd: string;
  readonly env: Readonly<Record<string, string>>;
  readonly stdin: NonNullable<ShellSpec['stdin']>;
  readonly script: ShellScriptPlan;
  readonly invocation: ShellInvocation;
  /** Writes the planned script; call only after durable admission. */
  readonly materialize: () => Promise<ShellMaterializeResult>;
  /** Removes the exact script after caller-proved process settlement. */
  readonly cleanup: (
    settlement: ShellProcessSettlement,
  ) => Promise<ShellCleanupResult>;
}

export type ShellPlanResult =
  | { readonly ok: true; readonly value: PlannedShell }
  | { readonly ok: false; readonly error: OperationError };

const DECODERS = new Set([
  'utf-8',
  'utf-8-lossy',
  'utf-16le',
  'system-codepage',
]);

const SCRIPT_EXTENSION: Record<ShellSpec['engine'], string> = {
  pwsh: '.ps1',
  'windows-powershell': '.ps1',
  cmd: '.cmd',
  bash: '.sh',
  zsh: '.zsh',
  sh: '.sh',
};

function shellError(
  code: OperationError['code'],
  phase: OperationError['phase'],
  message: string,
  extra: Partial<OperationError> = {},
): OperationError {
  return { code, phase, message, retryable: false, ...extra };
}

function hasNul(value: string): boolean {
  return value.includes('\0');
}

function nonEmptyString(value: unknown): value is string {
  return typeof value === 'string' && value.length > 0;
}

function defaultDecoder(
  engine: ShellSpec['engine'],
): NonNullable<ShellSpec['decoder']> {
  return engine === 'windows-powershell' || engine === 'cmd'
    ? 'system-codepage'
    : 'utf-8';
}

function defaultStdin(
  value: ShellSpec['stdin'] | undefined,
  mode: ShellSpec['mode'],
): NonNullable<ShellSpec['stdin']> | OperationError {
  if (value === undefined) return mode === 'terminal' ? 'pipe' : 'closed';
  if (value === 'closed') return 'closed';
  if (value === 'pipe') return 'pipe';
  if (typeof value === 'object' && value !== null && 'file' in value) {
    const file = value.file;
    if (!nonEmptyString(file)) {
      return shellError(
        'ARGUMENT_INVALID',
        'admission',
        'stdin.file must be a non-empty path',
        { dimension: 'stdin.file' },
      );
    }
    if (hasNul(file)) {
      return shellError('ARGUMENT_NUL', 'admission', 'stdin.file contains NUL');
    }
    return { file };
  }
  return shellError(
    'ARGUMENT_INVALID',
    'admission',
    'stdin must be "closed", "pipe", or { file }',
    { dimension: 'stdin' },
  );
}

function engineArgs(
  engine: ShellSpec['engine'],
  profile: boolean,
  interactive: boolean,
  scriptPath: string,
): string[] {
  switch (engine) {
    case 'pwsh':
    case 'windows-powershell':
      return [
        ...(profile ? [] : ['-NoProfile']),
        ...(interactive ? ['-NoExit'] : []),
        '-File',
        scriptPath,
      ];
    case 'bash':
      // --noprofile --norc covers login/profile/rc files. Non-interactive bash
      // also honours BASH_ENV, which is removed from the child environment
      // below when profile is false. Inherited SHELLOPTS/BASHOPTS are options,
      // not startup files; they stay untouched and are documented.
      return [
        ...(profile ? [] : ['--noprofile', '--norc']),
        ...(interactive ? ['-i'] : []),
        scriptPath,
      ];
    case 'zsh':
      // -f (NO_RCS) skips .zshenv/.zprofile/.zshrc/.zlogin, but the system zshenv is
      // read before options and cannot be disabled. That distinction is
      // unavoidable and is reported here rather than hidden.
      return [
        ...(profile ? [] : ['-f']),
        ...(interactive ? ['-i'] : []),
        scriptPath,
      ];
    case 'sh':
      // POSIX sh has no profile flag. An interactive sh may still read $ENV;
      // profile is not applicable here, so that startup file is not disabled.
      return [...(interactive ? ['-i'] : []), scriptPath];
    case 'cmd':
      return [];
    default:
      throw new Error(`unsupported shell engine: ${String(engine)}`);
  }
}

function removeEnvKey(
  env: Readonly<Record<string, string>>,
  key: string,
  platform: NodeJS.Platform,
): Record<string, string> {
  const canonical = (value: string): string =>
    platform === 'win32' ? value.toUpperCase() : value;
  const target = canonical(key);
  const next: Record<string, string> = {};
  for (const [name, value] of Object.entries(env)) {
    if (canonical(name) !== target) next[name] = value;
  }
  return next;
}

function scriptPayload(
  engine: ShellSpec['engine'],
  script: string,
): { payload: Buffer; encoding: ShellScriptPlan['encoding'] } {
  const body = Buffer.from(script, 'utf8');
  if (engine !== 'windows-powershell') {
    return { payload: body, encoding: 'utf-8' };
  }
  // Windows PowerShell 5.1 decodes -File input as UTF-8 only when the BOM is
  // present; the BOM is part of the delivered source, never payload stdin.
  return {
    payload: Buffer.concat([Buffer.from([0xef, 0xbb, 0xbf]), body]),
    encoding: 'utf-8-bom',
  };
}

interface FileIdentity {
  readonly dev: number;
  readonly ino: number;
  readonly birthtimeMs: number;
  readonly size: number;
}

function identityOf(stats: {
  dev: number;
  ino: number;
  birthtimeMs: number;
  size: number;
}): FileIdentity {
  return {
    dev: stats.dev,
    ino: stats.ino,
    birthtimeMs: stats.birthtimeMs,
    size: stats.size,
  };
}

function sameFileIdentity(left: FileIdentity, right: FileIdentity): boolean {
  if (left.dev !== 0 || left.ino !== 0 || right.dev !== 0 || right.ino !== 0) {
    return left.dev === right.dev && left.ino === right.ino;
  }
  return left.birthtimeMs === right.birthtimeMs && left.size === right.size;
}

function sameDirectoryIdentity(
  left: FileIdentity,
  right: FileIdentity,
): boolean {
  if (left.dev !== 0 || left.ino !== 0 || right.dev !== 0 || right.ino !== 0) {
    return left.dev === right.dev && left.ino === right.ino;
  }
  return left.birthtimeMs === right.birthtimeMs;
}

function sha256(value: Buffer): string {
  return createHash('sha256').update(value).digest('hex');
}

export function planShell(input: ShellPlanInput): ShellPlanResult {
  if (!nonEmptyString(input.operationId)) {
    return {
      ok: false,
      error: shellError(
        'ARGUMENT_INVALID',
        'admission',
        'operationId must be non-empty',
      ),
    };
  }
  if (
    !nonEmptyString(input.operationDirectory) ||
    hasNul(input.operationDirectory) ||
    !isAbsolute(input.operationDirectory)
  ) {
    return {
      ok: false,
      error: shellError(
        'ARGUMENT_INVALID',
        'admission',
        'operationDirectory must be an absolute caller-owned path',
      ),
    };
  }
  if (!isRequestId(input.requestId)) {
    return {
      ok: false,
      error: shellError(
        'ARGUMENT_INVALID',
        'admission',
        'requestId must be a UUIDv7 or r1.<ms>.<32 hex> envelope',
      ),
    };
  }
  const spec = input.spec;
  const engine = input.engine;
  const platform = engine.platform;
  if (typeof spec.script !== 'string') {
    return {
      ok: false,
      error: shellError(
        'ARGUMENT_INVALID',
        'admission',
        'script must be a string',
      ),
    };
  }
  if (typeof input.capture.env !== 'object' || input.capture.env === null) {
    return {
      ok: false,
      error: shellError(
        'ENVIRONMENT_INVALID',
        'admission',
        'the captured environment is invalid',
      ),
    };
  }
  if (spec.engine !== engine.engine) {
    return {
      ok: false,
      error: shellError(
        'ARGUMENT_INVALID',
        'admission',
        'the resolved engine does not match the requested engine',
        { dimension: 'engine' },
      ),
    };
  }
  if (!nonEmptyString(engine.path) || hasNul(engine.path)) {
    return {
      ok: false,
      error: shellError(
        'ARGUMENT_INVALID',
        'admission',
        'the engine path is invalid',
      ),
    };
  }
  if (!isAbsolute(engine.path)) {
    return {
      ok: false,
      error: shellError(
        'ARGUMENT_INVALID',
        'admission',
        'the engine path must already be resolved and absolute',
      ),
    };
  }
  if (!nonEmptyString(engine.version)) {
    return {
      ok: false,
      error: shellError(
        'ARGUMENT_INVALID',
        'admission',
        'the engine version is missing',
      ),
    };
  }
  if (
    (engine.engine === 'windows-powershell' || engine.engine === 'cmd') &&
    platform !== 'win32'
  ) {
    return {
      ok: false,
      error: shellError(
        'CAPABILITY_UNAVAILABLE',
        'admission',
        `${engine.engine} is only available on Windows`,
        { capability: 'io.shell' },
      ),
    };
  }
  if (spec.mode !== 'script' && spec.mode !== 'terminal') {
    return {
      ok: false,
      error: shellError(
        'ARGUMENT_INVALID',
        'admission',
        'mode must be "script" or "terminal"',
      ),
    };
  }
  const profile = spec.profile ?? false;
  const interactive = spec.interactive ?? false;
  if (typeof profile !== 'boolean' || typeof interactive !== 'boolean') {
    return {
      ok: false,
      error: shellError(
        'ARGUMENT_INVALID',
        'admission',
        'profile/interactive must be booleans',
      ),
    };
  }
  if (profile && (engine.engine === 'cmd' || engine.engine === 'sh')) {
    return {
      ok: false,
      error: shellError(
        'ARGUMENT_INVALID',
        'admission',
        `the ${engine.engine} engine has no configurable profile`,
        { dimension: 'profile' },
      ),
    };
  }
  if (interactive && engine.engine === 'cmd') {
    return {
      ok: false,
      error: shellError(
        'ARGUMENT_INVALID',
        'admission',
        'cmd has no interactive control',
      ),
    };
  }
  if (interactive && spec.mode !== 'terminal') {
    return {
      ok: false,
      error: shellError(
        'ARGUMENT_INVALID',
        'admission',
        'interactive requires terminal mode',
      ),
    };
  }
  if (spec.decoder !== undefined && !DECODERS.has(spec.decoder)) {
    return {
      ok: false,
      error: shellError(
        'ARGUMENT_INVALID',
        'admission',
        'decoder is not supported',
      ),
    };
  }
  if (!nonEmptyString(input.capture.cwd) || hasNul(input.capture.cwd)) {
    return {
      ok: false,
      error: shellError(
        'ARGUMENT_INVALID',
        'admission',
        'the captured cwd is invalid',
      ),
    };
  }
  if (!isAbsolute(input.capture.cwd)) {
    return {
      ok: false,
      error: shellError(
        'ARGUMENT_INVALID',
        'admission',
        'the captured cwd must be absolute',
      ),
    };
  }
  let cwd = input.capture.cwd;
  if (spec.cwd !== undefined) {
    if (
      typeof spec.cwd !== 'string' ||
      spec.cwd.length === 0 ||
      hasNul(spec.cwd)
    ) {
      return {
        ok: false,
        error: shellError('ARGUMENT_INVALID', 'admission', 'cwd is invalid', {
          dimension: 'cwd',
        }),
      };
    }
    cwd = resolve(input.capture.cwd, spec.cwd);
  }
  const stdin = defaultStdin(spec.stdin, spec.mode);
  if (typeof stdin !== 'string' && 'code' in stdin) {
    return { ok: false, error: stdin };
  }
  const patch = normalizeEnvPatch(spec.env, platform);
  if (!patch.ok) return { ok: false, error: patch.error };
  const merged = mergeEnvironment(input.capture.env, patch.value, platform);
  if (!merged.ok) return { ok: false, error: merged.error };
  let env: Readonly<Record<string, string>> = Object.freeze({
    ...merged.value,
  });
  if (!profile && engine.engine === 'bash') {
    env = Object.freeze(removeEnvKey(env, 'BASH_ENV', platform));
  }
  if (!profile && engine.engine === 'sh') {
    // POSIX sh has no profile flag; an interactive shell may source $ENV, so
    // profile:false suppresses it explicitly.
    env = Object.freeze(removeEnvKey(env, 'ENV', platform));
  }

  const { payload, encoding } = scriptPayload(engine.engine, spec.script);
  // The operation id is opaque. Hash it so no id can traverse or escape the
  // caller-owned directory while the path stays stable across retained retries.
  const token = sha256(Buffer.from(input.operationId, 'utf8')).slice(0, 32);
  const scriptPath = join(
    input.operationDirectory,
    `shell-${token}${SCRIPT_EXTENSION[engine.engine]}`,
  );
  const digest = sha256(payload);
  const invocation: ShellInvocation =
    engine.engine === 'cmd'
      ? {
          kind: 'raw-command-line-required',
          program: engine.path,
          scriptPath,
          seam: {
            method: 'spawn-command-line',
            argvParser: 'crt',
            commandLine: null,
            requirement: 'cmd-c-parsing',
            detail:
              'cmd parses its own /c command line; the tested command line must also pass /d to disable AutoRun, and must never be derived from argv or JSON quoting',
          },
        }
      : {
          kind: 'argv',
          program: engine.path,
          argv: Object.freeze(
            engineArgs(engine.engine, profile, interactive, scriptPath),
          ),
          // Git Bash on Windows is an MSYS program; its own command-line
          // parser is a backend adapter concern. The declared seam is 'crt';
          // root must confirm the Windows bash adapter before enabling it.
          argvParser: platform === 'win32' ? 'crt' : 'direct-exec',
        };

  const CLEANUP_OBSERVE_MS = 250;
  let materialization: Promise<ShellMaterializeResult> | null = null;
  let ownedHandle: Awaited<ReturnType<typeof open>> | null = null;
  const closeOwnedHandle = async (): Promise<void> => {
    const handle = ownedHandle;
    if (handle === null) return;
    await handle.close();
    if (ownedHandle === handle) ownedHandle = null;
  };
  let materialized: {
    readonly file: FileIdentity;
    readonly directory: FileIdentity;
  } | null = null;
  /** Creation certainty starts the moment open(wx) succeeds. */
  let creation: 'none' | 'uncertain' | 'known' = 'none';
  /** Set synchronously by the first settlement-proved cleanup call. */
  let closing = false;
  let cleanupJob: Promise<ShellCleanupResult> | null = null;
  let cleanupSettled = false;
  let lastCleanup: ShellCleanupResult | null = null;
  let cleanupPhase: 'idle' | 'materializing' | 'removing' | 'done' = 'idle';

  const recordOwned = (file: FileIdentity, directory: FileIdentity): void => {
    creation = 'known';
    materialized = { file, directory };
  };

  const doMaterialize = async (): Promise<ShellMaterializeResult> => {
    try {
      const directoryStat = await lstat(input.operationDirectory).catch(
        (error: NodeJS.ErrnoException) => {
          if (error.code === 'ENOENT') {
            return shellError(
              'INTERNAL',
              'launch',
              'the caller-owned operation directory does not exist',
            );
          }
          throw error;
        },
      );
      if ('code' in directoryStat) {
        return { ok: false, error: directoryStat };
      }
      if (!directoryStat.isDirectory()) {
        return {
          ok: false,
          error: shellError(
            'INTERNAL',
            'launch',
            'the operation directory is not a directory',
          ),
        };
      }
      const directoryIdentity = identityOf(directoryStat);
      let handle;
      try {
        handle = await open(scriptPath, 'wx', 0o600);
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== 'EEXIST') throw error;
        // A retained retry or a crash-recovered operation: adopt only the exact
        // planned script. Never overwrite a different file.
        const existing = await lstat(scriptPath);
        if (!existing.isFile() || existing.size !== payload.length) {
          return {
            ok: false,
            error: shellError(
              'REQUEST_CONFLICT',
              'launch',
              'the owned script path already names different content',
            ),
          };
        }
        const content = await readFile(scriptPath);
        if (sha256(content) !== digest) {
          return {
            ok: false,
            error: shellError(
              'REQUEST_CONFLICT',
              'launch',
              'the owned script path already names different content',
            ),
          };
        }
        recordOwned(identityOf(existing), directoryIdentity);
        return {
          ok: true,
          value: {
            scriptPath,
            scriptBytes: payload.length,
            sha256: digest,
            created: false,
          },
        };
      }
      // From this point a file exists because this call created it. Until its
      // exact identity or exact absence is proved, cleanup must stay pending.
      creation = 'uncertain';
      let openedIdentity: FileIdentity | null = null;
      const faults = input.faults ?? {};
      ownedHandle = handle;
      const observeHandle = async (): Promise<void> => {
        if (faults.stat === 'fail') return;
        try {
          openedIdentity = identityOf(await handle.stat());
          recordOwned(openedIdentity, directoryIdentity);
        } catch {
          // Stay uncertain; never classify an observation failure as absence.
        }
      };
      await observeHandle();
      try {
        await faults.beforeWrite?.();
        if (faults.write === 'fail') {
          throw new Error('injected shell script write failure');
        }
        await handle.writeFile(payload);
      } catch (error) {
        // Sample the still-open handle after the partial failure so the owned
        // partial keeps a stable identity before the descriptor closes.
        await observeHandle();
        await closeOwnedHandle().catch(() => undefined);
        if (openedIdentity !== null) {
          const current = await lstat(scriptPath).catch(() => null);
          if (
            current !== null &&
            current.isFile() &&
            sameFileIdentity(openedIdentity, identityOf(current))
          ) {
            // Best-effort immediate removal of the exact partial; ownership is
            // retained either way so cleanup can retry.
            await unlink(scriptPath).catch(() => undefined);
          }
        }
        return {
          ok: false,
          error: shellError(
            'INTERNAL',
            'launch',
            error instanceof Error
              ? error.message
              : 'shell script write failed',
          ),
        };
      }
      await observeHandle();
      let closeError: unknown = null;
      try {
        if (faults.close === 'fail') {
          throw new Error('injected shell script close failure');
        }
        await closeOwnedHandle();
      } catch (error) {
        closeError = error;
      }
      if (closeError !== null) {
        // The script exists and identity is retained if observed; a close error
        // is never absence and never loses the owned file.
        return {
          ok: false,
          error: shellError(
            'INTERNAL',
            'launch',
            closeError instanceof Error
              ? closeError.message
              : 'closing the script failed',
          ),
        };
      }
      if (openedIdentity === null) {
        return {
          ok: false,
          error: shellError(
            'INTERNAL',
            'launch',
            'could not observe the owned script identity',
          ),
        };
      }
      const fileStat = await lstat(scriptPath).catch(() => null);
      if (
        fileStat === null ||
        !fileStat.isFile() ||
        !sameFileIdentity(openedIdentity, identityOf(fileStat))
      ) {
        return {
          ok: false,
          error: shellError(
            'INTERNAL',
            'launch',
            'the materialized script identity changed before publication',
          ),
        };
      }
      return {
        ok: true,
        value: {
          scriptPath,
          scriptBytes: payload.length,
          sha256: digest,
          created: true,
        },
      };
    } catch (error) {
      return {
        ok: false,
        error: shellError(
          'INTERNAL',
          'launch',
          error instanceof Error
            ? error.message
            : 'shell materialization failed',
        ),
      };
    }
  };

  const materialize = (): Promise<ShellMaterializeResult> => {
    if (closing) {
      return Promise.resolve({
        ok: false,
        error: shellError(
          'OPERATION_TERMINAL',
          'launch',
          'cleanup has fenced this shell operation',
        ),
      });
    }
    if (materialization === null) {
      materialization = doMaterialize().then((result) => {
        if (!result.ok) materialization = null;
        return result;
      });
    }
    return materialization;
  };

  const runCleanup = async (): Promise<ShellCleanupResult> => {
    // An observed identity is not proof that its writer has finished.
    if (materialization !== null) {
      cleanupPhase = 'materializing';
      await materialization.catch(() => null);
    }
    if (ownedHandle !== null) {
      try {
        await closeOwnedHandle();
      } catch {
        return { removed: false, pending: true, reason: 'io-error' };
      }
    }
    if (materialized === null) {
      cleanupPhase = 'done';
      if (creation === 'uncertain') {
        return { removed: false, pending: true, reason: 'identity-unknown' };
      }
      return { removed: false, pending: false, reason: 'not-materialized' };
    }
    cleanupPhase = 'removing';
    const owned = materialized;
    try {
      const parent = await lstat(input.operationDirectory).catch(() => null);
      if (
        parent === null ||
        !parent.isDirectory() ||
        !sameDirectoryIdentity(owned.directory, identityOf(parent))
      ) {
        cleanupPhase = 'done';
        return { removed: false, pending: true, reason: 'identity-changed' };
      }
      const current = await lstat(scriptPath).catch(
        (error: NodeJS.ErrnoException) => {
          if (error.code === 'ENOENT') return null;
          throw error;
        },
      );
      if (current === null) {
        cleanupPhase = 'done';
        return { removed: false, pending: false, reason: null };
      }
      if (!current.isFile()) {
        cleanupPhase = 'done';
        return { removed: false, pending: true, reason: 'not-a-file' };
      }
      if (!sameFileIdentity(owned.file, identityOf(current))) {
        cleanupPhase = 'done';
        return { removed: false, pending: true, reason: 'identity-changed' };
      }
      // The operation directory is caller-owned; O_NOFOLLOW where available
      // refuses a symlink swap before unlink. A probe failure means identity
      // cannot be proved, except ENOENT which is proved absence.
      const noFollow = constants.O_NOFOLLOW ?? 0;
      let probe;
      try {
        probe = await open(scriptPath, constants.O_RDONLY | noFollow);
      } catch (error) {
        cleanupPhase = 'done';
        const code = (error as NodeJS.ErrnoException).code;
        if (code === 'ENOENT') {
          return { removed: false, pending: false, reason: null };
        }
        return {
          removed: false,
          pending: true,
          reason:
            code === 'ELOOP' || code === 'EMLINK'
              ? 'identity-changed'
              : 'io-error',
        };
      }
      try {
        const probeStat = await probe.stat();
        if (!sameFileIdentity(owned.file, identityOf(probeStat))) {
          cleanupPhase = 'done';
          return { removed: false, pending: true, reason: 'identity-changed' };
        }
      } finally {
        await probe.close().catch(() => undefined);
      }
      await unlink(scriptPath);
      cleanupPhase = 'done';
      return { removed: true, pending: false, reason: null };
    } catch {
      cleanupPhase = 'done';
      return { removed: false, pending: true, reason: 'io-error' };
    }
  };

  const startCleanup = (): Promise<ShellCleanupResult> => {
    cleanupSettled = false;
    lastCleanup = null;
    const job = runCleanup().then((result) => {
      cleanupSettled = true;
      lastCleanup = result;
      return result;
    });
    cleanupJob = job;
    return job;
  };

  const observeCleanup = async (
    job: Promise<ShellCleanupResult>,
  ): Promise<ShellCleanupResult> => {
    let timer: NodeJS.Timeout | null = null;
    const expired = new Promise<null>((resolve) => {
      timer = setTimeout(() => resolve(null), CLEANUP_OBSERVE_MS);
      timer.unref();
    });
    try {
      const observed = await Promise.race([job, expired]);
      if (observed !== null) return observed;
      return {
        removed: false,
        pending: true,
        reason:
          cleanupPhase === 'materializing'
            ? 'materialization-in-flight'
            : 'cleanup-in-flight',
      };
    } finally {
      if (timer !== null) clearTimeout(timer);
    }
  };

  const cleanup = async (
    settlement: ShellProcessSettlement,
  ): Promise<ShellCleanupResult> => {
    if (settlement === undefined) {
      return {
        removed: false,
        pending: true,
        reason: 'process-not-settled',
      };
    }
    if (settlement.kind !== 'never-dispatched') {
      const cleanupFacts = settlement.cleanup;
      if (
        settlement.kind !== 'cleanup-proved' ||
        cleanupFacts === undefined ||
        cleanupFacts === null ||
        cleanupFacts.complete !== true ||
        cleanupFacts.certainty !== 'proved' ||
        !Array.isArray(cleanupFacts.pending) ||
        cleanupFacts.pending.length !== 0
      ) {
        // A direct exit is not cleanup proof: a descendant or outstanding I/O
        // may still need the script path.
        return {
          removed: false,
          pending: true,
          reason: 'cleanup-not-proved',
        };
      }
    }
    // The close fence is synchronous and precedes every await.
    closing = true;
    const retry =
      cleanupJob !== null &&
      cleanupSettled &&
      lastCleanup !== null &&
      lastCleanup.pending;
    const started = cleanupJob === null || retry;
    const job = started ? startCleanup() : cleanupJob;
    if (job === null) {
      return { removed: false, pending: true, reason: 'io-error' };
    }
    const observed = await observeCleanup(job);
    if (!started && observed.removed) {
      // The retained job removed the script; this joining call did not.
      return {
        removed: false,
        pending: observed.pending,
        reason: observed.reason,
      };
    }
    return observed;
  };

  return {
    ok: true,
    value: {
      requestId: input.requestId,
      configVersion: input.configVersion,
      operationId: input.operationId,
      engine: engine.engine,
      enginePath: engine.path,
      engineVersion: engine.version,
      profile,
      interactive,
      decoder: spec.decoder ?? defaultDecoder(engine.engine),
      mode: spec.mode,
      cwd,
      env,
      stdin,
      script: {
        path: scriptPath,
        bytes: payload.length,
        sha256: digest,
        encoding,
      },
      invocation,
      materialize,
      cleanup,
    },
  };
}

/**
 * Typed requirement for the structured cmdFile path. It never builds a command
 * line: `cmd /c` parsing is not CRT argv parsing, and JSON quoting is not shell
 * escaping. The backend must accept one tested command line.
 */
export function cmdFileInvocationRequirement(
  spec: CmdFileSpec,
  program: string,
): ShellRawCommandLineSeam {
  const invalid = (message: string, code: OperationError['code']) => {
    const error = shellError(code, 'admission', message);
    throw Object.assign(new Error(error.message), error);
  };
  if (typeof program !== 'string' || program.length === 0) {
    invalid('cmdFile program must be a non-empty string', 'ARGUMENT_INVALID');
  }
  if (typeof spec.path !== 'string' || spec.path.length === 0) {
    invalid('cmdFile path must be a non-empty string', 'ARGUMENT_INVALID');
  }
  if (hasNul(program)) {
    invalid('cmdFile program contains NUL', 'ARGUMENT_NUL');
  }
  if (hasNul(spec.path)) {
    invalid('cmdFile path contains NUL', 'ARGUMENT_NUL');
  }
  const args = spec.args ?? [];
  if (!Array.isArray(args)) {
    invalid('cmdFile args must be an array', 'ARGUMENT_INVALID');
  }
  for (const argument of args) {
    if (typeof argument !== 'string') {
      invalid('cmdFile args must be strings', 'ARGUMENT_INVALID');
    }
    if (hasNul(argument)) {
      invalid('cmdFile argument contains NUL', 'ARGUMENT_NUL');
    }
  }
  // Empty argv elements are valid and are preserved by the tested cmd quoter.
  return {
    method: 'spawn-command-line',
    argvParser: 'crt',
    commandLine: null,
    requirement: 'cmd-c-parsing',
    detail:
      'cmdFile paths are executed by cmd; the broker must supply an exact tested command line through the backend seam, including /d to disable AutoRun',
  };
}
