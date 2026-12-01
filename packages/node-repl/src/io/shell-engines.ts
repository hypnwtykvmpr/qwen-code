/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Host-owned shell engine discovery.
 *
 * Discovery is a one-time, sequential probe of the byte-mode engines this
 * adapter supports. It uses the existing ProcessBackend claim/allocate/spawn
 * seam and publishes an engine only after an
 * observed exit 0, both exact producer ends, every collected output callback
 * settled, a validated bounded version string, an unchanged executable
 * identity and exact cleanup/release proof.
 *
 * Lifecycle invariants:
 *  - A claim is registered before any await and the deadline observer starts
 *    with the claim, so a held allocation or launch is bounded.
 *  - A timeout revokes and cancels; it never launches after the deadline.
 *  - Allocation/launch/cleanup jobs are retained; dispose observes them
 *    bounded and never starts a duplicate cleanup while one is held.
 *  - Output beyond the shared 4096-byte cap is tracked as overflow and can
 *    never publish a version.
 *
 * `resolve` and `io_explain` reuse the discovered identity only: they never
 * spawn or write, and they never substitute another engine.
 */

import { existsSync, readFileSync, realpathSync, statSync } from 'node:fs';
import { realpath, stat } from 'node:fs/promises';
import path from 'node:path';

import type {
  CapturedProcessConfig,
  CleanupFacts,
  LaunchClaim,
  OutputCallbackResult,
  ProcessBackend,
  ProcessExitFact,
  ProcessStreamAllocation,
  ProducerEndFact,
} from './process-contract.js';
import { inputCreditContract } from './operations.js';
import type { ResolvedShellEngine } from './shell.js';
import type { LimitSet, OperationError, Owner, ShellSpec } from './types.js';

export const SHELL_PROBE_DEADLINE_MS = 3_000;
export const SHELL_PROBE_OUTPUT_CAP_BYTES = 4_096;
export const SHELL_PROBE_ARGV = Object.freeze([
  '-NoLogo',
  '-NoProfile',
  '-NonInteractive',
  '-Command',
  '$PSVersionTable.PSVersion.ToString()',
]);

/** Each engine answers a bounded version probe with its own arguments. */
const SHELL_PROBE_ARGS: Record<ShellSpec['engine'], readonly string[]> = {
  pwsh: SHELL_PROBE_ARGV,
  'windows-powershell': SHELL_PROBE_ARGV,
  bash: ['--version'],
  zsh: ['--version'],
  sh: ['--version'],
  cmd: ['/d', '/c', 'ver'],
};

// Linux /bin/sh can be dash, which supports -c but has no --version option.
const POSIX_SH_WITNESS = 'node-repl-posix-sh';
const POSIX_SH_PROBE = ['-c', `printf '%s\\n' '${POSIX_SH_WITNESS}'`];

/**
 * A Windows bash must be Git for Windows. System32/bash.exe and the
 * WindowsApps alias both launch WSL, which is never started here, not even by a
 * probe. Candidates are identified statically before any spawn by their own
 * MSYS/Git markers and rejected by installation path.
 */
const GIT_BASH_MARKERS = ['MSYS2', 'msys-2.0.dll', 'cygwin'];
const GIT_BASH_MAX_BYTES = 64 * 1024 * 1024;

function systemRoot(): string {
  return process.env['SystemRoot'] ?? 'C:\\Windows';
}

/** True only for a positively identified Git for Windows bash binary. */
export function isGitBashBinary(candidate: string): boolean {
  try {
    const real = realpathSync(candidate);
    const upper = real.toUpperCase();
    if (upper.startsWith(systemRoot().toUpperCase() + '\\')) return false;
    if (upper.includes('\\WINDOWSAPPS\\')) return false;
    const stats = statSync(real);
    if (!stats.isFile() || stats.size === 0) return false;
    if (stats.size > GIT_BASH_MAX_BYTES) return false;
    const bytes = readFileSync(real);
    return GIT_BASH_MARKERS.some((marker) =>
      bytes.includes(Buffer.from(marker, 'latin1')),
    );
  } catch {
    return false;
  }
}

/**
 * A Git for Windows installation carries all three paths relative to its own
 * root. The nearest ancestor of a resolved git.exe that carries them is that
 * root, which matters when PATH resolves `<Git>/ucrt64/bin/git.exe` or
 * `<Git>/mingw64/bin/git.exe`: a fixed two-level parent would name the
 * environment directory instead of the installation.
 */
const GIT_INSTALL_LAYOUT = [
  ['cmd', 'git.exe'],
  ['bin', 'bash.exe'],
  ['usr', 'bin', 'msys-2.0.dll'],
] as const;

export function gitInstallationRoot(git: string): string | null {
  let directory = path.dirname(git);
  for (let depth = 0; depth < 5; depth += 1) {
    if (
      GIT_INSTALL_LAYOUT.every((segments) =>
        existsSync(path.join(directory, ...segments)),
      )
    ) {
      return directory;
    }
    const parent = path.dirname(directory);
    if (parent === directory) return null;
    directory = parent;
  }
  return null;
}

/** The one System32 cmd.exe named by the environment, never a PATH match. */
export function systemCmdPath(): string | null {
  try {
    const expected = systemRoot() + '\\System32\\cmd.exe';
    const real = realpathSync(expected);
    if (real.toUpperCase() !== expected.toUpperCase()) return null;
    return statSync(real).isFile() ? real : null;
  } catch {
    return null;
  }
}

const VERSION = /^\d+\.\d+(?:\.\d+){0,2}(?:[-+][0-9A-Za-z.-]+)?$/;
const VERSION_MAX_CHARS = 64;
const PROBE_OPERATION = 'shell.discover';
const OBSERVE_MS = 250;
/** A probe that outlived its budget still owns native work; fixing that
 *  emptiness must not inherit the spent probe deadline. */
const SHELL_PROBE_RELEASE_MS = 2_000;
const TIMEOUT = Symbol('shell-probe-timeout');

export interface ShellEngineFingerprint {
  readonly realPath: string;
  readonly dev: number;
  readonly ino: number;
  readonly size: number;
  readonly mtimeMs: number;
  readonly birthtimeMs: number;
}

export interface ShellEngineDiscoveryInput {
  readonly backend: ProcessBackend;
  readonly owner: Owner;
  readonly env: Readonly<Record<string, string>>;
  readonly cwd: string;
  readonly limits: LimitSet;
  readonly mintRequestId: () => string;
  /** Injectable for portable host tests; defaults to process.platform. */
  readonly platform?: NodeJS.Platform;
  /** Injectable probe deadline; production default is 3000ms. */
  readonly probeDeadlineMs?: number;
  /** Test seam for a held executable observation; defaults to the host stat. */
  readonly fingerprint?: (
    path: string,
  ) => Promise<ShellEngineFingerprint | null>;
}

export type ShellEngineResolveResult =
  | { readonly ok: true; readonly value: ResolvedShellEngine }
  | { readonly ok: false; readonly error: OperationError };

export interface ShellEngineInventory {
  readonly engines: readonly ResolvedShellEngine[];
  resolve(input: {
    readonly engine: ShellSpec['engine'];
    readonly cwd: string;
    readonly env: Readonly<Record<string, string>>;
  }): Promise<ShellEngineResolveResult>;
  dispose(): Promise<{
    readonly complete: boolean;
    readonly pending: readonly string[];
  }>;
}

type Fingerprint = ShellEngineFingerprint;

interface DiscoveredEngine {
  readonly value: ResolvedShellEngine;
  readonly program: string;
  readonly fingerprint: Fingerprint;
}

interface PendingProbe {
  readonly claim: LaunchClaim;
  readonly controller: AbortController;
  allocation: Promise<ProcessStreamAllocation> | null;
  launch: Promise<void> | null;
  cleanup: Promise<boolean> | null;
}

interface ProbeResult {
  readonly program: string;
  /** The probe reached a conclusion about this engine (not an unobserved timeout). */
  readonly observed?: boolean;
  readonly fingerprint: Fingerprint | null;
  readonly version: string | null;
  readonly releaseProved: boolean;
  readonly timedOut?: boolean;
}

interface Deadline {
  readonly promise: Promise<void>;
  fire(): void;
  stop(): void;
}

type ProbeOutcome =
  | { readonly kind: 'exit'; readonly fact: ProcessExitFact }
  | { readonly kind: 'failure'; readonly error: OperationError };

function shellUnavailable(
  message: string,
  alternatives: readonly string[],
): OperationError {
  return {
    code: 'CAPABILITY_UNAVAILABLE',
    phase: 'admission',
    message,
    retryable: false,
    capability: 'io.shell',
    alternatives: [...alternatives],
  };
}

function invalid(message: string, dimension: string): OperationError {
  return {
    code: 'ARGUMENT_INVALID',
    phase: 'admission',
    message,
    retryable: false,
    dimension,
  };
}

function resolutionDeadlineError(): OperationError {
  return {
    code: 'DEADLINE_EXPIRED',
    phase: 'lookup',
    message: 'shell engine resolution did not finish before its deadline',
    retryable: true,
    certainty: 'uncertain',
    nextStep: 'retry engine discovery or resolution',
  };
}

function deadlineError(): OperationError {
  return {
    code: 'DEADLINE_EXPIRED',
    phase: 'running',
    message: 'the shell engine probe deadline elapsed',
    retryable: false,
    certainty: 'proved',
  };
}

function cleanupProved(facts: CleanupFacts | null): boolean {
  return (
    facts !== null &&
    facts.complete === true &&
    facts.certainty === 'proved' &&
    facts.pending.length === 0
  );
}

export async function fingerprintExecutable(
  path: string,
): Promise<ShellEngineFingerprint | null> {
  const real = await realpath(path).catch(() => null);
  if (real === null) return null;
  const stats = await stat(real).catch(() => null);
  if (stats === null || !stats.isFile()) return null;
  return {
    realPath: real,
    dev: stats.dev,
    ino: stats.ino,
    size: stats.size,
    mtimeMs: stats.mtimeMs,
    birthtimeMs: stats.birthtimeMs,
  };
}

function sameFingerprint(left: Fingerprint, right: Fingerprint): boolean {
  return (
    left.realPath === right.realPath &&
    left.dev === right.dev &&
    left.ino === right.ino &&
    left.size === right.size &&
    left.mtimeMs === right.mtimeMs &&
    left.birthtimeMs === right.birthtimeMs
  );
}

function endsMatch(
  expected: Readonly<{ stdout: number; stderr: number }>,
  stdoutEnd: ProducerEndFact | null,
  stderrEnd: ProducerEndFact | null,
): boolean {
  if (
    stdoutEnd === null ||
    stderrEnd === null ||
    stdoutEnd.kind !== 'eof' ||
    stderrEnd.kind !== 'eof'
  ) {
    return false;
  }
  return (
    stdoutEnd.finalOffset === expected.stdout &&
    stderrEnd.finalOffset === expected.stderr
  );
}

/** Extract the engine's own version string from bounded probe output. */
export function versionText(engine: ShellSpec['engine'], text: string): string {
  if (engine === 'cmd') {
    const bracketed = /\[Version ([^\]]+)\]/i.exec(text);
    if (bracketed !== null) return bracketed[1]!.trim();
  }
  if (engine !== 'pwsh' && engine !== 'windows-powershell') {
    const first = text.split(/\r?\n/).find((line) => line.trim().length > 0);
    const token = first?.match(/\d+\.\d+(?:\.\d+){0,2}/)?.[0];
    if (token !== undefined) return token;
  }
  return text.trim();
}

function validVersion(text: string): string | null {
  const trimmed = text.trim();
  if (
    trimmed.length === 0 ||
    trimmed.length > VERSION_MAX_CHARS ||
    !VERSION.test(trimmed)
  ) {
    return null;
  }
  return trimmed;
}

function startDeadline(milliseconds: number): Deadline {
  let resolve: () => void = () => undefined;
  const promise = new Promise<void>((done) => {
    resolve = done;
  });
  let fired = false;
  const fire = (): void => {
    if (fired) return;
    fired = true;
    resolve();
  };
  const handle = setTimeout(fire, milliseconds);
  handle.unref();
  return {
    promise,
    fire,
    stop: () => clearTimeout(handle),
  };
}

async function observe<T>(
  job: Promise<T>,
  timeoutMs: number,
): Promise<T | null> {
  let handle: NodeJS.Timeout | null = null;
  const expired = new Promise<null>((resolve) => {
    const timer = setTimeout(() => resolve(null), timeoutMs);
    timer.unref();
    handle = timer;
  });
  try {
    return await Promise.race([job, expired]);
  } finally {
    if (handle !== null) clearTimeout(handle);
  }
}

async function raceDeadline<T>(
  job: Promise<T>,
  deadline: Promise<void>,
): Promise<T | typeof TIMEOUT> {
  const timeout = deadline.then((): typeof TIMEOUT => TIMEOUT);
  return Promise.race<T | typeof TIMEOUT>([job, timeout]);
}

export async function discoverShellEngines(
  input: ShellEngineDiscoveryInput,
): Promise<ShellEngineInventory> {
  if (
    typeof input.cwd !== 'string' ||
    input.cwd.length === 0 ||
    typeof input.env !== 'object' ||
    input.env === null ||
    typeof input.mintRequestId !== 'function'
  ) {
    const error = invalid(
      'discovery requires cwd, env and a request-id minter',
      'engine',
    );
    throw Object.assign(new Error(error.message), error);
  }
  const probeDeadlineMs =
    input.probeDeadlineMs === undefined
      ? SHELL_PROBE_DEADLINE_MS
      : input.probeDeadlineMs;
  if (
    !Number.isSafeInteger(probeDeadlineMs) ||
    probeDeadlineMs <= 0 ||
    probeDeadlineMs > SHELL_PROBE_DEADLINE_MS * 10
  ) {
    throw Object.assign(
      new Error('probeDeadlineMs is not a bounded positive count'),
      invalid('probeDeadlineMs is not a bounded positive count', 'deadline'),
    );
  }
  const platform = input.platform ?? process.platform;
  const engines: DiscoveredEngine[] = [];
  const pending = new Map<string, PendingProbe>();
  const clock = () => input.backend.clock().nowMs();
  const fingerprintOf = input.fingerprint ?? fingerprintExecutable;
  // cmd is managed only when the bundle advertises the raw command-line
  // adapter it needs; a bundle without it never probes or offers cmd.
  const targets: Array<ShellSpec['engine']> =
    platform === 'win32'
      ? [
          'pwsh',
          'windows-powershell',
          'bash',
          ...(input.backend.capabilities().rawCommandLine === true
            ? (['cmd'] as const)
            : []),
        ]
      : ['pwsh', 'bash', 'zsh', 'sh'];

  const revoke = (state: PendingProbe, error: OperationError): void => {
    if (!state.controller.signal.aborted) state.controller.abort(error);
    void input.backend.cancel(state.claim).catch(() => undefined);
  };

  const releaseProbe = async (
    operationId: string,
    state: PendingProbe,
    cancelFirst: boolean,
    deadlineNativeMs: number,
  ): Promise<boolean> => {
    const remaining = () => Math.max(0, deadlineNativeMs - clock());
    if (state.allocation !== null) {
      const settled = await observe(
        state.allocation.then(
          () => true,
          () => true,
        ),
        remaining() > 0 ? remaining() : OBSERVE_MS,
      );
      if (settled !== true) return false;
    }
    if (state.launch !== null) {
      const settled = await observe(
        state.launch.then(
          () => true,
          () => true,
        ),
        remaining() > 0 ? remaining() : OBSERVE_MS,
      );
      if (settled !== true) return false;
    }
    if (state.cleanup === null) {
      const job = (async () => {
        if (cancelFirst) {
          await input.backend.cancel(state.claim).catch(() => undefined);
        }
        await input.backend.cleanup(state.claim).catch(() => null);
        const released = await input.backend
          .release(state.claim)
          .catch(() => null);
        if (cleanupProved(released)) {
          pending.delete(operationId);
          return true;
        }
        pending.set(operationId, state);
        return false;
      })();
      state.cleanup = job;
      void job.finally(() => {
        if (state.cleanup === job) state.cleanup = null;
      });
    }
    const cleanupJob = state.cleanup;
    if (cleanupJob === null) return false;
    // Before the sampled deadline the observer uses the remaining probe time;
    // after it, cleanup keeps its own small bounded window.
    const observed = await observe(
      cleanupJob,
      remaining() > 0 ? remaining() : OBSERVE_MS,
    );
    return observed === true;
  };

  const resolveProgramPath = async (
    program: string,
  ): Promise<string | null> => {
    const resolved = await input.backend
      .resolveProgram({ program, cwd: input.cwd, env: input.env })
      .catch(() => null);
    return resolved?.path ?? null;
  };
  let gitBash: Promise<string | null> | null = null;
  const gitBashCandidate = (): Promise<string | null> => {
    if (gitBash !== null) return gitBash;
    gitBash = (async () => {
      const git = await resolveProgramPath('git');
      if (git === null) return null;
      const root = gitInstallationRoot(git);
      if (root === null) return null;
      for (const candidate of [
        path.join(root, 'bin', 'bash.exe'),
        path.join(root, 'usr', 'bin', 'bash.exe'),
      ]) {
        if (isGitBashBinary(candidate)) return candidate;
      }
      return null;
    })();
    return gitBash;
  };
  /** The program a probe may execute, or null when no safe candidate exists. */
  const programFor = async (
    engine: ShellSpec['engine'],
  ): Promise<string | null> => {
    if (engine === 'cmd') return systemCmdPath();
    if (engine === 'bash' && platform === 'win32') return gitBashCandidate();
    return engine === 'windows-powershell' ? 'powershell' : engine;
  };

  const timedOut = new Set<ShellSpec['engine']>();
  /** Engines whose probe ran; a stopped discovery leaves the rest unreached. */
  const attempted = new Set<ShellSpec['engine']>();
  /** Engines whose probe ended without proving its own release. */
  const unprovenProbe = new Set<ShellSpec['engine']>();
  /** Engines whose latest probe reached a conclusion about the engine. */
  const definitive = new Set<ShellSpec['engine']>();
  let discoveryStopped = false;
  const probe = async (
    engine: ShellSpec['engine'],
  ): Promise<ProbeResult | null> => {
    const program = await programFor(engine);
    // No safe candidate: nothing is spawned and the engine is provably absent.
    if (program === null) return null;
    const deadlineNativeMs = clock() + probeDeadlineMs;
    const deadline = startDeadline(Math.max(0, deadlineNativeMs - clock()));
    const releaseWindow = () =>
      Math.max(deadlineNativeMs, clock() + SHELL_PROBE_RELEASE_MS);
    try {
      const resolved = await raceDeadline(
        input.backend
          .resolveProgram({ program, cwd: input.cwd, env: input.env })
          .catch(() => null),
        deadline.promise,
      );
      if (resolved === TIMEOUT) {
        return {
          program,
          fingerprint: null,
          version: null,
          releaseProved: true,
          timedOut: true,
        };
      }
      if (resolved === null || resolved.path === null) return null;
      const before = await raceDeadline(
        fingerprintOf(resolved.path),
        deadline.promise,
      );
      if (before === TIMEOUT) {
        return {
          program,
          fingerprint: null,
          version: null,
          releaseProved: true,
          timedOut: true,
        };
      }
      if (before === null) return null;
      if (clock() >= deadlineNativeMs) {
        return {
          program,
          fingerprint: before,
          version: null,
          releaseProved: true,
          timedOut: true,
        };
      }

      const operationId = `${PROBE_OPERATION}.${engine}`;
      const controller = new AbortController();
      let claim: LaunchClaim;
      try {
        claim = input.backend.claim(
          input.owner,
          operationId,
          input.mintRequestId(),
          controller.signal,
        );
      } catch {
        return null;
      }
      // Register the claim before every await and start the deadline with it.
      const state: PendingProbe = {
        claim,
        controller,
        allocation: null,
        launch: null,
        cleanup: null,
      };
      pending.set(operationId, state);
      if (clock() >= deadlineNativeMs) {
        revoke(state, deadlineError());
        const released = await releaseProbe(
          operationId,
          state,
          true,
          releaseWindow(),
        );
        return {
          program,
          fingerprint: before,
          version: null,
          releaseProved: released,
          timedOut: true,
        };
      }
      const probePosixSh = platform === 'linux' && engine === 'sh';
      const config: CapturedProcessConfig = {
        owner: input.owner,
        configVersion: 1,
        program: before.realPath,
        argv: probePosixSh ? POSIX_SH_PROBE : SHELL_PROBE_ARGS[engine],
        cwd: input.cwd,
        env: input.env,
        stdin: 'closed',
        output: { capture: 'discard' },
        limits: input.limits,
      };
      const allocationJob = input.backend.allocateStreams(claim, config);
      state.allocation = allocationJob;
      let allocation: ProcessStreamAllocation | typeof TIMEOUT;
      try {
        allocation = await raceDeadline(allocationJob, deadline.promise);
      } catch {
        const released = await releaseProbe(
          operationId,
          state,
          true,
          releaseWindow(),
        );
        return {
          program,
          fingerprint: before,
          version: null,
          releaseProved: released,
        };
      }
      if (allocation === TIMEOUT) {
        // Never launch a late allocation. Revoke and retain for dispose.
        revoke(state, deadlineError());
        return {
          program,
          fingerprint: before,
          version: null,
          releaseProved: false,
          timedOut: true,
        };
      }
      if (clock() >= deadlineNativeMs) {
        revoke(state, deadlineError());
        const released = await releaseProbe(
          operationId,
          state,
          true,
          releaseWindow(),
        );
        return {
          program,
          fingerprint: before,
          version: null,
          releaseProved: released,
          timedOut: true,
        };
      }
      const streams = allocation;

      let exitFact: ProcessExitFact | null = null;
      let stdoutEnd: ProducerEndFact | null = null;
      let stderrEnd: ProducerEndFact | null = null;
      const inFlight = new Set<Promise<OutputCallbackResult>>();
      let completionDone = false;
      let resolveCompletion: (outcome: ProbeOutcome) => void = () => undefined;
      const completion = new Promise<ProbeOutcome>((resolve) => {
        resolveCompletion = resolve;
      });
      const settleCompletion = (outcome: ProbeOutcome): void => {
        if (completionDone) return;
        completionDone = true;
        resolveCompletion(outcome);
      };
      const checkCompletion = (): void => {
        if (
          exitFact !== null &&
          stdoutEnd !== null &&
          stderrEnd !== null &&
          inFlight.size === 0
        ) {
          settleCompletion({ kind: 'exit', fact: exitFact });
        }
      };

      const chunks = { stdout: [] as Buffer[], stderr: [] as Buffer[] };
      const expected = { stdout: 0, stderr: 0 };
      let outputInvalid = false;
      let remaining = SHELL_PROBE_OUTPUT_CAP_BYTES;
      let overflow = false;
      const collect = (
        direction: 'stdout' | 'stderr',
        bytes: Uint8Array,
      ): void => {
        if (remaining <= 0) {
          if (bytes.length > 0) overflow = true;
          return;
        }
        if (bytes.length > remaining) overflow = true;
        const take = Math.min(remaining, bytes.length);
        if (take <= 0) return;
        chunks[direction].push(Buffer.from(bytes.subarray(0, take)));
        remaining -= take;
      };

      let launchJob: Promise<void>;
      if (clock() >= deadlineNativeMs) {
        revoke(state, deadlineError());
        const released = await releaseProbe(
          operationId,
          state,
          true,
          releaseWindow(),
        );
        return {
          program,
          fingerprint: before,
          version: null,
          releaseProved: released,
          timedOut: true,
        };
      }
      try {
        launchJob = input.backend.spawn({
          claim,
          config,
          streams,
          input: inputCreditContract(input.limits),
          deadlineNativeMs,
          onOutput: (direction, batch) => {
            const task = (async (): Promise<OutputCallbackResult> => {
              try {
                if (batch.offset !== expected[direction]) outputInvalid = true;
                expected[direction] = batch.offset + batch.bytes.length;
                collect(direction, batch.bytes);
                return { acceptedBytes: batch.bytes.length, error: null };
              } catch {
                overflow = true;
                return {
                  acceptedBytes: 0,
                  error: {
                    code: 'INTERNAL',
                    phase: 'running',
                    message: 'shell probe output collection failed',
                    retryable: false,
                  },
                };
              }
            })();
            inFlight.add(task);
            void task.then(
              () => {
                inFlight.delete(task);
                checkCompletion();
              },
              () => {
                inFlight.delete(task);
                checkCompletion();
              },
            );
            return task;
          },
          onProducerEnd: (direction, end) => {
            if (direction === 'stdout') stdoutEnd = end;
            else stderrEnd = end;
            checkCompletion();
          },
          onExit: (fact) => {
            exitFact = fact;
            checkCompletion();
          },
          onDeadline: () => deadline.fire(),
          onCleanup: () => undefined,
          onFailure: (error) => settleCompletion({ kind: 'failure', error }),
        });
        state.launch = launchJob;
      } catch {
        const released = await releaseProbe(
          operationId,
          state,
          true,
          releaseWindow(),
        );
        return {
          program,
          fingerprint: before,
          version: null,
          releaseProved: released,
        };
      }
      let launched: void | typeof TIMEOUT;
      try {
        launched = await raceDeadline(launchJob, deadline.promise);
      } catch {
        const released = await releaseProbe(
          operationId,
          state,
          true,
          releaseWindow(),
        );
        return {
          program,
          fingerprint: before,
          version: null,
          releaseProved: released,
        };
      }
      if (launched === TIMEOUT) {
        // The launch call was already issued; revoke and retain the launch job.
        revoke(state, deadlineError());
        return {
          program,
          fingerprint: before,
          version: null,
          releaseProved: false,
          timedOut: true,
        };
      }

      let observed: ProbeOutcome | typeof TIMEOUT;
      try {
        observed = await raceDeadline(completion, deadline.promise);
      } catch {
        const released = await releaseProbe(
          operationId,
          state,
          true,
          releaseWindow(),
        );
        return {
          program,
          fingerprint: before,
          version: null,
          releaseProved: released,
        };
      }
      if (observed === TIMEOUT) {
        revoke(state, deadlineError());
        const released = await releaseProbe(
          operationId,
          state,
          true,
          releaseWindow(),
        );
        return {
          program,
          fingerprint: before,
          version: null,
          releaseProved: released,
          observed: true,
          timedOut: true,
        };
      }
      if (observed.kind === 'failure') {
        revoke(state, observed.error);
        const released = await releaseProbe(
          operationId,
          state,
          true,
          releaseWindow(),
        );
        return {
          program,
          fingerprint: before,
          version: null,
          releaseProved: released,
        };
      }

      const fact = observed.fact;
      if (clock() >= deadlineNativeMs) {
        revoke(state, deadlineError());
        const released = await releaseProbe(
          operationId,
          state,
          true,
          releaseWindow(),
        );
        return {
          program,
          fingerprint: before,
          version: null,
          releaseProved: released,
          timedOut: true,
        };
      }
      let version: string | null = null;
      if (
        !overflow &&
        !outputInvalid &&
        endsMatch(expected, stdoutEnd, stderrEnd) &&
        fact.exitCode === 0 &&
        fact.signal === null &&
        fact.certainty === 'proved'
      ) {
        const output = Buffer.concat(chunks.stdout).toString('utf8');
        if (probePosixSh) {
          if (output === POSIX_SH_WITNESS + '\n' && expected.stderr === 0) {
            version = 'unversioned';
          }
        } else {
          version = validVersion(versionText(engine, output));
        }
      }
      let expired = false;
      if (version !== null) {
        const after = await raceDeadline(
          fingerprintOf(before.realPath),
          deadline.promise,
        );
        if (after === TIMEOUT) {
          version = null;
          expired = true;
        } else if (after === null || !sameFingerprint(before, after)) {
          version = null;
        }
      }
      if (clock() >= deadlineNativeMs) {
        version = null;
        expired = true;
      }
      const released = await releaseProbe(
        operationId,
        state,
        overflow || outputInvalid,
        releaseWindow(),
      );
      if (clock() >= deadlineNativeMs) {
        version = null;
        expired = true;
      }
      return {
        program,
        fingerprint: before,
        version: released ? version : null,
        releaseProved: released,
        observed: true,
        ...(expired ? { timedOut: true } : {}),
      };
    } finally {
      deadline.stop();
    }
  };

  /** Publish or discard one probe, recording whether its release was proved. */
  const probeTarget = async (engine: ShellSpec['engine']): Promise<boolean> => {
    const result = await probe(engine);
    attempted.add(engine);
    if (result === null) {
      // No executable under that name: a definitive absence.
      definitive.add(engine);
      unprovenProbe.delete(engine);
      timedOut.delete(engine);
      return true;
    }
    if (result.observed === true) definitive.add(engine);
    else definitive.delete(engine);
    if (result.timedOut === true) timedOut.add(engine);
    else timedOut.delete(engine);
    if (result.version !== null && result.fingerprint !== null) {
      engines.push({
        value: {
          engine,
          path: result.fingerprint.realPath,
          version: result.version,
          platform,
        },
        program: result.program,
        fingerprint: result.fingerprint,
      });
    }
    if (!result.releaseProved) {
      // Incomplete cleanup or unresolved effects: stop and retain.
      unprovenProbe.add(engine);
      discoveryStopped = true;
      return false;
    }
    unprovenProbe.delete(engine);
    return true;
  };

  /** Probe every target whose result is not proved yet, one bounded attempt each. */
  const resumeDiscovery = async (): Promise<void> => {
    for (const engine of targets) {
      if (
        attempted.has(engine) &&
        !timedOut.has(engine) &&
        !unprovenProbe.has(engine)
      )
        continue;
      if (!(await probeTarget(engine))) return;
    }
    if (unprovenProbe.size === 0 && pending.size === 0)
      discoveryStopped = false;
  };

  for (const engine of targets) {
    if (!(await probeTarget(engine))) break;
  }

  let disposeJob: Promise<{
    complete: boolean;
    pending: readonly string[];
  }> | null = null;
  const runDispose = async (): Promise<{
    complete: boolean;
    pending: readonly string[];
  }> => {
    for (const [operationId, state] of [...pending]) {
      // A probe outlives its own budget; dispose only has cleanup's window.
      await releaseProbe(
        operationId,
        state,
        true,
        clock() + SHELL_PROBE_RELEASE_MS,
      );
    }
    return {
      complete: pending.size === 0,
      pending: [...pending.keys()],
    };
  };
  const dispose = (): Promise<{
    complete: boolean;
    pending: readonly string[];
  }> => {
    if (pending.size === 0) {
      return Promise.resolve({
        complete: true,
        pending: [] as readonly string[],
      });
    }
    if (disposeJob === null) {
      disposeJob = runDispose().finally(() => {
        disposeJob = null;
      });
    }
    return disposeJob;
  };

  const inventory: ShellEngineInventory = {
    engines: Object.freeze(engines.map((entry) => entry.value)),
    async resolve(request) {
      if (
        typeof request !== 'object' ||
        request === null ||
        typeof request.engine !== 'string' ||
        typeof request.cwd !== 'string' ||
        request.cwd.length === 0 ||
        typeof request.env !== 'object' ||
        request.env === null
      ) {
        return {
          ok: false,
          error: invalid('resolve requires engine, cwd and env', 'engine'),
        };
      }
      const known = engines.find(
        (entry) => entry.value.engine === request.engine,
      );
      const alternatives = engines.map((entry) => entry.value.engine);
      if (known === undefined) {
        const requested = request.engine as ShellSpec['engine'];
        const unavailable = {
          ok: false as const,
          error: shellUnavailable(
            `shell engine '${requested}' is not available on this host`,
            alternatives,
          ),
        };
        // A platform that never probes this engine cannot serve it at all, so
        // its absence is proved here and now; a stopped discovery says nothing
        // about it.
        if (!targets.includes(requested)) return unavailable;
        const unsettled =
          timedOut.has(requested) ||
          unprovenProbe.has(requested) ||
          discoveryStopped ||
          !attempted.has(requested);
        if (unsettled) {
          // Retained claims get their own cleanup window. A claim that is
          // released here is evidence about the probe, not an obstacle.
          for (const [operationId, state] of [...pending]) {
            await releaseProbe(
              operationId,
              state,
              true,
              clock() + SHELL_PROBE_RELEASE_MS,
            );
          }
          if (pending.size === 0) discoveryStopped = false;
          // A timed-out or unreached probe is not evidence of absence: run the
          // probe again inside this request's budget and decide from a result.
          await resumeDiscovery();
        }
        const settled = engines.find(
          (entry) => entry.value.engine === requested,
        );
        if (settled !== undefined)
          return { ok: true, value: { ...settled.value } };
        // A probe that finished and proved its own release is evidence: no
        // usable managed engine exists under that name, so the refusal is
        // proved rather than uncertain. Only a retained claim, or a probe whose
        // release is still unproved, keeps the answer open.
        if (
          unprovenProbe.has(requested) ||
          !definitive.has(requested) ||
          pending.size > 0
        )
          return { ok: false, error: resolutionDeadlineError() };
        timedOut.delete(requested);
        return unavailable;
      }
      const deadlineNativeMs = clock() + probeDeadlineMs;
      const deadline = startDeadline(Math.max(0, deadlineNativeMs - clock()));
      try {
        const resolved = await raceDeadline(
          input.backend
            .resolveProgram({
              program: known.program,
              cwd: request.cwd,
              env: request.env,
            })
            .catch(() => null),
          deadline.promise,
        );
        if (resolved === TIMEOUT || clock() >= deadlineNativeMs) {
          return { ok: false, error: resolutionDeadlineError() };
        }
        if (resolved === null || resolved.path === null) {
          return {
            ok: false,
            error: shellUnavailable(
              `shell engine '${request.engine}' no longer resolves`,
              alternatives,
            ),
          };
        }
        const current = await raceDeadline(
          fingerprintOf(resolved.path),
          deadline.promise,
        );
        if (current === TIMEOUT || clock() >= deadlineNativeMs) {
          return { ok: false, error: resolutionDeadlineError() };
        }
        if (current === null || !sameFingerprint(known.fingerprint, current)) {
          return {
            ok: false,
            error: shellUnavailable(
              `shell engine '${request.engine}' changed since discovery`,
              alternatives,
            ),
          };
        }
        return { ok: true, value: { ...known.value } };
      } finally {
        deadline.stop();
      }
    },
    dispose,
  };
  return inventory;
}
