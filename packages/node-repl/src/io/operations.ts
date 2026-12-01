/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Pure, bounded request normalization and public-record projection for managed
 * operations.
 *
 * Nothing here launches work, reads a clock, resolves an executable or mutates
 * a session. The broker resolves retained identity and fresh capacity first,
 * then calls these functions to validate one request and to project an
 * immutable public record from facts it already owns. Known operation kinds
 * unavailable in this path and unimplemented valid options return a
 * request-specific capability error before any effect.
 */

import { createHash, randomBytes } from 'node:crypto';
import { ERROR_CODES } from './types.js';
import type { DiagnosticErrorFact, DiagnosticOwnerTag } from './diagnostics.js';
import { isDiagnosticNativeCode } from './diagnostics.js';
import type {
  DrainCancellationAuthority,
  DrainCancellationResult,
  DrainFailure,
  DrainSubjectSource,
  DrainTarget,
  DrainTargetObservation,
} from './drain-contract.js';
import type { CopyOperationBroker } from './copy.js';
import type { PipeEndpointRegistry } from './pipe-registry.js';
import { performance } from 'node:perf_hooks';
import { isAbsolute, resolve } from 'node:path';
import { shellSpawnSpec } from './shell-runtime.js';
import { planLinearPipeline, type PipelinePlan } from './pipeline-plan.js';
import { PipelineConsumerLedger } from './native-pipeline-consumer-protocol.js';
import type { PipelineConsumerFact } from './pipeline-consumer-contract.js';
import {
  consumerRelayBlocked,
  consumerStageSucceeded,
  managedPipelineExit,
  consumerRetirementsFinal,
  projectStageRetirement,
  validatePipelineRetirement,
} from './pipeline-consumer-policy.js';
import type {
  PipelineLaunchConfig,
  PipelineStreamAllocation,
  PipelineStageExitFact,
  PipelineStageLaunchFact,
  PipelineSpawnInput,
  PipelineDeadlineFact,
} from './pipeline-contract.js';
import {
  cmdSpawnSpec,
  planCmdFile,
  type PreparedCmdOperation,
} from './cmd-runtime.js';
import type {
  ManagedShellRuntime,
  PreparedShellOperation,
  ShellStorageLease,
} from './shell-runtime.js';

import type {
  ConsumerMode,
  ArtifactOrigin,
  BoundedOutput,
  ByteCursor,
  EndpointDescriptor,
  OperationState,
  RenderMode,
  SessionDescriptor,
  StreamSelector,
  TimingCoverage,
  ArtifactReceipt,
  CleanupScope,
  EnvPatch,
  ExactU64,
  GapPage,
  IoSpec,
  Iso8601,
  LimitSet,
  NativeBackendKind,
  OperationDescriptor,
  OperationError,
  OperationRef,
  OperationStatus,
  OutputDisposition,
  OutputSpec,
  Owner,
  RequestId,
  ResolvedPlan,
  RetryTimestamp,
  StageStatus,
  StreamRef,
  StreamStatus,
  TerminalCause,
  TerminalState,
  TimingIndexStatus,
  TimingSample,
  WorkerIncarnation,
  ByteCounters,
  Lifetime,
  PipeConnectionCloseResult,
  WriteFenceStatus,
} from './types.js';
import type { CapturePolicy } from './output/policy.js';
import { normalizeCapturePolicy } from './output/policy.js';
import {
  isRequestId,
  isPlainObject,
  isOwner,
  isExactU64,
  isStreamDirection,
  isOperationError,
} from './validation.js';
import { parseSessionHandle } from '../sessions/handles.js';
import { resolveExecutable } from './executable.js';
import { withCurrentOwnerExpiry } from './operation-status-projection.js';
import type {
  AdmissionCandidate,
  AdmissionDecision,
  AdmissionRecord,
  AdmissionService,
  TransitionDecision,
} from './admission-types.js';
import { lookupForStart } from './admission-types.js';
import type {
  OutputCapture,
  CapturePreparation,
  OutputReadRequest,
  OutputReservation,
  OutputStore,
  BatchObservation,
} from './output-contract.js';
import type {
  CapturedProcessConfig,
  CleanupFacts,
  LaunchClaim,
  NativeEscalation,
  OutputCallbackResult,
  ProcessBackend,
  ProcessExitFact,
  ProcessStreamAllocation,
  ProducerEndFact,
  WriteOutcome,
} from './process-contract.js';
import type { SessionResult } from '../sessions/registry.js';
import type {
  CapturedTerminalConfig,
  TerminalGeometry,
  TerminalInterruptOutcome,
  TerminalStreamAllocation,
  TerminalSnapshot,
  TerminalResizeOutcome,
} from './terminal-contract.js';
import { validateTerminalStreamAllocation } from './native-terminal-protocol.js';
import { DATA_FRAME_MAX } from './frame-codec.js';
import type {
  NativeDiagnosticOwner,
  NativeDiagnosticObservation,
  NativeOperationCleanupObservation,
} from './native-diagnostics.js';
import { WriteLedger } from './writes.js';
import type {
  EndpointCloseResult,
  EndpointCreateInput,
  EndpointRegistry,
} from './endpoints.js';

export const ARGUMENT_MAX_BYTES = 32_768;
export const ARGV_MAX_ELEMENTS = 4_096;
/** Windows CreateProcess command-line ceiling, in UTF-16 code units. */
export const ARGV_MAX_TOTAL_UNITS = 32_767;
export const ARGV_MAX_POSIX_BYTES = 131_072;
/** Windows environment-block ceiling, in UTF-16 code units. */
export const ENVIRONMENT_MAX_UNITS = 32_767;
export const ENVIRONMENT_MAX_POSIX_BYTES = 1_048_576;
export const ENV_MAX_ENTRIES = 4_096;
export const ENV_KEY_MAX_BYTES = 1_024;
export const PATH_MAX_BYTES = 32_768;

const DIAGNOSTIC_ERROR_CODES: ReadonlySet<string> = new Set(ERROR_CODES);
const DIAGNOSTIC_PHASES: ReadonlySet<string> = new Set<OperationError['phase']>(
  [
    'admission',
    'queue',
    'launch',
    'running',
    'read',
    'write',
    'close',
    'cleanup',
    'artifact',
    'lookup',
    'drain',
  ],
);

export type OperationResult<T> =
  | { ok: true; value: T }
  | { ok: false; error: OperationError };

function failure(
  code: OperationError['code'],
  phase: OperationError['phase'],
  message: string,
  extra: Partial<OperationError> = {},
): OperationResult<never> {
  return {
    ok: false,
    error: { code, phase, message, retryable: false, ...extra },
  };
}

function hasNul(value: string): boolean {
  return value.includes('\0');
}

/**
 * The same losslessness rule the file backend applies to a path: an unpaired
 * UTF-16 surrogate has no UTF-8 encoding. Here it also has no wire form:
 * JSON.stringify emits it as its own escape, the worker's parser refuses that
 * as malformed JSON, and the whole connection drops. So a launch token with a
 * lone surrogate is refused as input, before it reaches the native worker.
 */
function isLosslessText(value: string): boolean {
  for (let index = 0; index < value.length; index += 1) {
    const unit = value.charCodeAt(index);
    if (unit >= 0xd800 && unit <= 0xdbff) {
      const next = value.charCodeAt(index + 1);
      if (!(next >= 0xdc00 && next <= 0xdfff)) return false;
      index += 1;
    } else if (unit >= 0xdc00 && unit <= 0xdfff) {
      return false;
    }
  }
  return true;
}

function isSafePositive(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value > 0;
}

function units(value: string): number {
  return value.length;
}

function bytes(value: string): number {
  return Buffer.byteLength(value, 'utf8');
}

export interface NormalizedSpawn {
  readonly owner: Owner;
  readonly requestId: RequestId;
  readonly configVersion: number;
  readonly program: string;
  readonly argv: readonly string[];
  readonly cwd: string;
  readonly stdin: 'closed' | 'pipe' | { readonly file: string };
  /** Complete frozen environment the child receives; never a patch. */
  readonly env: Readonly<Record<string, string>>;
  readonly output: OutputSpec;
  readonly capturePolicy: CapturePolicy;
  readonly deadlineMs: number;
  readonly lifetime: Lifetime;
  readonly terminal?: Readonly<TerminalGeometry>;
}

export interface SpawnNormalizationInput {
  readonly owner: Owner;
  readonly requestId: RequestId;
  readonly configVersion: number;
  /** Captured session working directory; a relative request cwd resolves here. */
  readonly captureCwd: string;
  /** Captured session environment baseline; never reread from process.env. */
  readonly captureEnv?: Readonly<Record<string, string>>;
  readonly spec: IoSpec;
  readonly limits: LimitSet;
  /** True only when the host supplied a real cell-completion signal. */
  readonly cellBinding?: boolean;
  /** Injectable only so platform-specific rules stay deterministic in tests. */
  readonly platform?: NodeJS.Platform;
}

function unsupportedKind(kind: IoSpec['kind']): OperationResult<never> {
  const capability =
    kind === 'pipeline'
      ? 'io.process.pipeline'
      : kind === 'shell'
        ? 'io.shell'
        : kind === 'copy'
          ? 'io.copy'
          : 'io.process.spawn';
  return failure(
    'CAPABILITY_UNAVAILABLE',
    'launch',
    `operation kind '${kind}' is not implemented in this path`,
    {
      capability,
      certainty: 'proved',
      nextStep: 'Use kind "spawn" in bytes mode.',
    },
  );
}

function normalizeStdin(
  value: unknown,
): OperationResult<'closed' | 'pipe' | { file: string }> {
  if (value === undefined || value === 'closed') {
    return { ok: true, value: 'closed' };
  }
  if (value === 'pipe') {
    return { ok: true, value: 'pipe' };
  }
  if (typeof value === 'object' && value !== null && 'file' in value) {
    const file = (value as { file?: unknown }).file;
    if (typeof file !== 'string' || file.length === 0) {
      return failure(
        'ARGUMENT_INVALID',
        'launch',
        'stdin file must be a non-empty path',
        { dimension: 'stdin.file' },
      );
    }
    if (hasNul(file)) {
      return failure('ARGUMENT_NUL', 'launch', 'stdin file contains NUL');
    }
    if (!isLosslessText(file)) {
      return failure(
        'PATH_UNSUPPORTED_NAME',
        'launch',
        'stdin file contains an unpaired surrogate and cannot be dispatched',
        { dimension: 'stdin.file' },
      );
    }
    if (bytes(file) > PATH_MAX_BYTES) {
      return failure(
        'ARGUMENT_TOO_LONG',
        'launch',
        'stdin file path is too long',
        {
          dimension: 'ARGUMENT_TOO_LONG',
        },
      );
    }
    return { ok: true, value: { file } };
  }
  return failure(
    'ARGUMENT_INVALID',
    'launch',
    'stdin must be "closed", "pipe" or { file }',
    { dimension: 'stdin' },
  );
}

export function normalizeEnvPatch(
  value: EnvPatch | undefined,
  platform: NodeJS.Platform,
): OperationResult<Readonly<Record<string, string | null>>> {
  if (value === undefined) {
    return { ok: true, value: Object.freeze({}) };
  }
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    return failure(
      'ARGUMENT_INVALID',
      'launch',
      'env must be an object of string or null values',
      { dimension: 'env' },
    );
  }
  const entries = Object.entries(value);
  if (entries.length > ENV_MAX_ENTRIES) {
    return failure(
      'ARGUMENT_TOO_LONG',
      'launch',
      'env patch has too many entries',
      {
        dimension: 'ENVIRONMENT_INVALID',
      },
    );
  }
  const normalized: Record<string, string | null> = {};
  const seen = new Set<string>();
  let totalUnits = 0;
  let totalBytes = 0;
  for (const [key, entry] of entries) {
    if (key.length === 0 || key.includes('=')) {
      return failure(
        'ENVIRONMENT_INVALID',
        'launch',
        'environment keys must be non-empty and must not contain "="',
        { dimension: 'ENVIRONMENT_INVALID' },
      );
    }
    if (hasNul(key)) {
      return failure('ARGUMENT_NUL', 'launch', 'environment key contains NUL', {
        dimension: 'ENVIRONMENT_INVALID',
      });
    }
    if (bytes(key) > ENV_KEY_MAX_BYTES) {
      return failure(
        'ARGUMENT_TOO_LONG',
        'launch',
        'environment key is too long',
        {
          dimension: 'ENVIRONMENT_INVALID',
        },
      );
    }
    if (entry !== null && typeof entry !== 'string') {
      return failure(
        'ENVIRONMENT_INVALID',
        'launch',
        'environment values must be strings or null',
        { dimension: 'ENVIRONMENT_INVALID' },
      );
    }
    if (typeof entry === 'string' && hasNul(entry)) {
      return failure(
        'ARGUMENT_NUL',
        'launch',
        'environment value contains NUL',
        {
          dimension: 'ENVIRONMENT_INVALID',
        },
      );
    }
    const canonical = platform === 'win32' ? key.toUpperCase() : key;
    if (seen.has(canonical)) {
      return failure(
        'ENVIRONMENT_INVALID',
        'launch',
        'environment keys are ambiguous on this platform',
        { dimension: 'ENVIRONMENT_INVALID' },
      );
    }
    seen.add(canonical);
    normalized[key] = entry;
    totalUnits += units(key) + units(entry ?? '') + 1;
    totalBytes += bytes(key) + bytes(entry ?? '') + 1;
    if (
      platform === 'win32'
        ? totalUnits > ENVIRONMENT_MAX_UNITS
        : totalBytes > ENVIRONMENT_MAX_POSIX_BYTES
    ) {
      return failure(
        'ARGUMENT_TOO_LONG',
        'launch',
        'environment block exceeds the platform bound',
        { dimension: 'ENVIRONMENT_INVALID' },
      );
    }
  }
  return { ok: true, value: Object.freeze(normalized) };
}

/**
 * Merge the captured baseline with the request patch once. A null value deletes
 * the key; on Windows keys are matched case-insensitively. The result is the
 * complete environment block, frozen, and is validated against the platform
 * bound as a whole.
 */
export function mergeEnvironment(
  baseline: Readonly<Record<string, string>> | undefined,
  patch: Readonly<Record<string, string | null>>,
  platform: NodeJS.Platform,
): OperationResult<Readonly<Record<string, string>>> {
  const canonical = (key: string): string =>
    platform === 'win32' ? key.toUpperCase() : key;
  const entries: Array<[string, string] | null> = [];
  const index = new Map<string, number>();
  for (const [key, value] of Object.entries(baseline ?? {})) {
    index.set(canonical(key), entries.length);
    entries.push([key, value]);
  }
  for (const [key, value] of Object.entries(patch)) {
    const slot = index.get(canonical(key));
    if (value === null) {
      if (slot !== undefined) {
        entries[slot] = null;
        index.delete(canonical(key));
      }
      continue;
    }
    if (slot !== undefined) {
      entries[slot] = [key, value];
    } else {
      index.set(canonical(key), entries.length);
      entries.push([key, value]);
    }
  }
  const merged: Record<string, string> = {};
  let totalUnits = 0;
  let totalBytes = 0;
  for (const entry of entries) {
    if (entry === null) {
      continue;
    }
    const [key, value] = entry;
    if (!isLosslessText(key) || !isLosslessText(value)) {
      return failure(
        'PATH_UNSUPPORTED_NAME',
        'launch',
        'an environment entry contains an unpaired surrogate and cannot be dispatched',
        { dimension: 'ENVIRONMENT_INVALID' },
      );
    }
    merged[key] = value;
    totalUnits += units(key) + units(value) + 1;
    totalBytes += bytes(key) + bytes(value) + 1;
  }
  if (
    platform === 'win32'
      ? totalUnits > ENVIRONMENT_MAX_UNITS
      : totalBytes > ENVIRONMENT_MAX_POSIX_BYTES
  ) {
    return failure(
      'ARGUMENT_TOO_LONG',
      'launch',
      'the merged environment block exceeds the platform bound',
      { dimension: 'ENVIRONMENT_INVALID' },
    );
  }
  return { ok: true, value: Object.freeze(merged) };
}

/**
 * Cheap structural pre-check the broker runs before acquiring a lease. It
 * reuses the real normalizer against a placeholder capture and discards the
 * value, so there is exactly one set of structural rules. The authoritative
 * normalization runs again with the captured cwd and environment.
 */
export function validateSpawnStructure(
  spec: IoSpec,
  limits: LimitSet,
  platform?: NodeJS.Platform,
  cellBinding?: boolean,
): OperationResult<void> {
  const checked = normalizeSpawn({
    owner: {
      hostId: 'host',
      brokerInstance: 'broker',
      sessionId: 'session',
      generation: 1,
    },
    requestId: `r1.0.${'0'.repeat(32)}`,
    configVersion: 0,
    captureCwd: '/',
    spec,
    limits,
    ...(cellBinding === undefined ? {} : { cellBinding }),
    ...(platform === undefined ? {} : { platform }),
  });
  return checked.ok ? { ok: true, value: undefined } : checked;
}

/**
 * How long a natural exit waits for its required output directions to report a
 * producer end before finalization proceeds anyway. The worker's EOF fact can
 * trail a committed terminal by a few milliseconds; the bound only guards a
 * worker that never reports.
 */
const PRODUCER_EOF_WAIT_MS = 2_000;

const SHELL_ENGINES = [
  'pwsh',
  'windows-powershell',
  'cmd',
  'bash',
  'zsh',
  'sh',
] as const;

/**
 * Context-independent caller structure. It runs before the broker's closing
 * latch and before any handle, provisional or retained resolution, so a nested
 * structural error is never masked by shutdown or by a request-ID conflict.
 * It is pure: capability, backend, stream, executable, live-state and fresh
 * defaulting steps stay out of this boundary.
 */
export function validateRunCallerStructure(input: {
  readonly session: unknown;
  readonly requestId: unknown;
  readonly spec: unknown;
}): OperationResult<void> {
  if (
    typeof input.session !== 'string' ||
    parseSessionHandle(input.session) === null
  ) {
    return failure(
      'ARGUMENT_INVALID',
      'admission',
      'The session handle is not a bounded structural handle.',
    );
  }
  if (!isRequestId(input.requestId)) {
    return failure(
      'ARGUMENT_INVALID',
      'admission',
      'requestId must be a UUIDv7 or r1.<ms>.<32 hex> envelope',
    );
  }
  if (!isPlainObject(input.spec)) {
    return failure(
      'ARGUMENT_INVALID',
      'launch',
      'The operation spec must be a structured object.',
    );
  }
  const spec = input.spec;
  switch (spec['kind']) {
    case 'spawn':
      return validateCallerSpawnShape(spec);
    case 'shell':
      return validateCallerShellShape(spec);
    case 'cmd-file':
      return validateCallerCmdShape(spec);
    case 'pipeline':
      return validateCallerPipelineShape(spec);
    case 'copy':
      return validateCopyCallerStructure(spec);
    default:
      return failure(
        'ARGUMENT_INVALID',
        'admission',
        'kind must be spawn, pipeline, shell, cmd-file or copy.',
      );
  }
}

function validateCallerSpawnShape(
  spec: Record<string, unknown>,
): OperationResult<void> {
  if (spec['mode'] !== 'bytes' && spec['mode'] !== 'terminal')
    return failure(
      'ARGUMENT_INVALID',
      'admission',
      'mode must be bytes or terminal',
    );
  if (
    spec['terminal'] !== undefined &&
    !validTerminalGeometry(spec['terminal'])
  )
    return failure(
      'ARGUMENT_INVALID',
      'admission',
      'terminal geometry must contain exact cols and rows from 1 through 1000',
    );
  const program = validateCallerProgram(spec);
  if (!program.ok) return program;
  return validateCallerRuntimeFields(spec);
}

function validateCallerShellShape(
  spec: Record<string, unknown>,
): OperationResult<void> {
  const engine = spec['engine'];
  const script = spec['script'];
  if (
    typeof script !== 'string' ||
    !(SHELL_ENGINES as readonly unknown[]).includes(engine)
  ) {
    return failure(
      'ARGUMENT_INVALID',
      'admission',
      'A known shell engine and string script are required.',
    );
  }
  if (hasNul(script))
    return failure('ARGUMENT_NUL', 'launch', 'the shell script contains NUL', {
      dimension: 'script',
    });
  const profile = spec['profile'];
  if (profile !== undefined && typeof profile !== 'boolean')
    return failure(
      'ARGUMENT_INVALID',
      'admission',
      'profile must be a boolean.',
    );
  const interactive = spec['interactive'];
  if (interactive !== undefined && typeof interactive !== 'boolean')
    return failure(
      'ARGUMENT_INVALID',
      'admission',
      'interactive must be a boolean.',
    );
  if (spec['mode'] !== 'script' && spec['mode'] !== 'terminal')
    return failure(
      'ARGUMENT_INVALID',
      'admission',
      'Shell mode must be script or terminal.',
    );
  if (interactive === true && spec['mode'] !== 'terminal')
    return failure(
      'ARGUMENT_INVALID',
      'admission',
      'interactive requires terminal mode.',
    );
  if (profile === true && (engine === 'sh' || engine === 'cmd'))
    return failure(
      'ARGUMENT_INVALID',
      'admission',
      'This engine has no configurable profile.',
    );
  const decoder = spec['decoder'];
  if (
    decoder !== undefined &&
    !['utf-8', 'utf-8-lossy', 'utf-16le', 'system-codepage'].includes(
      decoder as string,
    )
  )
    return failure(
      'ARGUMENT_INVALID',
      'admission',
      'The shell decoder is invalid.',
    );
  return validateCallerRuntimeFields(spec);
}

function validateCallerCmdShape(
  spec: Record<string, unknown>,
): OperationResult<void> {
  const path = spec['path'];
  if (typeof path !== 'string' || path.length === 0)
    return failure(
      'ARGUMENT_INVALID',
      'admission',
      'A command-file path is required.',
    );
  if (hasNul(path))
    return failure(
      'ARGUMENT_NUL',
      'launch',
      'the command-file path contains NUL',
      { dimension: 'path' },
    );
  if (bytes(path) > PATH_MAX_BYTES)
    return failure(
      'ARGUMENT_TOO_LONG',
      'launch',
      'command-file path is too long',
      { dimension: 'path' },
    );
  const args = validateCallerArguments(path, spec['args']);
  if (!args.ok) return args;
  return validateCallerRuntimeFields(spec);
}

function validateCallerPipelineShape(
  spec: Record<string, unknown>,
): OperationResult<void> {
  const keys = validateCallerKeys(
    spec,
    [
      'kind',
      'stages',
      'stdin',
      'completion',
      'deadlineMs',
      'lifetime',
      'output',
    ],
    'pipeline specification',
    'spec',
  );
  if (!keys.ok) return keys;
  const stages = spec['stages'];
  if (!Array.isArray(stages) || stages.length < 1)
    return failure(
      'ARGUMENT_INVALID',
      'admission',
      'pipeline stages must be a non-empty array',
      { dimension: 'stages' },
    );
  if (spec['completion'] !== 'strict' && spec['completion'] !== 'consumer')
    return failure(
      'ARGUMENT_INVALID',
      'admission',
      'completion must be "strict" or "consumer"',
      { dimension: 'completion' },
    );
  if (spec['stdin'] === undefined)
    return failure(
      'ARGUMENT_INVALID',
      'admission',
      'the graph-level stdin is required',
      { dimension: 'stdin' },
    );
  const stdin = normalizeStdin(spec['stdin']);
  if (!stdin.ok) return stdin;
  const lifetime = spec['lifetime'];
  if (lifetime !== undefined && lifetime !== 'session' && lifetime !== 'cell')
    return failure(
      'ARGUMENT_INVALID',
      'admission',
      'lifetime must be "session" or "cell"',
      { dimension: 'lifetime' },
    );
  const deadline = spec['deadlineMs'];
  if (deadline !== undefined && !isSafePositive(deadline))
    return failure(
      'ARGUMENT_INVALID',
      'admission',
      'deadlineMs must be a positive exact millisecond count',
      { dimension: 'operations.deadlineDefaultMs' },
    );
  const output = validateCallerOutput(spec['output']);
  if (!output.ok) return output;
  for (let index = 0; index < stages.length; index += 1) {
    const stage = stages[index];
    if (!isPlainObject(stage))
      return failure(
        'ARGUMENT_INVALID',
        'admission',
        `stage ${index} must be an object`,
        { dimension: 'stages' },
      );
    const stageKeys = validateCallerKeys(
      stage,
      [
        'program',
        'args',
        'cwd',
        'env',
        'stdin',
        'mode',
        'terminal',
        'deadlineMs',
        'lifetime',
        'output',
      ],
      `stage ${index}`,
      'stages',
    );
    if (!stageKeys.ok) return stageKeys;
    if (Object.prototype.hasOwnProperty.call(stage, 'stdin'))
      return failure(
        'ARGUMENT_INVALID',
        'admission',
        `stage ${index} must not declare stdin; only the graph-level stdin routes input`,
        { dimension: 'stages' },
      );
    if (stage['mode'] !== undefined && stage['mode'] !== 'bytes')
      return failure(
        'ARGUMENT_INVALID',
        'admission',
        `stage ${index} must run in byte mode`,
        { dimension: 'stages' },
      );
    const stageLifetime = stage['lifetime'] ?? lifetime ?? 'session';
    if (stageLifetime !== (lifetime ?? 'session'))
      return failure(
        'ARGUMENT_INVALID',
        'admission',
        `stage ${index} shares the pipeline lifetime`,
        { dimension: 'lifetime' },
      );
    const stageDeadline = stage['deadlineMs'];
    if (
      stageDeadline !== undefined &&
      stageDeadline !== null &&
      !isSafePositive(stageDeadline)
    )
      return failure(
        'ARGUMENT_INVALID',
        'admission',
        `stage ${index} deadline must be a positive count`,
        { dimension: 'deadlineMs' },
      );
    const program = validateCallerProgram(stage);
    if (!program.ok) return program;
    const cwd = validateCallerCwd(stage);
    if (!cwd.ok) return cwd;
    const env = normalizeEnvPatch(
      stage['env'] as EnvPatch | undefined,
      process.platform,
    );
    if (!env.ok) {
      return {
        ok: false,
        error: env.error,
      };
    }
    const stderr = validateCallerStageOutput(stage['output'], index);
    if (!stderr.ok) return stderr;
  }
  return { ok: true, value: undefined };
}

/** Closed pipeline shapes match pipeline-plan without reading fresh limits. */
function validateCallerKeys(
  value: Record<string, unknown>,
  allowed: readonly string[],
  label: string,
  dimension: string,
): OperationResult<void> {
  const extra = Object.keys(value).find((key) => !allowed.includes(key));
  return extra === undefined
    ? { ok: true, value: undefined }
    : failure(
        'ARGUMENT_INVALID',
        'admission',
        `${label} does not accept ${extra}`,
        { dimension },
      );
}

/** Field types only; current ownership, incarnation and binding remain later. */
function isCallerStreamRef(value: unknown): value is StreamRef {
  if (!isPlainObject(value)) return false;
  const nullableIdentity = (item: unknown) =>
    item === null || (typeof item === 'string' && item.length > 0);
  return (
    isOwner(value['owner']) &&
    nullableIdentity(value['workerIncarnation']) &&
    nullableIdentity(value['operationId']) &&
    nullableIdentity(value['endpointId']) &&
    isExactU64(value['streamNumber']) &&
    [
      'process-stdin',
      'process-stdout',
      'process-stderr',
      'terminal-input',
      'terminal-output',
      'pipe',
      'file-source',
      'file-sink',
    ].includes(value['kind'] as string) &&
    isStreamDirection(value['direction']) &&
    (value['media'] === 'bytes' || value['media'] === 'terminal') &&
    (value['halfClose'] === 'supported' ||
      value['halfClose'] === 'unsupported') &&
    (value['finalOffset'] === null || isExactU64(value['finalOffset']))
  );
}

/** Shared by public run and the copy broker before any lookup or path access. */
export function validateCopyCallerStructure(
  spec: unknown,
): OperationResult<void> {
  if (!isPlainObject(spec))
    return failure(
      'ARGUMENT_INVALID',
      'admission',
      'invalid copy specification',
    );
  for (const part of ['source', 'sink'] as const) {
    const value = spec[part];
    if (!isPlainObject(value))
      return failure('ARGUMENT_INVALID', 'admission', `invalid copy ${part}`);
    const hasPath = Object.hasOwn(value, 'path');
    const hasStream = Object.hasOwn(value, 'stream');
    if (hasPath === hasStream)
      return failure(
        'ARGUMENT_INVALID',
        'admission',
        `invalid copy ${part} discriminator`,
      );
    if (hasPath) {
      const path = value['path'];
      if (typeof path !== 'string' || path.length === 0 || path.includes('\0'))
        return failure(
          'ARGUMENT_INVALID',
          'admission',
          `invalid copy ${part} path`,
        );
      if (
        part === 'sink' &&
        value['overwrite'] !== undefined &&
        typeof value['overwrite'] !== 'boolean'
      )
        return failure(
          'ARGUMENT_INVALID',
          'admission',
          'copy overwrite must be boolean',
        );
    } else if (!isCallerStreamRef(value['stream'])) {
      return failure(
        'ARGUMENT_INVALID',
        'admission',
        `invalid copy ${part} stream reference`,
      );
    }
  }
  if (spec['hash'] !== undefined && spec['hash'] !== 'sha-256')
    return failure('ARGUMENT_INVALID', 'admission', 'unsupported copy hash');
  if (
    spec['lifetime'] !== undefined &&
    spec['lifetime'] !== 'session' &&
    spec['lifetime'] !== 'cell'
  )
    return failure(
      'ARGUMENT_INVALID',
      'admission',
      'unsupported copy lifetime',
    );
  if (spec['deadlineMs'] !== undefined && !isSafePositive(spec['deadlineMs']))
    return failure(
      'ARGUMENT_INVALID',
      'admission',
      'deadlineMs must be a positive exact millisecond count',
    );
  return { ok: true, value: undefined };
}

function validateCallerProgram(
  spec: Record<string, unknown>,
): OperationResult<void> {
  const program = spec['program'];
  if (typeof program !== 'string' || program.length === 0)
    return failure(
      'ARGUMENT_INVALID',
      'launch',
      'program must be a non-empty string',
      { dimension: 'program' },
    );
  if (hasNul(program))
    return failure('ARGUMENT_NUL', 'launch', 'program contains NUL', {
      dimension: 'program',
    });
  if (bytes(program) > PATH_MAX_BYTES)
    return failure('ARGUMENT_TOO_LONG', 'launch', 'program path is too long', {
      dimension: 'program',
    });
  return validateCallerArguments(program, spec['args']);
}

function validateCallerArguments(
  program: string,
  value: unknown,
): OperationResult<void> {
  if (value === undefined) return { ok: true, value: undefined };
  if (!Array.isArray(value))
    return failure('ARGUMENT_INVALID', 'launch', 'args must be an array');
  if (value.length > ARGV_MAX_ELEMENTS)
    return failure('ARGUMENT_TOO_LONG', 'launch', 'too many arguments', {
      dimension: 'ARGUMENT_TOO_LONG',
    });
  let totalUnits = units(program);
  let totalBytes = bytes(program);
  for (const argument of value) {
    if (typeof argument !== 'string')
      return failure('ARGUMENT_INVALID', 'launch', 'arguments must be strings');
    if (hasNul(argument))
      return failure('ARGUMENT_NUL', 'launch', 'an argument contains NUL', {
        dimension: 'ARGUMENT_NUL',
      });
    if (bytes(argument) > ARGUMENT_MAX_BYTES)
      return failure('ARGUMENT_TOO_LONG', 'launch', 'an argument is too long', {
        dimension: 'ARGUMENT_TOO_LONG',
      });
    totalUnits += units(argument) + 1;
    totalBytes += bytes(argument) + 1;
    if (
      process.platform === 'win32'
        ? totalUnits > ARGV_MAX_TOTAL_UNITS
        : totalBytes > ARGV_MAX_POSIX_BYTES
    )
      return failure(
        'ARGUMENT_TOO_LONG',
        'launch',
        'the argument list exceeds the platform command-line bound',
        { dimension: 'ARGUMENT_TOO_LONG' },
      );
  }
  return { ok: true, value: undefined };
}

function validateCallerCwd(
  spec: Record<string, unknown>,
): OperationResult<void> {
  const cwd = spec['cwd'];
  if (cwd === undefined) return { ok: true, value: undefined };
  if (typeof cwd !== 'string' || cwd.length === 0)
    return failure(
      'ARGUMENT_INVALID',
      'launch',
      'cwd must be a non-empty path',
    );
  if (hasNul(cwd))
    return failure('ARGUMENT_NUL', 'launch', 'cwd contains NUL', {
      dimension: 'cwd',
    });
  if (bytes(cwd) > PATH_MAX_BYTES)
    return failure('ARGUMENT_TOO_LONG', 'launch', 'cwd path is too long', {
      dimension: 'cwd',
    });
  return { ok: true, value: undefined };
}

function validateCallerRuntimeFields(
  spec: Record<string, unknown>,
): OperationResult<void> {
  const cwd = validateCallerCwd(spec);
  if (!cwd.ok) return cwd;
  const stdin = normalizeStdin(spec['stdin']);
  if (!stdin.ok) return stdin;
  const env = normalizeEnvPatch(
    spec['env'] as EnvPatch | undefined,
    process.platform,
  );
  if (!env.ok) {
    return { ok: false, error: env.error };
  }
  const deadline = spec['deadlineMs'];
  if (deadline !== undefined && !isSafePositive(deadline))
    return failure(
      'ARGUMENT_INVALID',
      'launch',
      'deadlineMs must be a positive exact millisecond count',
      { dimension: 'operations.deadlineDefaultMs' },
    );
  const lifetime = spec['lifetime'];
  if (lifetime !== undefined && lifetime !== 'session' && lifetime !== 'cell')
    return failure(
      'ARGUMENT_INVALID',
      'launch',
      'lifetime must be "session" or "cell"',
      { dimension: 'lifetime' },
    );
  return validateCallerOutput(spec['output']);
}

function validateCallerOutput(value: unknown): OperationResult<void> {
  if (value === undefined) return { ok: true, value: undefined };
  if (!isPlainObject(value))
    return failure('ARGUMENT_INVALID', 'launch', 'output must be an object', {
      dimension: 'output',
    });
  const capture = value['capture'];
  if (
    capture !== undefined &&
    !['auto', 'preview', 'artifact', 'discard'].includes(capture as string)
  )
    return failure(
      'ARGUMENT_INVALID',
      'launch',
      'capture policy is not canonical',
      { dimension: 'capture' },
    );
  const preview = value['previewBytes'];
  if (preview !== undefined && !isSafePositive(preview))
    return failure(
      'ARGUMENT_INVALID',
      'launch',
      'previewBytes must be a positive exact byte count',
      { dimension: 'previewBytes' },
    );
  const digest = value['digest'];
  if (digest !== undefined && digest !== 'sha-256')
    return failure(
      'ARGUMENT_INVALID',
      'launch',
      'digest must be sha-256 when requested',
      { dimension: 'digest' },
    );
  const lineTimestamps = value['lineTimestamps'];
  if (
    lineTimestamps !== undefined &&
    lineTimestamps !== 'off' &&
    lineTimestamps !== 'observed'
  )
    return failure(
      'ARGUMENT_INVALID',
      'launch',
      'lineTimestamps is not a canonical mode',
      { dimension: 'lineTimestamps' },
    );
  const tee = value['tee'];
  if (tee === undefined) return { ok: true, value: undefined };
  if (!Array.isArray(tee))
    return failure(
      'ARGUMENT_INVALID',
      'launch',
      'tee must be an array of file sinks',
      { dimension: 'tee' },
    );
  for (const sink of tee) {
    if (!isPlainObject(sink) || sink['sink'] !== 'file')
      return failure(
        'ARGUMENT_INVALID',
        'launch',
        'tee sinks must be file destinations',
        { dimension: 'tee' },
      );
    const path = sink['path'];
    if (typeof path !== 'string' || path.length === 0)
      return failure(
        'ARGUMENT_INVALID',
        'launch',
        'tee sinks must be non-empty file destinations',
        { dimension: 'tee.path' },
      );
    if (hasNul(path))
      return failure('ARGUMENT_NUL', 'launch', 'a tee path contains NUL', {
        dimension: 'tee.path',
      });
    if (bytes(path) > PATH_MAX_BYTES)
      return failure(
        'ARGUMENT_TOO_LONG',
        'launch',
        'tee destination path is too long',
        { dimension: 'tee.path' },
      );
    if (
      sink['overwrite'] !== undefined &&
      typeof sink['overwrite'] !== 'boolean'
    )
      return failure(
        'ARGUMENT_INVALID',
        'launch',
        'tee overwrite must be boolean',
        { dimension: 'tee.overwrite' },
      );
    if (sink['lossy'] !== undefined && typeof sink['lossy'] !== 'boolean')
      return failure(
        'ARGUMENT_INVALID',
        'launch',
        'tee lossiness must be boolean',
        { dimension: 'tee.lossy' },
      );
  }
  return { ok: true, value: undefined };
}

function validateCallerStageOutput(
  value: unknown,
  index: number,
): OperationResult<void> {
  if (value === undefined) return { ok: true, value: undefined };
  if (!isPlainObject(value))
    return failure(
      'ARGUMENT_INVALID',
      'launch',
      `stage ${index} output must be an object`,
      { dimension: 'output' },
    );
  const keys = validateCallerKeys(
    value,
    ['captureStderr', 'teeStderr'],
    `stage ${index} output`,
    'output',
  );
  if (!keys.ok) return keys;
  const capture = value['captureStderr'];
  if (capture !== undefined && capture !== 'preview' && capture !== 'artifact')
    return failure(
      'ARGUMENT_INVALID',
      'launch',
      `stage ${index} captureStderr must be "preview" or "artifact"`,
      { dimension: 'output.captureStderr' },
    );
  const tee = value['teeStderr'];
  if (tee === undefined) return { ok: true, value: undefined };
  if (!Array.isArray(tee))
    return failure(
      'ARGUMENT_INVALID',
      'launch',
      `stage ${index} teeStderr must be an array`,
      { dimension: 'output.teeStderr' },
    );
  for (const sink of tee) {
    if (!isPlainObject(sink) || sink['sink'] !== 'file')
      return failure(
        'ARGUMENT_INVALID',
        'launch',
        `stage ${index} tee sinks must be file destinations`,
        { dimension: 'output.teeStderr' },
      );
    const sinkKeys = validateCallerKeys(
      sink,
      ['sink', 'path', 'overwrite'],
      `stage ${index} tee sink`,
      'output.teeStderr',
    );
    if (!sinkKeys.ok) return sinkKeys;
    const path = sink['path'];
    if (typeof path !== 'string' || path.length === 0)
      return failure(
        'ARGUMENT_INVALID',
        'launch',
        `stage ${index} tee sink needs a non-empty path`,
        { dimension: 'output.teeStderr' },
      );
    if (hasNul(path))
      return failure(
        'ARGUMENT_NUL',
        'launch',
        `stage ${index} tee path contains NUL`,
        { dimension: 'output.teeStderr' },
      );
    if (bytes(path) > PATH_MAX_BYTES)
      return failure(
        'ARGUMENT_TOO_LONG',
        'launch',
        `stage ${index} tee path is too long`,
        { dimension: 'output.teeStderr' },
      );
    if (
      sink['overwrite'] !== undefined &&
      typeof sink['overwrite'] !== 'boolean'
    )
      return failure(
        'ARGUMENT_INVALID',
        'launch',
        `stage ${index} tee overwrite must be boolean`,
        { dimension: 'output.teeStderr' },
      );
  }
  return { ok: true, value: undefined };
}

/**
 * Validate one fresh spawn request. The broker must already have resolved a
 * retained request ID and reserved fresh capacity before calling this.
 */
export function normalizeSpawn(
  input: SpawnNormalizationInput,
): OperationResult<NormalizedSpawn> {
  const platform = input.platform ?? process.platform;
  const spec = input.spec;
  if (spec.kind !== 'spawn') {
    return unsupportedKind(spec.kind);
  }
  if (!isRequestId(input.requestId)) {
    return failure(
      'ARGUMENT_INVALID',
      'admission',
      'requestId must be a UUIDv7 or r1.<ms>.<32 hex> envelope',
    );
  }
  if (spec.mode !== 'bytes' && spec.mode !== 'terminal') {
    return failure(
      'ARGUMENT_INVALID',
      'launch',
      'mode must be "bytes" or "terminal"',
    );
  }
  if (spec.mode === 'bytes' && spec.terminal !== undefined) {
    return failure(
      'CAPABILITY_UNAVAILABLE',
      'launch',
      'terminal geometry is not implemented in bytes mode',
      { capability: 'io.terminal', certainty: 'proved' },
    );
  }
  const terminal =
    spec.mode === 'terminal'
      ? (spec.terminal ?? { cols: 80, rows: 24 })
      : undefined;
  if (terminal !== undefined && !validTerminalGeometry(terminal))
    return failure(
      'ARGUMENT_INVALID',
      'launch',
      'terminal geometry must contain exact cols and rows from 1 through 1000',
    );
  const lifetime: Lifetime = spec.lifetime ?? 'session';
  if (lifetime !== 'session' && lifetime !== 'cell') {
    return failure(
      'ARGUMENT_INVALID',
      'launch',
      'lifetime must be "session" or "cell"',
      { dimension: 'lifetime' },
    );
  }
  if (lifetime === 'cell' && input.cellBinding !== true) {
    return failure(
      'CAPABILITY_UNAVAILABLE',
      'launch',
      'cell lifetime requires a real originating cell binding',
      {
        certainty: 'proved',
        nextStep: 'Use lifetime "session".',
      },
    );
  }

  if (typeof spec.program !== 'string' || spec.program.length === 0) {
    return failure(
      'ARGUMENT_INVALID',
      'launch',
      'program must be a non-empty string',
      {
        dimension: 'program',
      },
    );
  }
  if (hasNul(spec.program)) {
    return failure('ARGUMENT_NUL', 'launch', 'program contains NUL', {
      dimension: 'program',
    });
  }
  if (!isLosslessText(spec.program)) {
    return failure(
      'PATH_UNSUPPORTED_NAME',
      'launch',
      'program contains an unpaired surrogate and cannot be dispatched',
      { dimension: 'program' },
    );
  }
  if (bytes(spec.program) > PATH_MAX_BYTES) {
    return failure('ARGUMENT_TOO_LONG', 'launch', 'program path is too long', {
      dimension: 'program',
    });
  }
  if (/\.(cmd|bat)$/i.test(spec.program)) {
    return failure(
      'CMD_ADAPTER_REQUIRED',
      'launch',
      'a .cmd or .bat target requires the command-file adapter',
      { certainty: 'proved', nextStep: 'Use kind "cmd-file".' },
    );
  }

  const args = spec.args ?? [];
  if (!Array.isArray(args)) {
    return failure('ARGUMENT_INVALID', 'launch', 'args must be an array');
  }
  if (args.length > ARGV_MAX_ELEMENTS) {
    return failure('ARGUMENT_TOO_LONG', 'launch', 'too many arguments', {
      dimension: 'ARGUMENT_TOO_LONG',
    });
  }
  let totalUnits = units(spec.program);
  let totalBytes = bytes(spec.program);
  for (const argument of args) {
    if (typeof argument !== 'string') {
      return failure('ARGUMENT_INVALID', 'launch', 'arguments must be strings');
    }
    if (hasNul(argument)) {
      return failure('ARGUMENT_NUL', 'launch', 'an argument contains NUL', {
        dimension: 'ARGUMENT_NUL',
      });
    }
    if (!isLosslessText(argument)) {
      return failure(
        'PATH_UNSUPPORTED_NAME',
        'launch',
        'an argument contains an unpaired surrogate and cannot be dispatched',
        { dimension: 'argument' },
      );
    }
    if (bytes(argument) > ARGUMENT_MAX_BYTES) {
      return failure('ARGUMENT_TOO_LONG', 'launch', 'an argument is too long', {
        dimension: 'ARGUMENT_TOO_LONG',
      });
    }
    totalUnits += units(argument) + 1;
    totalBytes += bytes(argument) + 1;
    if (
      platform === 'win32'
        ? totalUnits > ARGV_MAX_TOTAL_UNITS
        : totalBytes > ARGV_MAX_POSIX_BYTES
    ) {
      return failure(
        'ARGUMENT_TOO_LONG',
        'launch',
        'the argument list exceeds the platform command-line bound',
        { dimension: 'ARGUMENT_TOO_LONG' },
      );
    }
  }

  const requestedCwd = spec.cwd ?? input.captureCwd;
  if (typeof requestedCwd !== 'string' || requestedCwd.length === 0) {
    return failure(
      'ARGUMENT_INVALID',
      'launch',
      'cwd must be a non-empty path',
    );
  }
  if (hasNul(requestedCwd)) {
    return failure('ARGUMENT_NUL', 'launch', 'cwd contains NUL', {
      dimension: 'cwd',
    });
  }
  if (!isLosslessText(requestedCwd)) {
    return failure(
      'PATH_UNSUPPORTED_NAME',
      'launch',
      'cwd contains an unpaired surrogate and cannot be dispatched',
      { dimension: 'cwd' },
    );
  }
  const cwd = isAbsolute(requestedCwd)
    ? resolve(requestedCwd)
    : resolve(input.captureCwd, requestedCwd);
  if (bytes(cwd) > PATH_MAX_BYTES) {
    return failure('ARGUMENT_TOO_LONG', 'launch', 'cwd path is too long', {
      dimension: 'cwd',
    });
  }

  const stdin = normalizeStdin(
    spec.stdin ?? (terminal === undefined ? 'closed' : 'pipe'),
  );
  if (!stdin.ok) {
    return stdin;
  }
  // A file stdin is opened by the native launch against the child cwd, so a
  // relative path resolves here, where the captured cwd is known. An absolute
  // path is passed through: its meaning must not depend on the broker cwd.
  const normalizedStdin = stdin.value;
  const stdinValue =
    typeof normalizedStdin === 'object'
      ? {
          file: isAbsolute(normalizedStdin.file)
            ? normalizedStdin.file
            : resolve(cwd, normalizedStdin.file),
        }
      : normalizedStdin;
  if (
    typeof stdinValue === 'object' &&
    bytes(stdinValue.file) > PATH_MAX_BYTES
  ) {
    return failure(
      'ARGUMENT_TOO_LONG',
      'launch',
      'stdin file path is too long',
      { dimension: 'ARGUMENT_TOO_LONG' },
    );
  }

  const envPatch = normalizeEnvPatch(spec.env, platform);
  if (!envPatch.ok) {
    return envPatch;
  }
  const env = mergeEnvironment(input.captureEnv, envPatch.value, platform);
  if (!env.ok) {
    return env;
  }

  if (
    spec.deadlineMs !== undefined &&
    (!isSafePositive(spec.deadlineMs) || !Number.isSafeInteger(spec.deadlineMs))
  ) {
    return failure(
      'ARGUMENT_INVALID',
      'launch',
      'deadlineMs must be a positive exact millisecond count',
      { dimension: 'operations.deadlineDefaultMs' },
    );
  }
  const deadlineMs =
    spec.deadlineMs ?? input.limits.operations.deadlineDefaultMs;

  const capturedOutput = normalizeCapturedOutput(
    spec.output,
    input.limits,
    cwd,
  );
  if (!capturedOutput.ok) return capturedOutput;

  return {
    ok: true,
    value: {
      owner: input.owner,
      requestId: input.requestId,
      configVersion: input.configVersion,
      program: spec.program,
      argv: Object.freeze([...args]),
      cwd,
      env: env.value,
      stdin: stdinValue,
      output: capturedOutput.value.output,
      capturePolicy: capturedOutput.value.policy,
      deadlineMs,
      lifetime,
      ...(terminal === undefined
        ? {}
        : { terminal: Object.freeze({ ...terminal }) }),
    },
  };
}

function validTerminalGeometry(value: unknown): value is TerminalGeometry {
  return (
    isPlainObject(value) &&
    Object.keys(value).length === 2 &&
    ['cols', 'rows'].every(
      (key) =>
        Number.isSafeInteger(value[key]) &&
        (value[key] as number) >= 1 &&
        (value[key] as number) <= 1000,
    )
  );
}

/** Snapshot output destinations in the operation's captured cwd, without I/O. */
export function normalizeCapturedOutput(
  spec: OutputSpec | undefined,
  limits: LimitSet,
  cwd: string,
): OperationResult<{ output: OutputSpec; policy: CapturePolicy }> {
  const shape = normalizeCapturePolicy(spec, limits);
  if (!shape.ok) return { ok: false, error: shape.error };
  const output: OutputSpec = {
    ...spec,
    ...(spec?.tee === undefined
      ? {}
      : {
          tee: shape.policy.tee.map((sink) =>
            Object.freeze({
              ...sink,
              path: resolve(cwd, sink.path),
            }),
          ),
        }),
  };
  const validated = normalizeCapturePolicy(output, limits);
  if (!validated.ok) return { ok: false, error: validated.error };
  if (output.tee !== undefined) Object.freeze(output.tee);
  return {
    ok: true,
    value: {
      output: Object.freeze(output),
      policy: Object.freeze({
        ...validated.policy,
        tee: Object.freeze(
          validated.policy.tee.map((sink) => Object.freeze({ ...sink })),
        ),
      }),
    },
  };
}

/**
 * Derive the stdin credit contract the backend must honour. One request never
 * exceeds the per-write maximum, and the worker's input queue must pause at the
 * high-water mark with at most one maximum request of overshoot.
 */
export function inputCreditContract(limits: LimitSet): {
  readonly maxWriteBytes: ExactU64;
  readonly highWaterMark: ExactU64;
  readonly overshoot: ExactU64;
} {
  return {
    maxWriteBytes: limits.bytes.ioWriteMaxBytes,
    highWaterMark: limits.writes.bytesPerDirection,
    overshoot: limits.bytes.ioWriteMaxBytes,
  };
}

export interface ExtensionPlanInput {
  readonly admissionAt: RetryTimestamp;
  readonly requestedTotalMs: number;
  /** Retry-scale instant of the decision, not a wall-clock sample. */
  readonly now: RetryTimestamp;
  readonly terminal: TerminalState | null;
  /** True once a terminal transition is committing; extension cannot race it. */
  readonly committing: boolean;
}

/**
 * Decide a deadline extension without reading a clock. The total is measured
 * from the original admission and can never revive already-elapsed work.
 */
export function planDeadlineExtension(
  input: ExtensionPlanInput,
): OperationResult<{ deadlineAt: RetryTimestamp }> {
  if (input.terminal !== null || input.committing) {
    return failure(
      'DEADLINE_EXTENSION_REFUSED',
      'running',
      'the operation is already terminal or committing',
      { certainty: 'proved' },
    );
  }
  if (!isSafePositive(input.requestedTotalMs)) {
    return failure(
      'ARGUMENT_INVALID',
      'running',
      'totalMsFromAdmission must be a positive exact millisecond count',
      { dimension: 'totalMsFromAdmission' },
    );
  }
  if (!Number.isSafeInteger(input.admissionAt + input.requestedTotalMs)) {
    return failure(
      'ARGUMENT_INVALID',
      'running',
      'the requested deadline is not an exact instant',
    );
  }
  const deadlineAt = input.admissionAt + input.requestedTotalMs;
  if (deadlineAt <= input.now) {
    return failure(
      'DEADLINE_EXTENSION_REFUSED',
      'running',
      'the requested deadline has already elapsed; elapsed work is never revived',
      { certainty: 'proved' },
    );
  }
  return { ok: true, value: { deadlineAt } };
}

// ---- public-record projection ------------------------------------------

export interface StatusStreamFacts {
  readonly stageIndex?: number;
  readonly stream: StreamRef;
  readonly counters: ByteCounters;
  readonly oldestReplayableOffset: ExactU64 | null;
  readonly finalOffset: ExactU64 | null;
  readonly outputComplete: boolean;
  readonly disposition: OutputDisposition;
  readonly gaps: GapPage | null;
  readonly lineTiming: TimingIndexStatus | null;
  readonly artifact: ArtifactReceipt | null;
}

export interface OperationStatusFacts {
  readonly version: number;
  readonly owner: Owner;
  readonly workerIncarnation: WorkerIncarnation | null;
  readonly operationId: string;
  readonly requestId: RequestId;
  readonly lifetime: Lifetime;
  readonly state: OperationStatus['state'];
  readonly terminal: TerminalState | null;
  readonly terminalCause: TerminalCause | null;
  readonly secondaryErrors: readonly OperationError[];
  readonly cleanup: {
    readonly scope: CleanupScope | null;
    readonly complete: boolean;
    readonly certainty: 'proved' | 'uncertain';
  };
  readonly outputComplete: boolean;
  readonly cleanupPredicates?: OperationStatus['cleanupPredicates'];
  readonly descendants?: OperationStatus['descendants'];
  readonly milestones?: OperationStatus['milestones'];
  readonly streams: readonly StatusStreamFacts[];
  readonly stages?: readonly StageStatus[];
  readonly retirements?: OperationStatus['retirements'];
  readonly startedAt: Iso8601 | null;
  readonly deadlineAt: Iso8601;
  readonly expiresAt: Iso8601 | null;
  readonly heartbeatAt: Iso8601;
  readonly resolved: OperationStatus['resolved'];
  readonly retainedRange: { readonly start: 0; readonly end: ExactU64 } | null;
  readonly artifacts: readonly ArtifactReceipt[];
  readonly nativeError: OperationError | null;
}

function copyStream(facts: StatusStreamFacts): StreamStatus {
  return {
    ...(facts.stageIndex === undefined ? {} : { stageIndex: facts.stageIndex }),
    stream: { ...facts.stream, owner: { ...facts.stream.owner } },
    counters: { ...facts.counters },
    oldestReplayableOffset: facts.oldestReplayableOffset,
    finalOffset: facts.finalOffset,
    outputComplete: facts.outputComplete,
    disposition: facts.disposition,
    gaps: facts.gaps === null ? null : cloneGapPage(facts.gaps),
    lineTiming: facts.lineTiming === null ? null : { ...facts.lineTiming },
    artifact: facts.artifact === null ? null : { ...facts.artifact },
  };
}

function cloneGapPage(page: GapPage): GapPage {
  return {
    streamNumber: page.streamNumber,
    direction: page.direction,
    ranges: page.ranges.map((range) => ({ ...range })),
    nextCursor: page.nextCursor,
    truncated: page.truncated,
    retainedRanges: page.retainedRanges,
  };
}

/** Assemble the public operational record from facts the broker already owns. */
export function projectOperationStatus(
  facts: OperationStatusFacts,
): OperationStatus {
  return {
    version: facts.version,
    owner: { ...facts.owner },
    workerIncarnation: facts.workerIncarnation,
    operationId: facts.operationId,
    requestId: facts.requestId,
    lifetime: facts.lifetime,
    state: facts.state,
    terminal: facts.terminal,
    terminalCause:
      facts.terminalCause === null ? null : { ...facts.terminalCause },
    secondaryErrors: facts.secondaryErrors.map((error) => ({ ...error })),
    cleanupComplete: facts.cleanup.complete,
    cleanupScope: facts.cleanup.scope,
    // Certainty describes what completion claims are proved. An incomplete
    // cleanup can never be proved, whatever the internal record carries.
    cleanupCertainty: facts.cleanup.complete
      ? facts.cleanup.certainty
      : 'uncertain',
    outputComplete: facts.outputComplete,
    cleanupPredicates:
      facts.cleanupPredicates === undefined || facts.cleanupPredicates === null
        ? null
        : { ...facts.cleanupPredicates },
    ...(facts.descendants === undefined
      ? {}
      : { descendants: { ...facts.descendants } }),
    milestones: {
      processExitAt: facts.milestones?.processExitAt ?? null,
      treeExitAt: facts.milestones?.treeExitAt ?? null,
      outputEofAt: {
        stdout: facts.milestones?.outputEofAt.stdout ?? null,
        stderr: facts.milestones?.outputEofAt.stderr ?? null,
      },
    },
    streams: facts.streams.map(copyStream),
    // The same invariant applies to every stage record.
    stages: structuredClone(
      (facts.stages ?? []).map((stage) => ({
        ...stage,
        cleanup: stage.cleanup.complete
          ? stage.cleanup
          : { ...stage.cleanup, certainty: 'uncertain' as const },
      })),
    ),
    ...(facts.retirements === undefined
      ? {}
      : { retirements: structuredClone(facts.retirements) }),
    startedAt: facts.startedAt,
    deadlineAt: facts.deadlineAt,
    expiresAt: facts.expiresAt,
    heartbeatAt: facts.heartbeatAt,
    resolved: { ...facts.resolved },
    retainedRange:
      facts.retainedRange === null ? null : { ...facts.retainedRange },
    artifacts: facts.artifacts.map((artifact) => ({ ...artifact })),
    nativeError: facts.nativeError === null ? null : { ...facts.nativeError },
  };
}

export function projectOperationRef(status: OperationStatus): OperationRef {
  return {
    owner: { ...status.owner },
    workerIncarnation: status.workerIncarnation,
    operationId: status.operationId,
    requestId: status.requestId,
    lifetime: status.lifetime,
    state: status.state,
    terminal: status.terminal,
  };
}

export function projectOperationDescriptor(
  status: OperationStatus,
  input: {
    readonly createdAt: Iso8601;
    readonly streams: OperationDescriptor['streams'];
  },
): OperationDescriptor {
  return {
    owner: { ...status.owner },
    workerIncarnation: status.workerIncarnation,
    operationId: status.operationId,
    requestId: status.requestId,
    lifetime: status.lifetime,
    state: status.state,
    terminal: status.terminal,
    streams: input.streams,
    deadlineAt: status.deadlineAt,
    createdAt: input.createdAt,
  };
}

export interface ResolvedPlanInput {
  readonly normalized: NormalizedSpawn;
  readonly envBaselineId: string;
  readonly argvParser: ResolvedPlan['argvParser'];
  readonly program: string | null;
  readonly backend: {
    readonly native: NativeBackendKind;
    readonly cleanupScope: CleanupScope | null;
  };
  readonly warnings: readonly string[];
}

/** Pure `io_explain` projection once the backend has resolved the executable. */
export function projectResolvedPlan(input: ResolvedPlanInput): ResolvedPlan {
  const { normalized } = input;
  return {
    kind: 'spawn',
    mode: normalized.terminal === undefined ? 'bytes' : 'terminal',
    ...(normalized.terminal === undefined
      ? {}
      : {
          terminal: { ...normalized.terminal },
          demand: {
            processes: 1,
            streams: 2,
            ptys: 1,
            ptyLanes: 2,
            blockingSlots: 2,
          },
        }),
    program: input.program,
    argv: [...normalized.argv],
    argvParser: input.argvParser,
    cwd: normalized.cwd,
    envBaselineId: input.envBaselineId,
    engine: null,
    profile: null,
    interactive: null,
    stdin:
      normalized.stdin === 'closed'
        ? 'closed'
        : normalized.stdin === 'pipe'
          ? 'pipe'
          : 'file',
    endpoints: [],
    backend: {
      native: input.backend.native,
      cleanupScope: input.backend.cleanupScope,
    },
    budgets: {
      deadlineAt: null,
      deadlineMs: normalized.deadlineMs,
      capture: normalized.capturePolicy.capture,
      previewBytes: normalized.capturePolicy.previewBytes,
    },
    warnings: [...input.warnings],
  };
}

// ---- managed operation broker ------------------------------------------

/**
 * The broker owns admission ordering, retained identity, first-cause terminal
 * selection, output wiring and the managed-operation tools. It consumes the
 * released `process-contract.ts` seam and the real I8 output store; it never
 * launches outside a registry lease and never invents native facts.
 *
 * Background rule: the durable record, map entry and lifecycle task are
 * registered before the first await. `io_run` waits only for the contracted
 * observation window; sink opening and launch may still be pending when it
 * returns `starting`, and every background promise is retained and handled.
 */

export interface OperationLeaseCapture {
  readonly owner: Readonly<Owner>;
  readonly configVersion: number;
  readonly cwd: string;
  readonly env: Readonly<NodeJS.ProcessEnv>;
  readonly limits: Readonly<LimitSet>;
}

export interface OperationLease {
  readonly operationId: string;
  readonly requestId: RequestId;
  readonly capture: OperationLeaseCapture;
  readonly signal: AbortSignal;
  admit(candidate: {
    readonly canonicalHash: string;
    readonly workerIncarnation: string | null;
    readonly lookup: AdmissionCandidate['lookup'];
  }): Promise<AdmissionDecision>;
  dispatch(lookup: AdmissionCandidate['lookup']): Promise<TransitionDecision>;
  assertLaunchable(): void;
  releaseAdmission(): void;
  rollbackUnsubmitted(): void;
  releaseAfterResolution(
    decision: Extract<TransitionDecision, { kind: 'committed' }>,
  ): void;
}

export interface OperationRegistry {
  describe(handle: string): SessionDescriptor | null;
  /**
   * Read-only descriptor for a captured operation owner. Optional only for
   * structural test doubles; the real registry always supplies it. It never
   * leases, touches or requires live state, and an unknown, closed, foreign or
   * reset generation yields null.
   */
  describeOwner?(owner: Owner): SessionDescriptor | null;
  /**
   * Current-generation fence before retained or provisional resolution.
   * Optional only for structural test doubles; the real registry always
   * supplies it. It never leases, touches or requires live state.
   */
  validateManagedHandle?(handle: string): SessionResult<SessionDescriptor>;
  captureManagedConfiguration(
    handle: string,
  ): SessionResult<OperationLeaseCapture>;
  acquireManagedOperation(
    handle: string,
    operationId: string,
    requestId: string,
    resources: {
      readonly processes: number;
      readonly streams: number;
      readonly ptys: number;
    },
  ): Promise<SessionResult<OperationLease>>;
}

export interface OperationBrokerServices {
  /** Optional occurrence observer; it never participates in ownership decisions. */
  readonly diagnostics?: {
    error(fact: DiagnosticErrorFact): void;
    timing?(
      stage: TimingSample['stage'],
      durationMs: number,
      owner?: DiagnosticOwnerTag,
    ): void;
  };
  /** One host monotonic clock for measured diagnostic intervals; no native clock inference. */
  readonly diagnosticNowMs?: () => number;
  /** Development-only observation trace; it never participates in any decision. */
  readonly trace?: (event: Record<string, unknown>) => void;
  readonly shell?: ManagedShellRuntime;
  readonly registry: OperationRegistry;
  readonly admission: AdmissionService;
  readonly output: OutputStore;
  readonly backend: ProcessBackend | null;
  /**
   * Why no backend is connected, when the host knows the exact class. A host
   * with no usable artifact is BACKEND_UNAVAILABLE; a worker whose declared
   * version or protocol is incompatible is BACKEND_VERSION_MISMATCH.
   */
  readonly backendUnavailable?: {
    readonly code: 'BACKEND_UNAVAILABLE' | 'BACKEND_VERSION_MISMATCH';
    readonly message: string;
  } | null;
  readonly nativeKind?: 'rust' | 'node-reference';
  /** Copy lifecycle broker; when present, managed copy routes to it. */
  readonly copy?: CopyOperationBroker | null;
  /** Standalone endpoints, when the host wired a file endpoint backend. */
  readonly endpoints?: EndpointRegistry | null;
  readonly pipes?: PipeEndpointRegistry | null;
}

export interface RunRequest {
  readonly session: string;
  readonly requestId: RequestId;
  readonly spec: IoSpec;
  readonly waitMs?: number;
  readonly render?: RenderMode;
  /** Internal cell seam; never accepted from a tool's serialized arguments. */
  readonly origin?: {
    readonly isActive: () => boolean;
    /**
     * Host-owned completion of the originating evaluation. It is a distinct
     * signal from any per-call dispatch signal, and cell lifetime is refused
     * without it.
     */
    readonly completion?: AbortSignal;
    readonly onOperation: (operation: OperationRef) => void;
  };
  /**
   * Encoded-reply reservation seam of the MCP layer. Called with the complete
   * reply minus its output preview, it returns the encoded budget left for
   * the preview (PreviewRequest.maxEncodedBytes) after the envelope, text
   * copy and response metadata are reserved. Absent: the raw ceiling.
   */
  readonly outputBudget?: (withoutOutput: RunResult | WaitResult) => number;
}

export interface RunResult {
  readonly operation: OperationRef;
  readonly status: OperationStatus;
  readonly output?: BoundedOutput;
}

export interface WaitResult {
  readonly status: OperationStatus;
  readonly output?: BoundedOutput;
  readonly cursor: ByteCursor;
  readonly changed: boolean;
}

export interface ListResult {
  readonly operations: OperationStatus[];
  readonly endpoints: EndpointDescriptor[];
  readonly nextCursor: string | null;
}

/**
 * One stable, mixed inventory page. Operations and standalone endpoints share
 * one tagged ordering key, so a cursor advances across both without duplicates,
 * starvation or a per-kind cursor. A legacy untagged cursor is an operation id.
 */
export function pageInventory(input: {
  readonly operations: readonly OperationStatus[];
  readonly endpoints: readonly EndpointDescriptor[];
  readonly cursor?: string;
  readonly pageMax: number;
}): ListResult {
  const entries: Array<{
    key: string;
    operation?: OperationStatus;
    endpoint?: EndpointDescriptor;
  }> = [
    ...input.operations.map((operation) => ({
      key: 'o:' + operation.operationId,
      operation,
    })),
    ...input.endpoints.map((endpoint) => ({
      key: 'e:' + endpoint.endpointId,
      endpoint,
    })),
  ].sort((left, right) =>
    left.key < right.key ? -1 : left.key > right.key ? 1 : 0,
  );
  let start = 0;
  if (input.cursor !== undefined) {
    const direct = entries.findIndex((entry) => entry.key === input.cursor);
    if (direct >= 0) {
      start = direct + 1;
    } else {
      const legacy = entries.findIndex(
        (entry) => entry.operation?.operationId === input.cursor,
      );
      start = legacy < 0 ? entries.length : legacy + 1;
    }
  }
  const pageMax = Math.max(1, input.pageMax);
  const page = entries.slice(start, start + pageMax);
  const more = page.length > 0 && start + page.length < entries.length;
  return {
    operations: page.flatMap((entry) =>
      entry.operation === undefined ? [] : [entry.operation],
    ),
    endpoints: page.flatMap((entry) =>
      entry.endpoint === undefined ? [] : [entry.endpoint],
    ),
    nextCursor: more ? (page[page.length - 1] as { key: string }).key : null,
  };
}

export interface CancelToolResult {
  readonly requested: boolean;
  readonly acknowledgedAt: Iso8601;
  readonly cleanup: 'pending' | 'complete' | 'uncertain';
  readonly scope: CleanupScope | null;
  readonly discarded: GapPage | null;
}

export interface WriteToolResult {
  readonly acceptedBytes: ExactU64;
  readonly nextOffset: ExactU64;
  readonly replayed: boolean;
  readonly counters: ByteCounters;
  readonly deadlineAt: Iso8601;
}

/** The public fence result is exactly the declared write-fence status. */
export type CloseStdinToolResult = WriteFenceStatus;

export interface ReadToolResult {
  readonly data: string;
  readonly encoding: 'utf8' | 'base64';
  readonly cursor: ExactU64;
  readonly gaps: GapPage;
  readonly retained: boolean;
  readonly truncated: boolean;
  readonly artifact?: ArtifactReceipt;
  readonly render: RenderMode;
  readonly renderedText: string | null;
  readonly timingCoverage: TimingCoverage;
}

type Outcome<T> = { ok: true; value: T } | { ok: false; error: OperationError };

function brokerFailure(
  code: OperationError['code'],
  phase: OperationError['phase'],
  message: string,
  extra: Partial<OperationError> = {},
): { ok: false; error: OperationError } {
  return {
    ok: false,
    error: { code, phase, message, retryable: false, ...extra },
  };
}

function isoAfter(anchor: string, milliseconds: number): string {
  return new Date(Date.parse(anchor) + milliseconds).toISOString();
}

interface TerminalSelection {
  readonly terminal: TerminalState;
  readonly cause: TerminalCause;
  readonly at: RetryTimestamp;
}

interface Deferred {
  readonly promise: Promise<void>;
  resolve(): void;
}

function deferred(): Deferred {
  let resolve: () => void = () => undefined;
  const promise = new Promise<void>((done) => {
    resolve = done;
  });
  return { promise, resolve: () => resolve() };
}

interface OperationNativeObservation {
  readonly owner: NativeDiagnosticOwner;
  readonly operationId: string;
  readonly objectiveMs: number;
  readonly clock: (() => number) | null;
  requested: boolean;
  firstIntentAt: number | null;
  proved: boolean;
  hostCleanupStartedAt: number | null;
  cleanupTimingFinished: boolean;
}

interface OperationDiagnosticOccurrence {
  readonly error: OperationError;
  readonly source: 'adoption' | 'effect';
  paired: boolean;
}

type RetainedDiagnosticControl = 'stdin-fence' | 'in' | 'out' | 'whole';

interface OperationEntry {
  readonly operationId: string;
  readonly kind: DrainTarget['kind'];
  readonly requestId: RequestId;
  readonly owner: Owner;
  readonly configVersion: number;
  readonly lifetime: Lifetime;
  readonly canonicalHash: string;
  readonly cwd: string;
  readonly limits: LimitSet;
  readonly createdAtIso: Iso8601;
  readonly admissionIso: Iso8601;
  readonly admissionNativeAnchor: number;
  readonly deadlineMs: number;
  readonly nativeObservation: OperationNativeObservation;
  terminalMode: boolean;
  shell: PreparedShellOperation | null;
  cmd: PreparedCmdOperation | null;
  pipelinePlan: PipelinePlan | null;
  pipelineConfig: PipelineLaunchConfig | null;
  pipelineStreams: PipelineStreamAllocation | null;
  pipelineDeadline: PipelineDeadlineFact | null;
  pipelineConsumer: PipelineConsumerLedger | null;
  preparationTimer: ReturnType<typeof setTimeout> | null;
  stageExits: Map<number, PipelineStageExitFact>;
  stageLaunches: Map<number, PipelineStageLaunchFact>;
  shellStorage: ShellStorageLease | null;
  shellPreparing: boolean;
  shellClean: boolean;
  nativeDispatched: boolean;
  normalized: NormalizedSpawn | null;
  resolvedProgram: string | null;
  claim: LaunchClaim | null;
  streams: ProcessStreamAllocation | null;
  terminalStreams: TerminalStreamAllocation | null;
  terminalConfig: CapturedTerminalConfig | null;
  terminalSnapshot: TerminalSnapshot | null;
  terminalCloseDeadlines: Map<'in' | 'out' | 'whole', number>;
  terminalInputWrite: 'idle' | 'pending' | OperationError;
  reservation: OutputReservation | null;
  captures: Array<{
    readonly name: 'stdout' | 'stderr' | 'terminal';
    readonly stageIndex?: number;
    readonly capture: OutputCapture;
  }>;
  writeLedger: WriteLedger | null;
  lease: OperationLease | null;
  readonly prepared: Deferred;
  readonly admissionSettled: Deferred;
  prepError: OperationError | null;
  prepDone: boolean;
  allocationPending: boolean;
  prepublished: boolean;
  recordVersion: number;
  settledRecord: AdmissionRecord | null;
  /** PRC-01 shares the durable publication with duplicates before returning a handle. */
  provisionalWrite: ReturnType<
    NonNullable<AdmissionService['ensureProvisional']>
  > | null;
  provisional: AdmissionRecord | null;
  /**
   * The exact refusal selected for the provisional row, available to replay
   * while the journal write settles.
   */
  preLaunchRefusal: OperationError | null;
  retainedRecord: AdmissionRecord | null;
  workerIncarnation: string | null;
  state: OperationState;
  terminal: TerminalSelection | null;
  exit: ProcessExitFact | null;
  producerEnd: {
    stdout: ProducerEndFact | null;
    stderr: ProducerEndFact | null;
    terminal: ProducerEndFact | null;
  };
  cleanup: CleanupFacts;
  cleanupObservedAt: number;
  /** First instant cleanup was proved complete, in broker ISO time. */
  cleanupCompletedIso: Iso8601 | null;
  /** First observations, as ISO projections of the native clock. */
  milestones: {
    processExitAt: Iso8601 | null;
    treeExitAt: Iso8601 | null;
    outputEofAt: { stdout: Iso8601 | null; stderr: Iso8601 | null };
  };
  cleanupDeadline: number;
  failures: OperationError[];
  diagnosticOccurrences: OperationDiagnosticOccurrence[];
  diagnosticControlFailures: Set<RetainedDiagnosticControl>;
  admissionError: OperationError | null;
  cancelRequested: boolean;
  cancelRequestedAt: Iso8601 | null;
  /** Exact drain authority that requested cancellation; null for non-drain paths. */
  drainCancel: {
    readonly drainId: string;
    readonly decisionVersion: number;
  } | null;
  deadlineObservedAt: number | null;
  nativeDeadlineMs: number;
  deadlineAt: Iso8601;
  startedAt: Iso8601 | null;
  heartbeatAt: Iso8601;
  version: number;
  submitted: boolean;
  admissionRejection: Extract<AdmissionDecision, { kind: 'rejected' }> | null;
  nativeReleaseProved: boolean;
  nativeReleaseInFlight: Promise<boolean> | null;
  /** The worker's cancellation escalation, from its terminal record. */
  escalation?: NativeEscalation | null;
  terminalCommitted: boolean;
  commitInFlight: Promise<void> | null;
  resolveStarted: boolean;
  /** First instant a natural exit began waiting for its producer ends. */
  producerEndDeadline: number | null;
  resolvedRecord: AdmissionRecord | null;
  finalizeAttempted: boolean;
  sinksFinalized: boolean;
  sinksClosed: boolean;
  sinksPending: StreamRef[];
  finalized: boolean;
  pinnedUnresolvable: boolean;
  advanceScheduled: boolean;
  resolutionRetryMs: number;
  disposed: boolean;
  retireAt: RetryTimestamp | null;
  background: Promise<void>;
  lifecycle: Promise<void> | null;
  tail: Promise<void>;
  waiters: Set<() => void>;
  unsubscribers: Array<() => void>;
  /** Removes the cell-completion listener; null for session lifetime. */
  cellDetach: (() => void) | null;
}

/**
 * Shared current-generation fence for callers that resolve retained state.
 * It never leases, touches or requires live session state, so closed and
 * expired sessions still pass at their current generation.
 */
export function validateCurrentHandle(
  registry: OperationRegistry,
  session: string,
): SessionResult<SessionDescriptor> {
  if (registry.validateManagedHandle !== undefined) {
    return registry.validateManagedHandle(session);
  }
  // Compatibility only for structural test doubles that predate the seam.
  const descriptor = registry.describe(session);
  if (descriptor !== null) return { ok: true, result: descriptor };
  return {
    ok: false,
    error: {
      code: 'SESSION_UNKNOWN',
      phase: 'admission',
      message: 'Unknown session handle.',
      retryable: false,
      certainty: 'proved',
    },
  };
}

export class ManagedOperationBroker {
  private readonly entries = new Map<string, OperationEntry>();
  private readonly bootstrapClaims = new Map<
    string,
    {
      readonly claim: LaunchClaim;
      readonly observation: OperationNativeObservation;
      facts: CleanupFacts | null;
      release: Promise<boolean> | null;
    }
  >();
  private readonly pendingByRequest = new Map<RequestId, OperationEntry>();
  /**
   * Identity-exact completed observations for captured targets whose retained
   * entry retired. Bounded by the producer's maximum concurrent operations, so
   * steady state cannot grow without limit; an evicted identity reports
   * unavailable rather than inventing proof.
   */
  private readonly completedDrainObservations = new Map<
    string,
    Extract<DrainTargetObservation, { kind: 'observed' }>
  >();
  private closing = false;
  private readonly diagnosticClock: () => number;
  /** The last success-blocked clause traced per operation; dev trace only. */
  private readonly blockedTrace = new Map<string, string>();

  constructor(private readonly services: OperationBrokerServices) {
    this.diagnosticClock =
      services.diagnosticNowMs ?? (() => performance.now());
  }

  private closingFailure(): Outcome<never> {
    return brokerFailure(
      'OPERATION_TERMINAL',
      'admission',
      'the operation broker is closing',
      { certainty: 'proved' },
    );
  }

  private requestConflict(): Outcome<never> {
    return brokerFailure(
      'REQUEST_CONFLICT',
      'admission',
      'the request ID was used with different arguments or from another owner',
    );
  }

  /**
   * Current-generation handle fence. The real registry supplies the distinct
   * structural, foreign, unknown and stale outcomes without leasing or live
   * state; a structural test double that predates the seam falls back to its
   * descriptor so unrelated fakes keep their existing behavior.
   */
  private currentHandle(session: string): SessionResult<SessionDescriptor> {
    return validateCurrentHandle(this.services.registry, session);
  }

  private retainedOwnerFailure(
    owner: Owner | null,
    descriptor: Owner,
  ): Outcome<never> | null {
    if (
      owner === null ||
      owner.hostId !== descriptor.hostId ||
      owner.brokerInstance !== descriptor.brokerInstance ||
      owner.sessionId !== descriptor.sessionId ||
      owner.generation !== descriptor.generation
    ) {
      return brokerFailure(
        'REQUEST_CONFLICT',
        'admission',
        'the retained request ID belongs to another owner',
      );
    }
    return null;
  }

  // ---- io_run ----------------------------------------------------------

  /**
   * The consumer mode of a stream this caller borrowed from an endpoint. A
   * retained endpoint owns its bytes for replay, so a copy that consumed them
   * would destroy the evidence its own mode promises to keep.
   */
  private borrowedConsumerMode(
    session: string,
    stream: StreamRef,
  ): ConsumerMode | null {
    if (stream.endpointId === null) return null;
    const rows = [
      ...(this.services.endpoints?.list(session) ?? []),
      ...(this.services.pipes?.list(session) ?? []),
    ];
    const found = rows.find((entry) => entry.endpointId === stream.endpointId);
    return found?.consumerMode ?? null;
  }
  async run(request: RunRequest): Promise<Outcome<RunResult>> {
    // The observation window starts with the request, before any lookup,
    // resolution, allocation or filesystem work.
    const requestStartedAt = performance.now();
    // Bind the hash and every later launch step to the same caller snapshot.
    // Cell signals/callbacks are live ownership objects and stay outside it.
    try {
      request = { ...request, spec: structuredClone(request.spec) };
    } catch {
      return brokerFailure(
        'ARGUMENT_INVALID',
        'launch',
        'The operation spec must be structured data.',
      );
    }
    // Structure is context-independent: it wins over shutdown and over every
    // request-ID conflict. This boundary is pure and creates no owner, lease or
    // live capture before the closing latch can refuse.
    const structural = validateRunCallerStructure({
      session: request.session,
      requestId: request.requestId,
      spec: request.spec,
    });
    if (!structural.ok) return structural;
    // Intake closes synchronously; an in-flight dispose never admits new work.
    if (this.closing) return this.closingFailure();

    // The current host/broker/session generation fence precedes provisional and
    // retained resolution. Closed and expired sessions still pass it; a stale
    // generation or an unknown/foreign handle fails before any conflict.
    const current = this.currentHandle(request.session);
    if (!current.ok) return { ok: false, error: current.error };
    let descriptor = current.result;

    // Copy lifecycle runs entirely in its own broker. It owns admission,
    // provisional registration, bounded observation and retained resolution, so
    // an identical retry is answered from the live copy entry rather than from
    // process-only retention.
    if (request.spec.kind === 'copy') {
      const copy = this.services.copy ?? null;
      if (copy === null) return unsupportedKind('copy');
      // CAP-07.1: a retained endpoint keeps its bytes for replay. Borrowing it
      // into a copy would read them destructively, so the conflict is refused
      // here, before any lookup, allocation or native I/O.
      for (const part of ['source', 'sink'] as const) {
        const borrowed = request.spec[part];
        if (!('stream' in borrowed)) continue;
        if (
          this.borrowedConsumerMode(request.session, borrowed.stream) ===
          'retained'
        )
          return brokerFailure(
            'CONSUMER_MODE_CONFLICT',
            'admission',
            'A retained endpoint owns its bytes for replay and cannot be borrowed into a copy.',
            { dimension: 'consumerMode', certainty: 'proved' },
          );
      }
      const lifetime: Lifetime =
        request.spec.lifetime === 'cell' ? 'cell' : 'session';
      return copy.run({
        session: request.session,
        requestId: request.requestId,
        spec: request.spec,
        owner: this.ownerFrom(descriptor),
        cwd: descriptor.cwd,
        configVersion: descriptor.configVersion,
        limits: descriptor.limits,
        ...(request.waitMs === undefined ? {} : { waitMs: request.waitMs }),
        ...(request.spec.deadlineMs === undefined
          ? {}
          : { deadlineMs: request.spec.deadlineMs }),
        ...(lifetime === 'session' ? {} : { lifetime }),
        ...(request.origin === undefined ? {} : { origin: request.origin }),
      });
    }

    const caller = callerHash(request.session, request.requestId, request.spec);
    let retained: AdmissionRecord | null;
    let ageRefusal: OperationError | null;
    let pendingLookup: OperationError | null = null;
    try {
      ({ retained, ageRefusal } = await lookupForStart(
        this.services.admission,
        request.requestId,
      ));
    } catch (error) {
      if (
        !isOperationError(error, {
          maxAlternatives: descriptor.limits.records.paginationMax,
        })
      )
        throw error;
      if (
        error.code !== 'INTERNAL' ||
        error.phase !== 'admission' ||
        !error.retryable
      )
        return { ok: false, error };
      // The journal cannot answer during its write. An identical local start
      // can still join the original admission.
      pendingLookup = error;
      retained = null;
      ageRefusal = null;
    }
    if (this.closing) return this.closingFailure();
    // Recheck the exact handle after the awaited lookup, before any provisional
    // or retained state can be returned.
    const recheck = this.currentHandle(request.session);
    if (!recheck.ok) return { ok: false, error: recheck.error };
    descriptor = recheck.result;
    // Deduplication precedes the origin fence: a request ID accepted earlier
    // stays resolvable after its cell completed, and a retry in a later cell
    // observes that record instead of acquiring a second owner. No later cell
    // signal is attached to the existing work.
    if (retained === null) {
      // A concurrent identical request may still be provisional (no durable
      // record yet). Compare caller semantics before any fresh owner is made.
      const pending = this.pendingByRequest.get(request.requestId);
      if (pending !== undefined) {
        if (pending.disposed) {
          this.pendingByRequest.delete(request.requestId);
        } else if (pending.canonicalHash !== caller) {
          return pendingLookup === null
            ? this.requestConflict()
            : { ok: false, error: pendingLookup };
        } else {
          const result = await this.observePendingRun(pending, request.session);
          if (result.ok) request.origin?.onOperation(result.value.operation);
          return result;
        }
      }
    }
    if (retained !== null) {
      // Owner applicability (including the exact generation) precedes caller
      // equality, so a foreign owner never appears as a parameter conflict.
      const ownerFailure = this.retainedOwnerFailure(
        retained.owner,
        descriptor,
      );
      if (ownerFailure !== null) return ownerFailure;
      if (retained.canonicalHash !== caller) return this.requestConflict();
      const result = this.retainedRun(retained, descriptor);
      if (result.ok) request.origin?.onOperation(result.value.operation);
      return result;
    }
    if (pendingLookup !== null) return { ok: false, error: pendingLookup };
    // The request-ID age rule refuses before any provisional owner or entry.
    if (ageRefusal !== null) return { ok: false, error: ageRefusal };

    // Fresh admission needs a live origin. A completed cell cannot create new
    // work; it can only observe what its predecessor already accepted.
    if (request.origin !== undefined && !request.origin.isActive()) {
      return brokerFailure(
        'SESSION_RESET',
        'admission',
        'the originating execution ended before operation ownership was established',
      );
    }
    const lifetime: Lifetime =
      (request.spec.kind === 'spawn' ||
        request.spec.kind === 'shell' ||
        request.spec.kind === 'pipeline' ||
        request.spec.kind === 'cmd-file') &&
      request.spec.lifetime === 'cell'
        ? 'cell'
        : 'session';
    const completion = request.origin?.completion;
    if (lifetime === 'cell' && completion === undefined) {
      return brokerFailure(
        'CAPABILITY_UNAVAILABLE',
        'launch',
        'cell lifetime requires a real originating cell binding',
        {
          capability: 'io.process.spawn',
          certainty: 'proved',
          nextStep: 'Use lifetime "session".',
        },
      );
    }

    const limits = descriptor.limits;
    const effectiveWindow = Math.min(
      request.waitMs ?? limits.operations.runWaitDefaultMs,
      limits.operations.runWaitMaxMs,
    );
    const deadline = requestStartedAt + effectiveWindow;

    const spawnShape =
      request.spec.kind === 'shell'
        ? shellSpawnSpec(request.spec)
        : request.spec.kind === 'cmd-file'
          ? cmdSpawnSpec(request.spec)
          : { ok: true as const, value: request.spec };
    if (!spawnShape.ok) return spawnShape;
    if (request.spec.kind === 'shell' && this.services.shell === undefined)
      return unsupportedKind('shell');
    const plan =
      request.spec.kind === 'pipeline'
        ? planLinearPipeline({
            owner: this.ownerFrom(descriptor),
            requestId: request.requestId,
            configVersion: descriptor.configVersion,
            captureCwd: descriptor.cwd,
            spec: request.spec,
            limits,
            cellBinding: lifetime === 'cell',
          })
        : validateSpawnStructure(
            spawnShape.value,
            limits,
            undefined,
            lifetime === 'cell',
          );
    if (!plan.ok) {
      return plan;
    }
    if (
      this.entries.size >= limits.records.maxRecords ||
      this.bootstrapClaims.size >= MAX_BOOTSTRAP_CLAIMS
    ) {
      this.expireRetained();
      void this.reconcileBootstrap();
      if (
        this.entries.size >= limits.records.maxRecords ||
        this.bootstrapClaims.size >= MAX_BOOTSTRAP_CLAIMS
      ) {
        return brokerFailure(
          'CAPACITY_EXCEEDED',
          'admission',
          'managed operation retention or pending cleanup capacity is full',
          {
            retryable: true,
            dimension: 'records.maxRecords',
            scope: 'installation',
          },
        );
      }
    }

    const backend = this.services.backend;
    if (backend === null) {
      const missing = this.services.backendUnavailable ?? null;
      if (missing !== null) {
        const refusal = brokerFailure(missing.code, 'launch', missing.message);
        this.observeUnbackedFailure(request.requestId, refusal.error);
        return refusal;
      }
      return brokerFailure(
        'CAPABILITY_UNAVAILABLE',
        'launch',
        'no managed process backend is connected',
        {
          capability: 'io.process.spawn',
          certainty: 'proved',
          nextStep: 'Connect the native process backend.',
        },
      );
    }
    const capabilities = backend.capabilities();
    if (request.spec.kind === 'pipeline') {
      if (
        capabilities.pipeline !== true ||
        backend.allocatePipelineStreams === undefined ||
        backend.spawnPipeline === undefined
      )
        return unsupportedKind('pipeline');
      if (
        request.spec.completion === 'consumer' &&
        capabilities.pipelineConsumerRelay !== 1
      )
        return brokerFailure(
          'CAPABILITY_UNAVAILABLE',
          'launch',
          'The provisioned backend does not support consumer relay and managed retirement.',
          { capability: 'io.process.pipeline', certainty: 'proved' },
        );
      if (
        request.spec.completion === 'consumer' &&
        2 * request.spec.stages.length +
          2 +
          Number(request.spec.stdin === 'pipe') >
          descriptor.limits.threads.blockingPoolPerWorker
      )
        return brokerFailure(
          'CAPACITY_EXCEEDED',
          'admission',
          'The consumer pipeline exceeds its captured worker thread capacity.',
          { dimension: 'threads.blockingPoolPerWorker', certainty: 'proved' },
        );
      if (
        capabilities.pipelineStageDeadlines !== 1 &&
        request.spec.stages.some((stage) => stage.deadlineMs !== undefined)
      )
        return brokerFailure(
          'CAPABILITY_UNAVAILABLE',
          'launch',
          'Independent stage deadlines are not implemented by this graph backend.',
          { capability: 'io.process.pipeline', certainty: 'proved' },
        );
    }
    if (
      request.spec.kind === 'cmd-file' &&
      capabilities.rawCommandLine !== true
    )
      return brokerFailure(
        'CAPABILITY_UNAVAILABLE',
        'launch',
        'The provisioned backend does not support structured command files.',
        { capability: 'io.shell', certainty: 'proved' },
      );
    const terminalMode =
      (request.spec.kind === 'spawn' || request.spec.kind === 'shell') &&
      request.spec.mode === 'terminal';
    if (
      terminalMode &&
      (capabilities.terminalProtocol !== 1 ||
        backend.allocateTerminalStreams === undefined ||
        backend.spawnTerminal === undefined ||
        backend.resizeTerminal === undefined ||
        backend.closeTerminal === undefined)
    )
      return brokerFailure(
        'CAPABILITY_UNAVAILABLE',
        'launch',
        'The backend does not implement the terminal protocol and its required methods.',
        { capability: 'io.terminal', certainty: 'proved' },
      );
    if (
      terminalMode &&
      (limits.threads.perPty < 2 || limits.threads.blockingPoolPerWorker < 2)
    )
      return brokerFailure(
        'CAPACITY_EXCEEDED',
        'admission',
        'The captured terminal lane and control capacity is insufficient.',
        { dimension: 'threads', certainty: 'proved' },
      );
    if (
      (!terminalMode && !capabilities.byteSpawn) ||
      capabilities.ownership === null
    ) {
      return brokerFailure(
        'CAPABILITY_UNAVAILABLE',
        'launch',
        capabilities.detail ?? 'managed byte spawn is not available',
        {
          capability: 'io.process.spawn',
          certainty: 'proved',
          nextStep: 'A real ownership scope is required.',
        },
      );
    }

    const operationId = `op.${randomBytes(16).toString('hex')}`;
    const specDeadlineMs =
      (request.spec.kind === 'spawn' ||
        request.spec.kind === 'shell' ||
        request.spec.kind === 'pipeline' ||
        request.spec.kind === 'cmd-file') &&
      request.spec.deadlineMs !== undefined
        ? request.spec.deadlineMs
        : limits.operations.deadlineDefaultMs;
    const anchorIso = new Date().toISOString();
    const admissionClock = backend.clock();
    const anchorMs =
      admissionClock.deadlineAnchorMs?.() ?? admissionClock.nowMs();
    if (
      (request.spec.kind === 'pipeline' || terminalMode) &&
      (!Number.isSafeInteger(anchorMs + specDeadlineMs) ||
        anchorMs + specDeadlineMs <= 0)
    )
      return brokerFailure(
        'ARGUMENT_INVALID',
        'admission',
        'The absolute operation deadline exceeds the exact native clock range.',
      );
    const entry = this.createProvisionalEntry({
      operationId,
      kind: request.spec.kind,
      requestId: request.requestId,
      owner: this.ownerFrom(descriptor),
      configVersion: descriptor.configVersion,
      canonicalHash: caller,
      cwd: descriptor.cwd,
      limits,
      lifetime,
      deadlineMs: specDeadlineMs,
      anchorIso,
      anchorMs,
      observationClock: admissionClock.capability.suspendAware
        ? () => admissionClock.nowMs()
        : null,
    });
    entry.terminalMode = terminalMode;
    if (request.spec.kind === 'pipeline' && 'value' in plan)
      entry.pipelinePlan = plan.value as PipelinePlan;
    this.entries.set(operationId, entry);
    this.pendingByRequest.set(request.requestId, entry);
    this.armPreparationDeadline(entry);
    // The cell binding is atomic with the provisional entry: a signal that is
    // already closed withdraws the entry before anything is prepared, and a
    // later close reaches the same cancellation path as an explicit request.
    if (lifetime === 'cell' && completion !== undefined) {
      if (completion.aborted) {
        this.forget(entry);
        return brokerFailure(
          'SESSION_RESET',
          'admission',
          'the originating execution ended before operation ownership was established',
        );
      }
      const onAbort = () => this.onCellCompletion(entry);
      completion.addEventListener('abort', onAbort, { once: true });
      const detach = () => completion.removeEventListener('abort', onAbort);
      entry.cellDetach = detach;
      entry.unsubscribers.push(detach);
    }
    // No await separates the active-cell check, owner insertion and reference
    // publication. A cell can settle during preparation without losing its ref.
    request.origin?.onOperation(
      projectOperationRef(this.statusOf(entry, entry.state)),
    );
    // PRC-01: publish no operation handle before its admission record exists.
    // The row is provisional; the full admission supersedes it in place.
    entry.provisionalWrite =
      this.services.admission.ensureProvisional?.({
        requestId: request.requestId,
        kind: 'operation',
        canonicalHash: caller,
        owner: entry.owner,
        workerIncarnation: null,
        configVersion: entry.configVersion,
        lookup: operationLookup(this.statusOf(entry, entry.state)),
        reservations: {},
      }) ?? null;
    const provisional = await entry.provisionalWrite;
    if (provisional !== null) {
      if (!provisional.ok) {
        this.forget(entry);
        return { ok: false, error: provisional.error };
      }
      entry.provisional = provisional.record;
    }
    entry.background = this.prepareAndLaunch(entry, request);

    await Promise.race([entry.prepared.promise, sleepUntil(deadline)]);
    for (;;) {
      const awaitingTerminal = entry.terminal === null;
      const awaitingProducerEnds =
        entry.terminal?.cause?.kind === 'exited' &&
        !entry.cancelRequested &&
        !this.producerEndsObserved(entry);
      if (!awaitingTerminal && !awaitingProducerEnds) break;
      const remaining = deadline - performance.now();
      if (remaining <= 0) break;
      await this.waitForChange(entry, remaining);
    }
    if (entry.retainedRecord !== null) {
      const duplicate = this.retainedRun(entry.retainedRecord, entry.owner);
      await this.retireEntry(entry);
      return duplicate;
    }
    if (
      entry.prepDone &&
      entry.prepError !== null &&
      (!entry.submitted || entry.admissionRejection !== null) &&
      entry.finalized
    ) {
      // Settlement records definite refusals before handing back the error.
      if (entry.preLaunchRefusal !== null || entry.provisional === null)
        this.forget(entry);
      return { ok: false, error: entry.prepError };
    }
    const status = this.statusOf(entry, entry.state);
    const operation = projectOperationRef(status);
    const output = await this.outputWithin(
      entry,
      request.render,
      deadline - performance.now(),
      request.outputBudget?.({ operation, status }),
    );
    return {
      ok: true,
      value: { operation, status, ...output },
    };
  }

  /**
   * Bounded preparation and launch, always in the background. The entry exists
   * before this runs, so io_run can report a truthful pre-launch pending state.
   */
  private async prepareAndLaunch(
    entry: OperationEntry,
    request: RunRequest,
  ): Promise<void> {
    try {
      const wantsPipe =
        (request.spec.kind === 'spawn' ||
          request.spec.kind === 'shell' ||
          request.spec.kind === 'cmd-file') &&
        request.spec.stdin === 'pipe';
      const terminalMode =
        (request.spec.kind === 'spawn' || request.spec.kind === 'shell') &&
        request.spec.mode === 'terminal';
      const lease = await this.services.registry.acquireManagedOperation(
        request.session,
        entry.operationId,
        request.requestId,
        entry.pipelinePlan?.demand ?? {
          processes: 1,
          streams: terminalMode ? 2 : 2 + (wantsPipe ? 1 : 0),
          ptys: terminalMode ? 1 : 0,
        },
      );
      if (!lease.ok) {
        this.failPreparation(entry, lease.error);
        return;
      }
      const held = lease.result;
      entry.lease = held;
      this.observeNativeRevocation(entry, held.signal);
      if (!this.checkLaunchContinuation(entry)) {
        return;
      }
      if (this.closing || entry.cancelRequested || entry.disposed) {
        this.failPreparation(entry, {
          code: 'OPERATION_TERMINAL',
          phase: 'admission',
          message: 'the operation broker closed before launch',
          retryable: false,
          certainty: 'proved',
        });
        return;
      }
      const normalization: SpawnNormalizationInput = {
        owner: { ...held.capture.owner },
        requestId: request.requestId,
        configVersion: held.capture.configVersion,
        captureCwd: held.capture.cwd,
        captureEnv: baselineValues(held.capture.env),
        spec: request.spec,
        limits: held.capture.limits,
        cellBinding: entry.lifetime === 'cell',
      };
      let normalized: OperationResult<NormalizedSpawn>;
      if (request.spec.kind === 'pipeline') {
        const planned = planLinearPipeline({
          ...normalization,
          spec: request.spec,
        });
        if (!planned.ok) {
          this.failPreparation(entry, planned.error);
          return;
        }
        entry.pipelinePlan = planned.value;
        if (planned.value.completion === 'consumer')
          entry.pipelineConsumer = new PipelineConsumerLedger({
            operationId: entry.operationId,
            stageCount: planned.value.stages.length,
          });
        const last = planned.value.stages[planned.value.stages.length - 1]!;
        normalized = {
          ok: true,
          value: {
            owner: planned.value.owner,
            requestId: request.requestId,
            configVersion: held.capture.configVersion,
            program: last.program,
            argv: last.argv,
            cwd: last.cwd,
            env: last.env,
            stdin: planned.value.stdin,
            output: last.stdout,
            capturePolicy: last.stdoutPolicy,
            deadlineMs: planned.value.deadlineMs,
            lifetime: planned.value.lifetime,
          },
        };
        const stages: Array<PipelineLaunchConfig['stages'][number]> = [];
        for (const stage of planned.value.stages) {
          if (!this.checkLaunchContinuation(entry)) return;
          const resolution = await this.resolveBeforeLaunch(entry, stage);
          if (resolution.path === null) {
            this.failPreparation(
              entry,
              resolution.error ?? {
                code: 'PROGRAM_NOT_FOUND',
                phase: 'launch',
                message: 'A pipeline executable could not be resolved.',
                retryable: false,
              },
            );
            return;
          }
          stages.push({
            index: stage.index,
            program: resolution.path,
            argv: stage.argv,
            cwd: stage.cwd,
            env: stage.env,
            stderr: stage.stderr,
            deadlineNativeMs:
              stage.localDeadlineMs === null
                ? null
                : entry.admissionNativeAnchor + stage.localDeadlineMs,
          });
        }
        entry.pipelineConfig = {
          owner: { ...held.capture.owner },
          configVersion: held.capture.configVersion,
          stages,
          stdin: planned.value.stdin,
          output: last.stdout,
          limits: held.capture.limits,
          ...(planned.value.completion === 'consumer'
            ? { completion: 'consumer' as const }
            : {}),
        };
      } else if (
        request.spec.kind === 'shell' &&
        this.services.shell !== undefined
      ) {
        const planned = await this.services.shell.plan({
          ...normalization,
          operationId: entry.operationId,
          spec: request.spec,
        });
        if (!planned.ok) {
          this.failPreparation(entry, planned.error);
          return;
        }
        entry.shell = planned.value;
        const storage = this.services.shell.reserve(planned.value);
        if (!storage.ok) {
          this.failPreparation(entry, storage.error);
          return;
        }
        entry.shellStorage = storage.value;
        entry.shellClean = false;
        normalized = { ok: true, value: planned.value.normalized };
      } else if (request.spec.kind === 'cmd-file') {
        const planned = await planCmdFile({
          ...normalization,
          spec: request.spec,
        });
        if (!planned.ok) {
          this.failPreparation(entry, planned.error);
          return;
        }
        entry.cmd = planned.value;
        normalized = { ok: true, value: planned.value.normalized };
      } else normalized = normalizeSpawn(normalization);
      if (!normalized.ok) {
        this.failPreparation(entry, normalized.error);
        return;
      }
      // Resolution runs against the captured cwd/environment before the launch
      // config is captured or admission is submitted.
      const resolved =
        entry.pipelineConfig !== null
          ? {
              path: entry.pipelineConfig.stages[
                entry.pipelineConfig.stages.length - 1
              ]!.program,
              error: null,
            }
          : entry.cmd !== null || entry.shell?.commandLine !== undefined
            ? { path: normalized.value.program, error: null }
            : await resolveExecutable({
                program: normalized.value.program,
                cwd: normalized.value.cwd,
                env: normalized.value.env,
              });
      if (resolved.path === null) {
        this.failPreparation(
          entry,
          resolved.error ?? {
            code: 'PROGRAM_NOT_FOUND',
            phase: 'launch',
            message: 'the executable could not be resolved',
            retryable: false,
          },
        );
        return;
      }
      const config: CapturedProcessConfig = {
        owner: { ...held.capture.owner },
        configVersion: held.capture.configVersion,
        program: resolved.path,
        argv: normalized.value.argv,
        ...(entry.cmd !== null
          ? { commandLine: entry.cmd.commandLine }
          : entry.shell?.commandLine === undefined
            ? {}
            : { commandLine: entry.shell.commandLine }),
        ...(entry.shell?.consoleCodePage === undefined
          ? {}
          : { consoleCodePage: entry.shell.consoleCodePage }),
        cwd: normalized.value.cwd,
        env: normalized.value.env,
        stdin: normalized.value.stdin,
        output: normalized.value.output,
        limits: held.capture.limits,
      };
      const backend = this.services.backend;
      if (backend === null) {
        this.failPreparation(entry, {
          code: 'BACKEND_UNAVAILABLE',
          phase: 'launch',
          message: 'no managed backend is connected',
          retryable: false,
        });
        return;
      }
      if (!this.checkLaunchContinuation(entry)) return;
      const claim = backend.claim(
        held.capture.owner,
        entry.operationId,
        request.requestId,
        held.signal,
      );
      entry.claim = claim;
      this.observeNativeRevocation(entry, claim.signal);
      this.bootstrapClaims.set(entry.operationId, {
        claim,
        observation: entry.nativeObservation,
        facts: null,
        release: null,
      });
      let streams: ProcessStreamAllocation | null = null;
      entry.allocationPending = true;
      try {
        if (normalized.value.terminal !== undefined) {
          entry.terminalConfig = {
            ...config,
            terminal: normalized.value.terminal,
          };
          if (backend.allocateTerminalStreams === undefined)
            throw new Error('terminal stream allocator is unavailable');
          const allocated = await backend.allocateTerminalStreams(
            claim,
            entry.terminalConfig,
          );
          const checked = validateTerminalStreamAllocation(allocated, {
            owner: config.owner,
            operationId: entry.operationId,
            workerIncarnation: allocated.workerIncarnation,
          });
          if (!checked.ok) throw checked.error;
          if (
            checked.value.geometry.cols !==
              entry.terminalConfig.terminal.cols ||
            checked.value.geometry.rows !== entry.terminalConfig.terminal.rows
          )
            throw {
              code: 'PROTOCOL_VIOLATION',
              phase: 'launch',
              message:
                'The terminal allocation changed the requested geometry.',
              retryable: false,
              certainty: 'uncertain',
            } satisfies OperationError;
          entry.terminalStreams = checked.value;
        } else if (
          entry.pipelineConfig !== null &&
          backend.allocatePipelineStreams !== undefined
        ) {
          const allocated = await backend.allocatePipelineStreams(
            claim,
            entry.pipelineConfig,
          );
          entry.pipelineStreams = allocated;
          streams = {
            workerIncarnation: allocated.workerIncarnation,
            stdin: allocated.exposed.stdin,
            stdout: allocated.exposed.stdout,
            stderr: allocated.exposed.stderr[0]!.stream,
            outputCredit: {
              stdout: allocated.outputCredit.stdout,
              stderr: allocated.outputCredit.stderr[0]!,
            },
          };
        } else streams = await backend.allocateStreams(claim, config);
      } finally {
        entry.allocationPending = false;
      }
      if (claim.revoked) {
        await this.releaseBootstrap(entry.operationId);
        this.failPreparation(entry, {
          code: 'SESSION_RESET',
          phase: 'admission',
          message: 'the launch claim was revoked before output preparation',
          retryable: false,
          certainty: 'proved',
        });
        return;
      }
      if (!this.checkLaunchContinuation(entry)) return;
      const terminalStreams = entry.terminalStreams;
      const workerIncarnation =
        terminalStreams?.workerIncarnation ?? streams!.workerIncarnation;
      const definitions: CapturePreparation[] =
        terminalStreams !== null
          ? [
              {
                origin: operationOrigin(
                  held.capture.owner,
                  request.requestId,
                  workerIncarnation,
                  entry.operationId,
                  'terminal',
                  terminalStreams.output,
                ),
                stream: terminalStreams.output,
                output: normalized.value.output,
                producerBufferedBytes:
                  terminalStreams.outputCredit.producerBufferedBytes,
                maxBatchBytes: terminalStreams.outputCredit.maxBatchBytes,
              },
            ]
          : [
              {
                origin: operationOrigin(
                  held.capture.owner,
                  request.requestId,
                  workerIncarnation,
                  entry.operationId,
                  'stdout',
                  streams!.stdout,
                ),
                stream: streams!.stdout,
                output: normalized.value.output,
                producerBufferedBytes:
                  streams!.outputCredit.stdout.producerBufferedBytes,
                maxBatchBytes: streams!.outputCredit.stdout.maxBatchBytes,
              },
              {
                origin: operationOrigin(
                  held.capture.owner,
                  request.requestId,
                  workerIncarnation,
                  entry.operationId,
                  'stderr',
                  streams!.stderr,
                ),
                stream: streams!.stderr,
                // Graph-level tees consume stdout. Stderr has its own capture and
                // must not open a second writer against the same destination.
                output: { ...normalized.value.output, tee: [] },
                producerBufferedBytes:
                  streams!.outputCredit.stderr.producerBufferedBytes,
                maxBatchBytes: streams!.outputCredit.stderr.maxBatchBytes,
              },
            ];
      if (entry.pipelineStreams !== null && entry.pipelinePlan !== null) {
        definitions.splice(1);
        for (const item of entry.pipelineStreams.exposed.stderr) {
          const credit =
            entry.pipelineStreams.outputCredit.stderr[item.stageIndex]!;
          definitions.push({
            origin: operationOrigin(
              held.capture.owner,
              request.requestId,
              workerIncarnation,
              entry.operationId,
              'stderr',
              item.stream,
            ),
            stream: item.stream,
            output: entry.pipelinePlan.stages[item.stageIndex]!.stderr,
            producerBufferedBytes: credit.producerBufferedBytes,
            maxBatchBytes: credit.maxBatchBytes,
          });
        }
      }
      const prepared = this.services.output.prepare(
        definitions,
        terminalStreams !== null
          ? {
              internalBuffers: {
                perBufferBytes: [
                  entry.limits.bytes.queuedPerStream,
                  Math.min(
                    entry.limits.bytes.ioWriteMaxBytes,
                    entry.limits.bytes.dataChunk,
                    DATA_FRAME_MAX,
                  ),
                  1,
                ],
              },
            }
          : entry.pipelinePlan?.completion === 'consumer'
            ? {
                internalBuffers: {
                  perBufferBytes: Array.from(
                    { length: entry.pipelinePlan.stages.length - 1 },
                    () =>
                      Math.min(
                        entry.limits.bytes.dataChunk,
                        entry.limits.bytes.queuedPerStream,
                      ),
                  ),
                },
              }
            : undefined,
      );
      if (!prepared.ok) {
        await this.releaseBootstrap(entry.operationId);
        this.failPreparation(entry, prepared.error);
        return;
      }

      entry.normalized = normalized.value;
      entry.resolvedProgram = resolved.path;
      entry.streams = streams;
      entry.workerIncarnation = workerIncarnation;
      entry.reservation = prepared.value;
      entry.captures = prepared.value.captures.map((capture, index) => ({
        name:
          terminalStreams !== null
            ? 'terminal'
            : index === 0
              ? 'stdout'
              : 'stderr',
        capture,
        ...(entry.pipelinePlan === null
          ? {}
          : {
              stageIndex:
                index === 0 ? entry.pipelinePlan.stages.length - 1 : index - 1,
            }),
      }));
      entry.writeLedger =
        terminalStreams !== null
          ? normalized.value.stdin === 'pipe'
            ? new WriteLedger(held.capture.limits, held.capture.owner)
            : null
          : streams!.stdin === null
            ? null
            : new WriteLedger(
                held.capture.limits,
                held.capture.owner,
                streams!.stdinSeed ?? 0,
              );
      for (const item of entry.captures) {
        entry.unsubscribers.push(
          item.capture.subscribe((snapshot) => {
            entry.heartbeatAt = new Date().toISOString();
            if (snapshot.failure !== null) {
              this.onFailure(entry, snapshot.failure);
            }
            this.publish(entry);
            // After the exit, a sink that was blocked is the only thing that can
            // still gate finalization. Its drain (a snapshot change) re-runs the
            // success decision, so a released sink completes the operation
            // without a polling loop.
            if (entry.exit !== null && entry.terminal === null) {
              this.scheduleAdvance(entry);
            }
          }),
        );
      }
      entry.prepublished = true;
      this.publish(entry);
      entry.lifecycle = this.startLifecycle(entry, config);
      await entry.lifecycle;
    } catch (error) {
      this.failPreparation(entry, asOperationError(error, 'launch'));
    } finally {
      entry.prepDone = true;
      if (
        entry.prepError !== null &&
        (!entry.submitted || entry.admissionRejection !== null)
      )
        await this.settleUnsubmitted(entry);
      entry.prepared.resolve();
    }
  }

  /** Every awaited preparation step must re-observe the same launch intent. */
  private checkLaunchContinuation(entry: OperationEntry): boolean {
    if (entry.prepError !== null) return false;
    let error: OperationError | null = null;
    if (
      entry.cancelRequested ||
      this.closing ||
      entry.disposed ||
      entry.lease?.signal.aborted ||
      entry.claim?.revoked
    ) {
      error = {
        code: 'OPERATION_TERMINAL',
        phase: 'launch',
        message: 'The operation was closed before the next launch step.',
        retryable: false,
        certainty: 'proved',
      };
    } else if (
      this.services.backend !== null &&
      this.services.backend.clock().nowMs() >=
        this.effectiveDeadline(entry).deadlineNativeMs
    ) {
      this.notePreparationDeadline(entry);
      error = {
        code: 'DEADLINE_EXPIRED',
        phase: 'launch',
        message: 'The operation deadline expired before the next launch step.',
        retryable: false,
        certainty: 'proved',
      };
    }
    if (error === null) return true;
    this.failPreparation(entry, error);
    return false;
  }

  private failPreparation(entry: OperationEntry, error: OperationError): void {
    error = this.withEntryFacts(entry, error);
    this.noteNativeCleanupIntent(entry.nativeObservation);
    this.clearPreparationDeadline(entry);
    if (error.code === 'DEADLINE_EXPIRED') this.notePreparationDeadline(entry);
    // A bounded resolver observation can expire before the operation deadline.
    // Preserve that launch failure instead of inventing an operation timeout.
    const operationExpired =
      error.code === 'DEADLINE_EXPIRED' &&
      (entry.deadlineObservedAt !== null ||
        (this.services.backend?.clock().nowMs() ?? -Infinity) >=
          this.effectiveDeadline(entry).deadlineNativeMs);
    entry.prepError = error;
    entry.admissionError ??= error;
    this.recordFailure(entry, error);
    if (
      (entry.submitted && entry.admissionRejection === null) ||
      entry.nativeDispatched
    ) {
      if (operationExpired)
        this.latch(entry, 'timed_out', this.deadlineCause(entry));
      else this.latch(entry, 'failed', { kind: 'launch-failure', error });
      return;
    }
    entry.state = 'draining';
    entry.terminal ??= entry.cancelRequested
      ? {
          terminal: 'cancelled',
          cause: {
            kind: 'cancelled',
            requestedAt: entry.cancelRequestedAt ?? new Date().toISOString(),
          },
          at: this.services.admission.retryTimestamp(),
        }
      : operationExpired
        ? {
            terminal: 'timed_out',
            cause: this.deadlineCause(entry),
            at: this.services.admission.retryTimestamp(),
          }
        : {
            terminal: 'failed',
            cause: { kind: 'launch-failure', error },
            at: this.services.admission.retryTimestamp(),
          };
    // A definite unsubmitted failure has no durable transition to commit.
    // Its resources still require proof before local retirement.
    entry.terminalCommitted = true;
    entry.pinnedUnresolvable = false;
    this.publish(entry);
    this.scheduleAdvance(entry);
  }

  private async settleUnsubmitted(entry: OperationEntry): Promise<void> {
    if (
      !entry.prepDone ||
      (entry.submitted && entry.admissionRejection === null) ||
      entry.nativeDispatched ||
      entry.prepError === null ||
      entry.finalized ||
      entry.resolveStarted ||
      entry.disposed
    )
      return;
    entry.resolveStarted = true;
    try {
      // A provisional native owner can survive a refused launch. Its creation
      // barrier and exact release must settle before refunding any shared hold.
      if (entry.claim !== null) {
        if (this.bootstrapClaims.has(entry.operationId))
          await this.releaseBootstrapOwner(entry.operationId);
        if (
          this.bootstrapClaims.has(entry.operationId) ||
          !entry.cleanup.complete ||
          entry.cleanup.certainty !== 'proved' ||
          entry.cleanup.pending.length > 0
        )
          return;
        entry.claim = null;
      } else
        this.mergeCleanup(entry, {
          scope: null,
          complete: true,
          certainty: 'proved',
          pending: [],
        });
      // Preparation has settled and either the exact claim proved release or
      // no claim was ever created. This is distinct from host sink settlement.
      entry.nativeObservation.proved = true;
      if (!entry.submitted && entry.lease !== null) {
        entry.lease.rollbackUnsubmitted();
        entry.lease = null;
      }
      if (entry.reservation !== null) {
        const rolled =
          entry.admissionRejection === null
            ? entry.reservation.rollbackUnsubmitted()
            : entry.reservation.settleAdmission(entry.admissionRejection);
        if (!rolled.ok) {
          this.recordFailure(entry, rolled.error);
          return;
        }
        entry.reservation = null;
      }
      if (entry.shellStorage !== null && !entry.shellClean) {
        const rolled = entry.shellStorage.rollbackUnsubmitted();
        if (!rolled.ok) {
          this.recordFailure(entry, rolled.error);
          return;
        }
        entry.shellClean = true;
      }
      entry.sinksClosed = true;
      // A definite prelaunch refusal â€” admission or preparation â€” must be
      // recorded durably even when the caller already returned a queued
      // handle: the retained-run replay and io_lookup both read the resolved
      // row. Cancellation, deadline and uncertain-dispatch outcomes are not
      // definite refusals and keep their existing recording.
      const preLaunchRefusal =
        entry.admissionRejection !== null
          ? entry.admissionRejection.error
          : entry.terminal?.cause?.kind === 'launch-failure' &&
              entry.prepError !== null &&
              entry.prepError.code !== 'DEADLINE_EXPIRED' &&
              entry.prepError.certainty !== 'uncertain'
            ? entry.prepError
            : null;
      if (preLaunchRefusal !== null)
        await this.recordPreLaunchRefusal(entry, preLaunchRefusal);
      entry.finalized = true;
      this.detachCell(entry);
      this.observeCleanupTiming(entry);
      entry.retireAt =
        this.services.admission.retryTimestamp() +
        entry.limits.records.completedRetentionMs;
      this.publish(entry);
      if (this.closing) this.forget(entry);
    } catch (error) {
      this.recordFailure(entry, asOperationError(error, 'cleanup'));
    } finally {
      entry.resolveStarted = false;
      if (!entry.finalized) this.scheduleAdvance(entry);
    }
  }

  private ownerFrom(descriptor: SessionDescriptor): Owner {
    return {
      hostId: descriptor.hostId,
      brokerInstance: descriptor.brokerInstance,
      sessionId: descriptor.sessionId,
      generation: descriptor.generation,
    };
  }

  private async resolveBeforeLaunch(
    entry: OperationEntry,
    input: {
      program: string;
      cwd: string;
      env: Readonly<Record<string, string>>;
    },
  ): ReturnType<typeof resolveExecutable> {
    const remaining = Math.min(
      3000,
      Math.max(
        0,
        this.effectiveDeadline(entry).deadlineNativeMs -
          nativeMs(this.services.backend),
      ),
    );
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      return await Promise.race([
        resolveExecutable(input),
        new Promise<Awaited<ReturnType<typeof resolveExecutable>>>(
          (resolve) => {
            timer = setTimeout(
              () =>
                resolve({
                  path: null,
                  error: {
                    code: 'DEADLINE_EXPIRED',
                    phase: 'launch',
                    message:
                      'Executable resolution exceeded its observation deadline.',
                    retryable: true,
                    certainty: 'uncertain',
                  },
                }),
              remaining,
            );
          },
        ),
      ]);
    } finally {
      if (timer !== undefined) clearTimeout(timer);
    }
  }

  private async observePendingRun(
    entry: OperationEntry,
    session: string,
  ): Promise<Outcome<RunResult>> {
    if (entry.provisionalWrite === null) {
      const status = this.statusOf(entry, entry.state);
      return {
        ok: true,
        value: { operation: projectOperationRef(status), status },
      };
    }
    // The durability barrier is independent of the caller's optional wait for
    // execution. All duplicates observe the original journal write.
    const published =
      entry.provisional !== null
        ? { ok: true as const, record: entry.provisional }
        : await Promise.race([
            entry.provisionalWrite,
            sleepUntil(
              performance.now() + entry.limits.operations.runWaitMaxMs,
            ).then(() => null),
          ]);
    if (this.closing) return this.closingFailure();
    const current = this.currentHandle(session);
    if (!current.ok) return { ok: false, error: current.error };
    const ownerFailure = this.retainedOwnerFailure(entry.owner, current.result);
    if (ownerFailure !== null) return ownerFailure;
    if (published === null)
      return brokerFailure(
        'DEADLINE_EXPIRED',
        'admission',
        'The original operation admission was not published within the wait limit.',
        { certainty: 'uncertain', nextStep: 'Recover it with io_lookup.' },
      );
    if (!published.ok) return { ok: false, error: published.error };
    return this.retainedRun(published.record, current.result);
  }

  private retainedRun(
    record: AdmissionRecord,
    owner: Owner,
  ): Outcome<RunResult> {
    if (
      record.kind !== 'operation' ||
      record.lookup.lookupKind !== 'operation'
    ) {
      return brokerFailure(
        'REQUEST_CONFLICT',
        'admission',
        'the request ID belongs to another retained resource',
      );
    }
    const ownerFailure = this.retainedOwnerFailure(record.owner, owner);
    if (ownerFailure !== null) return ownerFailure;
    if (record.refusal !== undefined) {
      // A start refused before launch is a durable outcome, not an operation:
      // replaying it reports that refusal, never a phantom handle and never a
      // loss.
      return { ok: false, error: structuredClone(record.refusal) };
    }
    const status = this.lookupLiveOperation(record);
    if (status !== null) {
      // The live owner can already have settled an exact refusal while the
      // journal still publishes its provisional row.
      const refusal =
        record.provisional === true
          ? this.entries.get(status.operationId)?.preLaunchRefusal
          : undefined;
      if (refusal != null) {
        return { ok: false, error: structuredClone(refusal) };
      }
      return {
        ok: true,
        value: { operation: projectOperationRef(status), status },
      };
    }
    if (record.phase === 'terminal' || record.phase === 'lost') {
      const status = withCurrentOwnerExpiry(
        record.lookup.operation,
        this.services.registry,
      );
      return {
        ok: true,
        value: { operation: projectOperationRef(status), status },
      };
    }
    // A same-owner snapshot may trail a journal write. Retry against the
    // settled row instead of starting the request again.
    return this.admissionSettling();
  }

  private admissionSettling(): Outcome<never> {
    return brokerFailure(
      'INTERNAL',
      'admission',
      'the operation admission is still settling',
      {
        retryable: true,
        certainty: 'uncertain',
        nextStep: 'retry after the admission settles',
      },
    );
  }

  private startLifecycle(
    entry: OperationEntry,
    config: CapturedProcessConfig,
  ): Promise<void> {
    const task = (async () => {
      try {
        if (!this.checkLaunchContinuation(entry)) return;
        entry.submitted = true;
        const lease = entry.lease;
        const reservation = entry.reservation;
        if (lease === null || reservation === null || entry.claim === null) {
          return;
        }
        const admitted = await lease.admit({
          canonicalHash: entry.canonicalHash,
          workerIncarnation: entry.workerIncarnation,
          lookup: operationLookup(this.statusOf(entry, 'queued')),
        });
        if (admitted.kind === 'rejected') {
          // The lease has proved rejection and released its admission hold.
          // Local output/storage and native ownership still require settlement;
          // a submitted lease is never rolled back.
          entry.admissionRejection = admitted;
          this.failPreparation(entry, admitted.error);
          return;
        }
        if (admitted.kind === 'retained') {
          if (entry.shellStorage?.rollbackUnsubmitted().ok)
            entry.shellClean = true;
          // A concurrent identical request won. Never dispatch or launch.
          entry.retainedRecord = admitted.record;
          reservation.settleAdmission(admitted);
          await this.releaseBootstrap(entry.operationId);
          return;
        }
        if (admitted.kind === 'uncertain') {
          // Retain every owner; the reservation becomes uncertain even with no
          // record and submitted work is never rolled back.
          entry.admissionError = admitted.error;
          entry.settledRecord = admitted.record;
          reservation.settleAdmission(admitted);
          if (admitted.record !== null) {
            this.noteRecordVersion(entry, admitted.record.version);
          }
          this.recordFailure(entry, admitted.error);
          this.latch(entry, 'lost', { kind: 'lost', reason: 'unknown' });
          return;
        }
        this.noteRecordVersion(entry, admitted.record.version);
        entry.settledRecord = admitted.record;
        this.pendingByRequest.delete(entry.requestId);
        const settled = reservation.settleAdmission(admitted);
        if (!settled.ok) {
          entry.admissionError = settled.error;
          this.recordFailure(entry, settled.error);
          this.latch(entry, 'lost', { kind: 'lost', reason: 'unknown' });
          return;
        }
        if (entry.cancelRequested || this.closing) {
          this.latch(entry, 'cancelled', {
            kind: 'cancelled',
            requestedAt: entry.cancelRequestedAt ?? new Date().toISOString(),
          });
          return;
        }
        if (!this.checkLaunchContinuation(entry)) return;
        const dispatched = await lease.dispatch(
          operationLookup(this.statusOf(entry, 'starting')),
        );
        if (dispatched.kind !== 'committed') {
          entry.admissionError = dispatched.error;
          this.recordFailure(entry, dispatched.error);
          this.latch(entry, 'lost', { kind: 'lost', reason: 'unknown' });
          return;
        }
        this.noteRecordVersion(entry, dispatched.record.version);
        if (!this.checkLaunchContinuation(entry)) return;
        const opened = await reservation.openSinks(
          dispatched,
          entry.claim.signal,
        );
        if (!opened.ok) {
          entry.admissionError = opened.error;
          this.recordFailure(entry, opened.error);
          this.latch(entry, 'failed', {
            kind: 'launch-failure',
            error: opened.error,
          });
          return;
        }
        if (entry.shell !== null && entry.shellStorage !== null) {
          entry.shellPreparing = true;
          try {
            const stored = await entry.shellStorage.prepare();
            if (!stored.ok) throw stored.error;
            lease.assertLaunchable();
            if (!this.checkLaunchContinuation(entry)) return;
            if (entry.cancelRequested || entry.claim.revoked || this.closing)
              throw {
                code: 'OPERATION_TERMINAL',
                phase: 'launch',
                message:
                  'The shell was cancelled before script materialization.',
                retryable: false,
                certainty: 'proved',
              };
            const materialized = await entry.shell.plan.materialize();
            if (!materialized.ok) throw materialized.error;
          } finally {
            entry.shellPreparing = false;
            if (entry.terminal !== null) this.scheduleAdvance(entry);
          }
        }
        lease.assertLaunchable();
        if (!this.checkLaunchContinuation(entry)) return;
        if (entry.claim.revoked || entry.claim.signal.aborted) {
          lease.releaseAdmission();
          const revoked = asOperationError(entry.claim.signal.reason, 'launch');
          entry.admissionError = revoked;
          this.latch(entry, 'failed', {
            kind: 'launch-failure',
            error: revoked,
          });
          return;
        }

        entry.state = 'starting';
        this.publish(entry);
        const backend = this.services.backend;
        if (backend === null) {
          const missing = brokerFailure(
            'BACKEND_UNAVAILABLE',
            'launch',
            'no managed backend is connected',
          ).error;
          entry.admissionError = missing;
          this.latch(entry, 'failed', {
            kind: 'launch-failure',
            error: missing,
          });
          return;
        }
        entry.nativeDispatched = true;
        this.clearPreparationDeadline(entry);
        const common = {
          claim: entry.claim,
          input: inputCreditContract(entry.limits),
          deadlineNativeMs: entry.nativeDeadlineMs,
          onInputProgress: (
            facts: Parameters<
              NonNullable<PipelineSpawnInput['onInputProgress']>
            >[0],
          ) => {
            const failure = entry.writeLedger?.observeProgress(
              facts.writtenBytes,
              facts.discardedBytes,
            );
            if (failure) this.onFailure(entry, failure);
            else this.publish(entry);
          },
          onExit: (fact: ProcessExitFact) => this.onExit(entry, fact),
          onDeadline: (atNativeMs: number) =>
            this.onDeadline(entry, atNativeMs),
          onCleanup: (facts: CleanupFacts) => this.onCleanup(entry, facts),
          onFailure: (error: OperationError) => this.onFailure(entry, error),
        };
        const launch = this.measureLaunchCall(entry, () =>
          entry.terminalConfig !== null &&
          entry.terminalStreams !== null &&
          backend.spawnTerminal !== undefined
            ? backend.spawnTerminal({
                ...common,
                config: entry.terminalConfig,
                streams: entry.terminalStreams,
                onOutput: (number, batch) =>
                  this.onOutput(entry, number, batch),
                onProducerEnd: (number, end) =>
                  this.onProducerEnd(entry, number, end),
                onTerminalSnapshot: (snapshot) =>
                  this.onTerminalSnapshot(entry, snapshot),
              })
            : entry.pipelineConfig !== null &&
                entry.pipelineStreams !== null &&
                backend.spawnPipeline !== undefined
              ? backend.spawnPipeline({
                  ...common,
                  onDeadline: (fact) => this.onPipelineDeadline(entry, fact),
                  config: entry.pipelineConfig,
                  streams: entry.pipelineStreams,
                  onOutput: (number, batch) =>
                    this.onOutput(entry, number, batch),
                  onProducerEnd: (number, end) =>
                    this.onProducerEnd(entry, number, end),
                  onStageExit: (fact) => this.onStageExit(entry, fact),
                  ...(entry.pipelineConsumer === null
                    ? {}
                    : {
                        onConsumerFact: (fact: PipelineConsumerFact) =>
                          this.onConsumerFact(entry, fact),
                        onConsumerControlLost: (reason: OperationError) =>
                          this.settlePipelineRetirementEvidence(
                            entry,
                            reason.code,
                            'Native pipeline control closed before reporting the retirement stop outcome.',
                          ),
                      }),
                  onStageLaunch: (fact) => {
                    entry.stageLaunches.set(fact.stageIndex, fact);
                    this.publish(entry);
                  },
                })
              : backend.spawn({
                  ...common,
                  config,
                  streams: entry.streams as ProcessStreamAllocation,
                  onOutput: (direction, batch) =>
                    this.onOutput(entry, direction, batch),
                  onProducerEnd: (direction, end) =>
                    this.onProducerEnd(entry, direction, end),
                }),
        );
        this.bootstrapClaims.delete(entry.operationId);
        launch.then(
          () => this.onLaunched(entry),
          (error: unknown) =>
            this.onFailure(entry, asOperationError(error, 'launch')),
        );
      } catch (error) {
        const mapped = asOperationError(error, 'launch');
        entry.admissionError = entry.admissionError ?? mapped;
        this.recordFailure(entry, mapped);
        this.latch(entry, 'failed', { kind: 'launch-failure', error: mapped });
      } finally {
        entry.admissionSettled.resolve();
      }
    })();
    return task.catch(() => undefined);
  }

  // ---- tool operations -------------------------------------------------

  async wait(input: {
    session: string;
    operation: string;
    afterVersion?: number;
    maxWaitMs?: number;
    cursor?: ByteCursor;
    render?: RenderMode;
    outputBudget?: RunRequest['outputBudget'];
  }): Promise<Outcome<WaitResult>> {
    const copy = this.services.copy ?? null;
    if (copy !== null && !this.entries.has(input.operation)) {
      const copyStatus = copy.status(input.operation);
      if (copyStatus !== null) {
        const result = await copy.wait({
          session: input.session,
          operation: input.operation,
          ...(input.afterVersion === undefined
            ? {}
            : { afterVersion: input.afterVersion }),
          ...(input.maxWaitMs === undefined
            ? {}
            : { timeoutMs: input.maxWaitMs }),
        });
        return result.ok
          ? { ok: true, value: result.value }
          : { ok: false, error: result.error };
      }
    }
    const located = this.locate(input.session, input.operation);
    if (!located.ok) {
      return located;
    }
    const entry = located.value;
    const limit = Math.min(
      input.maxWaitMs ?? entry.limits.operations.runWaitMaxMs,
      entry.limits.operations.runWaitMaxMs,
    );
    const deadline = performance.now() + limit;
    const startVersion = input.afterVersion ?? entry.version;
    const bytesBeyondCursor = (): boolean =>
      input.cursor === undefined
        ? false
        : entry.captures.some(
            (item) =>
              item.capture.snapshot().status.counters.accepted >
              (entry.pipelinePlan === null
                ? (input.cursor?.[item.name] ?? 0)
                : (input.cursor?.streams?.[
                    String(item.capture.stream.streamNumber)
                  ] ?? 0)),
          );
    // Bytes already beyond the caller's cursor are a change that has already
    // happened: the wait must return them at once. Burning the long-poll
    // budget first would both add the full latency to every catch-up poll and
    // leave no time to include the preview in the reply.
    const bytesAlreadyNew = bytesBeyondCursor();
    const moved =
      entry.version > startVersion
        ? true
        : entry.terminal !== null && input.afterVersion === undefined
          ? false
          : bytesAlreadyNew
            ? false
            : await this.waitForChange(entry, deadline - performance.now());
    const hasNewBytes = bytesAlreadyNew || bytesBeyondCursor();
    const changed = moved || hasNewBytes;
    const status = this.statusOf(entry, entry.state);
    const output = changed
      ? await this.outputWithin(
          entry,
          input.render,
          deadline - performance.now(),
          input.outputBudget?.({
            status,
            cursor: this.cursorOf(entry),
            changed,
          }),
          input.cursor,
        )
      : {};
    return {
      ok: true,
      value: { status, ...output, cursor: this.cursorOf(entry), changed },
    };
  }

  /** Refresh only a request that admission has already identified. */
  lookupLiveOperation(record: AdmissionRecord | null): OperationStatus | null {
    if (
      record === null ||
      record.lookup.lookupKind !== 'operation' ||
      record.phase === 'lost' ||
      record.refusal !== undefined
    )
      return null;

    const saved = record.lookup.operation;
    const entry = this.entries.get(saved.operationId);
    if (
      entry === undefined ||
      entry.disposed ||
      entry.requestId !== record.requestId ||
      this.retainedOwnerFailure(record.owner, entry.owner) !== null ||
      entry.owner.hostId !== saved.owner.hostId ||
      entry.owner.brokerInstance !== saved.owner.brokerInstance ||
      entry.owner.sessionId !== saved.owner.sessionId ||
      entry.owner.generation !== saved.owner.generation
    )
      return null;

    const live = this.statusOf(entry, entry.state);
    return live.version >= saved.version ? live : null;
  }

  status(input: {
    session: string;
    operation: string;
  }): Outcome<OperationStatus> {
    const copy = this.services.copy ?? null;
    if (copy !== null && !this.entries.has(input.operation)) {
      const copyStatus = copy.status(input.operation);
      if (copyStatus !== null) {
        const descriptor = this.services.registry.describe(input.session);
        if (
          descriptor !== null &&
          copyStatus.owner.sessionId === descriptor.sessionId &&
          copyStatus.owner.generation === descriptor.generation
        ) {
          return { ok: true, value: copyStatus };
        }
      }
    }
    const located = this.locate(input.session, input.operation);
    if (!located.ok) {
      return located;
    }
    return {
      ok: true,
      value: this.statusOf(located.value, located.value.state),
    };
  }

  /** Standalone endpoint creation for the host bridge; never a process launch. */
  async endpointCreate(
    input: EndpointCreateInput,
  ): Promise<Outcome<EndpointDescriptor>> {
    const endpoints = this.services.endpoints ?? null;
    if (endpoints === null) {
      return brokerFailure(
        'ENDPOINT_UNSUPPORTED',
        'admission',
        'standalone endpoints are not wired in this host',
        { capability: 'io.file.source', certainty: 'proved' },
      );
    }
    const created = await endpoints.create(input);
    return created.ok
      ? { ok: true, value: created.result }
      : { ok: false, error: created.error };
  }

  /** Close commits a sink; cancel keeps the partial user file. */
  async endpointClose(input: {
    session: string;
    endpointId: string;
    drainDeadlineMs?: number;
    cancel?: boolean;
  }): Promise<Outcome<EndpointCloseResult>> {
    const endpoints = this.services.endpoints ?? null;
    if (endpoints === null) {
      return brokerFailure(
        'ENDPOINT_UNSUPPORTED',
        'admission',
        'standalone endpoints are not wired in this host',
        { capability: 'io.file.source', certainty: 'proved' },
      );
    }
    const closed = await endpoints.close({
      session: input.session,
      endpointId: input.endpointId,
      disposition: input.cancel === true ? 'discarded' : 'drained',
      ...(input.drainDeadlineMs === undefined
        ? {}
        : { drainDeadlineMs: input.drainDeadlineMs }),
    });
    return closed.ok
      ? { ok: true, value: closed.result }
      : { ok: false, error: closed.error };
  }

  /** Bounded readiness read for a created endpoint; root facade polls this. */
  endpointStatus(input: {
    session: string;
    endpointId?: string;
    requestId?: RequestId;
  }): Outcome<EndpointDescriptor> {
    const pipe = this.services.pipes
      ?.list(input.session)
      .find(
        (item) =>
          (input.endpointId !== undefined &&
            item.endpointId === input.endpointId) ||
          (input.requestId !== undefined && item.requestId === input.requestId),
      );
    if (pipe !== undefined) return { ok: true, value: pipe };
    const endpoints = this.services.endpoints ?? null;
    if (endpoints === null) {
      return brokerFailure(
        'ENDPOINT_UNSUPPORTED',
        'lookup',
        'standalone endpoints are not wired in this host',
        { capability: 'io.file.source', certainty: 'proved' },
      );
    }
    const status = endpoints.status(input);
    return status.ok
      ? { ok: true, value: status.result }
      : { ok: false, error: status.error };
  }

  /** Retained endpoint lookup for a lost creation reply; no execution. */
  endpointLookup(requestId: RequestId): EndpointDescriptor | null {
    return (
      this.services.endpoints?.lookup(requestId) ??
      this.services.pipes?.lookup(requestId) ??
      null
    );
  }

  list(input: { session: string; cursor?: string }): Outcome<ListResult> {
    const current = this.currentHandle(input.session);
    if (!current.ok) return { ok: false, error: current.error };
    const descriptor = current.result;
    this.expireRetained();
    const copy = this.services.copy ?? null;
    const operations = [
      ...[...this.entries.values()]
        .filter(
          (entry) =>
            !entry.disposed &&
            entry.owner.hostId === descriptor.hostId &&
            entry.owner.brokerInstance === descriptor.brokerInstance &&
            entry.owner.sessionId === descriptor.sessionId &&
            entry.owner.generation === descriptor.generation,
        )
        .map((entry) => this.statusOf(entry, entry.state)),
      ...(copy === null ? [] : copy.list(input.session)),
    ].sort((left, right) => left.operationId.localeCompare(right.operationId));
    return {
      ok: true,
      value: pageInventory({
        operations,
        endpoints: [
          ...(this.services.endpoints?.list(input.session) ?? []),
          ...(this.services.pipes?.list(input.session) ?? []),
        ],
        ...(input.cursor === undefined ? {} : { cursor: input.cursor }),
        pageMax: descriptor.limits.records.paginationMax,
      }),
    };
  }

  async read(input: {
    session: string;
    selector: StreamSelector;
    cursor: ExactU64;
    maxBytes: number;
    decoder: 'utf-8' | 'utf-8-lossy' | 'utf-16le' | 'system-codepage' | 'bytes';
    gapCursor?: string;
    render?: RenderMode;
  }): Promise<Outcome<ReadToolResult>> {
    const endpointId = selectorEndpoint(input.selector);
    if (endpointId !== null) {
      const pipe = this.services.pipes
        ?.list(input.session)
        .some((item) => item.endpointId === endpointId);
      const endpoints = pipe
        ? this.services.pipes!
        : (this.services.endpoints ?? null);
      if (endpoints === null) {
        return brokerFailure(
          'ENDPOINT_UNSUPPORTED',
          'read',
          'standalone endpoints are not wired in this host',
          { capability: 'io.file.source' },
        );
      }
      const result = await endpoints.read({
        session: input.session,
        endpointId,
        streamNumber: input.selector.streamNumber,
        direction: input.selector.direction,
        cursor: input.cursor,
        maxBytes: input.maxBytes,
        decoder: input.decoder,
        ...(input.gapCursor === undefined
          ? {}
          : { gapCursor: input.gapCursor }),
        ...(input.render === undefined ? {} : { render: input.render }),
      });
      if (!result.ok) return { ok: false, error: result.error };
      return { ok: true, value: result.result as ReadToolResult };
    }
    if (input.selector.direction !== 'out') {
      return brokerFailure(
        'STREAM_OFFSET_MISMATCH',
        'read',
        'retained reads address a readable direction only',
      );
    }
    const current = this.currentHandle(input.session);
    if (!current.ok) return { ok: false, error: current.error };
    // The captured owner is provenance: it authorizes nothing, and it does
    // not withhold a retained record behind a reset (api.md:730).
    const stream = this.resolveReadableStream(current.result, input.selector);
    if (!stream.ok) {
      return stream;
    }
    const request: OutputReadRequest = {
      stream: stream.value,
      cursor: input.cursor,
      maxBytes: input.maxBytes,
      decoder: input.decoder,
      ...(input.gapCursor === undefined ? {} : { gapCursor: input.gapCursor }),
      ...(input.render === undefined ? {} : { render: input.render }),
    };
    const result = await this.services.output.read(request);
    if (!result.ok) {
      return result;
    }
    const entry =
      stream.value.operationId === null
        ? undefined
        : this.entries.get(stream.value.operationId);
    const artifact = entry?.captures
      .find((item) => sameStream(item.capture.stream, stream.value))
      ?.capture.snapshot().status.artifact;
    return {
      ok: true,
      value: {
        data: result.value.data,
        encoding: result.value.encoding,
        cursor: result.value.cursor,
        gaps: result.value.gaps,
        retained: true,
        truncated: result.value.truncated,
        ...(artifact === null || artifact === undefined ? {} : { artifact }),
        render: result.value.render,
        renderedText: result.value.renderedText,
        timingCoverage: result.value.timingCoverage,
      },
    };
  }

  async write(input: {
    session: string;
    selector: StreamSelector;
    writeId: string;
    offset: ExactU64;
    bytes: Uint8Array;
  }): Promise<Outcome<WriteToolResult>> {
    const endpointId = selectorEndpoint(input.selector);
    if (endpointId !== null) {
      const pipe = this.services.pipes
        ?.list(input.session)
        .some((item) => item.endpointId === endpointId);
      const endpoints = pipe
        ? this.services.pipes!
        : (this.services.endpoints ?? null);
      if (endpoints === null) {
        return brokerFailure(
          'ENDPOINT_UNSUPPORTED',
          'write',
          'standalone endpoints are not wired in this host',
          { capability: 'io.file.sink' },
        );
      }
      const result = await endpoints.write({
        session: input.session,
        endpointId,
        streamNumber: input.selector.streamNumber,
        direction: input.selector.direction,
        writeId: input.writeId,
        offset: input.offset,
        bytes: input.bytes,
      });
      if (!result.ok) return { ok: false, error: result.error };
      return { ok: true, value: result.result as WriteToolResult };
    }
    if (input.selector.direction !== 'in') {
      return brokerFailure(
        'STREAM_OFFSET_MISMATCH',
        'write',
        'writes address an input direction only',
      );
    }
    const operationId = selectorOperation(input.selector);
    if (operationId === null) {
      return brokerFailure(
        'ENDPOINT_UNSUPPORTED',
        'write',
        'standalone endpoints are not implemented in this path',
        { capability: 'io.pipe.local-duplex' },
      );
    }
    const located = this.locate(input.session, operationId);
    if (!located.ok) {
      return located;
    }
    const entry = located.value;
    const lane = this.terminalLaneRejection(entry, input.selector);
    if (lane !== null) return { ok: false, error: lane };
    if (entry.terminal !== null || entry.finalized) {
      return brokerFailure(
        'OPERATION_TERMINAL',
        'write',
        'the operation is terminal',
        {
          nextStep:
            'Read the retained output with io_read, or inspect the operation with io_status and io_lookup.',
        },
      );
    }
    if (
      input.bytes.byteLength === 0 ||
      input.bytes.byteLength > entry.limits.bytes.ioWriteMaxBytes
    ) {
      return brokerFailure(
        'ARGUMENT_INVALID',
        'write',
        'a write must be non-empty and within the write byte ceiling',
        { dimension: 'bytes.ioWriteMaxBytes' },
      );
    }
    const stdin = entry.terminalStreams?.input ?? entry.streams?.stdin ?? null;
    if (entry.terminalStreams !== null && entry.normalized?.stdin !== 'pipe')
      return brokerFailure(
        'STREAM_CLOSED',
        'write',
        'The terminal input is not a caller-owned pipe writer.',
      );
    if (stdin === null || entry.writeLedger === null || entry.claim === null) {
      return brokerFailure(
        'STREAM_UNBOUND',
        'write',
        'the operation is not launched yet or has no pipe stdin',
      );
    }
    if (stdin.streamNumber !== input.selector.streamNumber) {
      return brokerFailure(
        'STREAM_UNBOUND',
        'write',
        "the stream is not this operation's stdin",
      );
    }
    const begun = entry.writeLedger.begin({
      writeId: input.writeId,
      offset: input.offset,
      bytes: input.bytes,
    });
    if (begun.kind === 'rejected') {
      return { ok: false, error: begun.error };
    }
    if (begun.kind === 'replay') {
      return {
        ok: true,
        value: {
          acceptedBytes: begun.acknowledgement.acceptedBytes,
          nextOffset: begun.acknowledgement.nextOffset,
          replayed: true,
          counters: entry.writeLedger.counters(),
          deadlineAt: this.writeDeadlineAt(entry),
        },
      };
    }
    const diagnosticBefore = entry.diagnosticOccurrences.at(-1);
    const backend = this.services.backend;
    if (backend === null) {
      const unavailable = brokerFailure(
        'BACKEND_UNAVAILABLE',
        'write',
        'no managed backend is connected',
      ).error;
      entry.writeLedger.uncertain(input.writeId, unavailable);
      this.observeControlFailure(entry, unavailable, diagnosticBefore);
      return { ok: false, error: unavailable };
    }
    const nativeDeadline = Math.min(
      entry.nativeDeadlineMs,
      backend.clock().nowMs() + entry.limits.operations.writeDeadlineDefaultMs,
    );
    let outcome: WriteOutcome;
    if (entry.terminalStreams !== null) entry.terminalInputWrite = 'pending';
    try {
      outcome = await backend.write({
        claim: entry.claim,
        stream: stdin,
        offset: input.offset,
        bytes: input.bytes,
        deadlineNativeMs: nativeDeadline,
      });
    } catch (error) {
      const mapped = asOperationError(error, 'write');
      entry.writeLedger.uncertain(input.writeId, mapped);
      if (entry.terminalStreams !== null)
        entry.terminalInputWrite = { ...mapped, certainty: 'uncertain' };
      this.observeControlFailure(entry, mapped, diagnosticBefore);
      return { ok: false, error: mapped };
    }
    if (outcome.kind === 'rejected') {
      const rejection = entry.writeLedger.reject(input.writeId, outcome);
      this.publish(entry);
      if (rejection.kind === 'rejected') {
        entry.writeLedger.uncertain(input.writeId, rejection.error);
      }
      if (entry.terminalStreams !== null)
        entry.terminalInputWrite =
          rejection.kind === 'rejected' || rejection.certainty === 'uncertain'
            ? { ...rejection.error, certainty: 'uncertain' }
            : 'idle';
      this.observeControlFailure(
        entry,
        rejection.error,
        diagnosticBefore,
        undefined,
        rejection.kind === 'recorded' ? outcome.error : rejection.error,
      );
      return { ok: false, error: rejection.error };
    }
    const settled = entry.writeLedger.settle(input.writeId, {
      acceptedBytes: outcome.acceptedBytes,
      nextOffset: outcome.nextOffset,
      writtenBytes: outcome.writtenBytes,
      peerRead: null,
    });
    if (settled.kind === 'rejected') {
      if (entry.terminalStreams !== null)
        entry.terminalInputWrite = { ...settled.error, certainty: 'uncertain' };
      this.observeControlFailure(entry, settled.error, diagnosticBefore);
      return { ok: false, error: settled.error };
    }
    if (entry.terminalStreams !== null) entry.terminalInputWrite = 'idle';
    this.publish(entry);
    return {
      ok: true,
      value: {
        acceptedBytes: settled.acknowledgement.acceptedBytes,
        nextOffset: settled.acknowledgement.nextOffset,
        replayed: false,
        counters: entry.writeLedger.counters(),
        deadlineAt: this.writeDeadlineAt(entry),
      },
    };
  }

  async closeStdin(input: {
    session: string;
    selector: StreamSelector;
    finalOffset: ExactU64;
  }): Promise<Outcome<CloseStdinToolResult>> {
    const operationId = selectorOperation(input.selector);
    if (operationId === null) {
      return brokerFailure(
        'ENDPOINT_UNSUPPORTED',
        'write',
        'standalone endpoints are not implemented in this path',
        { capability: 'io.pipe.local-duplex' },
      );
    }
    const located = this.locate(input.session, operationId);
    if (!located.ok) {
      return located;
    }
    const entry = located.value;
    const lane = this.terminalLaneRejection(entry, input.selector);
    if (lane !== null) return { ok: false, error: lane };
    const stdin = entry.terminalStreams?.input ?? entry.streams?.stdin ?? null;
    if (entry.terminalStreams !== null && entry.normalized?.stdin !== 'pipe')
      return brokerFailure(
        'STREAM_CLOSED',
        'write',
        'The terminal input is not a caller-owned pipe writer.',
      );
    if (stdin === null || entry.writeLedger === null || entry.claim === null) {
      return brokerFailure(
        'STREAM_UNBOUND',
        'write',
        'this operation has no pipe stdin',
      );
    }
    if (
      stdin.streamNumber !== input.selector.streamNumber ||
      input.selector.direction !== 'in'
    ) {
      return brokerFailure(
        'STREAM_UNBOUND',
        'write',
        "the stream is not this operation's stdin",
      );
    }
    const pendingInput = this.terminalInputFenceError(entry);
    if (pendingInput !== null) return { ok: false, error: pendingInput };
    const fenced = entry.writeLedger.requestFence(input.finalOffset);
    if (fenced.kind === 'rejected') {
      return { ok: false, error: fenced.error };
    }
    if (fenced.kind === 'applied') {
      return {
        ok: true,
        value: {
          kind: 'write-fence',
          action: 'shutdown-write',
          fence: 'applied',
          counters: entry.writeLedger.counters(),
        },
      };
    }
    const backend = this.services.backend;
    if (backend === null) {
      return brokerFailure(
        'BACKEND_UNAVAILABLE',
        'write',
        'no managed backend is connected',
      );
    }
    let outcome: Awaited<ReturnType<ProcessBackend['closeStdin']>>;
    const diagnosticBefore = entry.diagnosticOccurrences.at(-1);
    try {
      outcome = await backend.closeStdin({
        claim: entry.claim,
        stream: stdin,
        finalOffset: input.finalOffset,
        drainDeadlineNativeMs:
          entry.terminalStreams !== null
            ? this.terminalCloseDeadline(
                entry,
                'in',
                entry.limits.endpoints.closeDrainDefaultMs,
              )
            : Math.min(
                entry.nativeDeadlineMs,
                backend.clock().nowMs() +
                  entry.limits.endpoints.closeDrainDefaultMs,
              ),
      });
    } catch (error) {
      const mapped = asOperationError(error, 'write');
      this.observeControlFailure(
        entry,
        mapped,
        diagnosticBefore,
        'stdin-fence',
      );
      return { ok: false, error: mapped };
    }
    if (outcome.kind === 'rejected') {
      this.observeControlFailure(
        entry,
        outcome.error,
        diagnosticBefore,
        'stdin-fence',
      );
      return { ok: false, error: outcome.error };
    }
    if (outcome.fence === 'applied') {
      entry.writeLedger.fenceApplied();
    }
    this.publish(entry);
    return {
      ok: true,
      value: {
        kind: 'write-fence',
        action: 'shutdown-write',
        fence: outcome.fence,
        counters: entry.writeLedger.counters(),
      },
    };
  }

  async resize(input: {
    session: string;
    operation: string;
    cols: number;
    rows: number;
  }): Promise<Outcome<TerminalResizeOutcome>> {
    if (!validTerminalGeometry({ cols: input.cols, rows: input.rows }))
      return brokerFailure(
        'ARGUMENT_INVALID',
        'running',
        'Terminal geometry must contain exact cols and rows from 1 through 1000.',
      );
    const located = this.locate(input.session, input.operation);
    if (!located.ok) return located;
    const entry = located.value;
    if (!entry.terminalMode)
      return brokerFailure(
        'CAPABILITY_UNAVAILABLE',
        'running',
        'This operation has no terminal.',
        { capability: 'io.terminal' },
      );
    if (
      entry.terminal !== null ||
      entry.finalized ||
      entry.terminalSnapshot?.decision != null
    )
      return brokerFailure(
        'OPERATION_TERMINAL',
        'running',
        'The terminal operation is already terminal.',
      );
    if (
      entry.claim === null ||
      entry.terminalStreams === null ||
      !entry.nativeDispatched
    )
      return brokerFailure(
        'STREAM_UNBOUND',
        'running',
        'The terminal is not dispatched yet.',
      );
    const backend = this.services.backend;
    if (backend?.resizeTerminal === undefined)
      return brokerFailure(
        'CAPABILITY_UNAVAILABLE',
        'running',
        'The retained backend has no terminal resize method.',
        { capability: 'io.terminal' },
      );
    const diagnosticBefore = entry.diagnosticOccurrences.at(-1);
    try {
      const outcome = await backend.resizeTerminal({
        claim: entry.claim,
        geometry: { cols: input.cols, rows: input.rows },
      });
      this.publish(entry);
      return { ok: true, value: outcome };
    } catch (error) {
      const mapped = asOperationError(error, 'running');
      this.observeControlFailure(entry, mapped, diagnosticBefore);
      return { ok: false, error: mapped };
    }
  }

  /**
   * FG-7B: request one synthetic interrupt for a live terminal. The answer only
   * says the request reached the input lane; the terminal snapshot's interrupt
   * leaf stays the authoritative observation.
   */
  async interrupt(input: {
    session: string;
    operation: string;
  }): Promise<Outcome<TerminalInterruptOutcome>> {
    const located = this.locate(input.session, input.operation);
    if (!located.ok) return located;
    const entry = located.value;
    const streams = entry.terminalStreams;
    if (streams === null)
      return brokerFailure(
        'CAPABILITY_UNAVAILABLE',
        'running',
        'The operation is not a terminal.',
        { capability: 'io.terminal', certainty: 'proved' },
      );
    if (entry.terminal !== null || entry.finalized)
      return brokerFailure(
        'OPERATION_TERMINAL',
        'running',
        'The operation is terminal.',
      );
    if (entry.claim === null || !entry.nativeDispatched)
      return brokerFailure(
        'STREAM_UNBOUND',
        'running',
        'The operation has no dispatched terminal claim.',
      );
    const backend = this.services.backend;
    if (backend?.interruptTerminal === undefined)
      return brokerFailure(
        'CAPABILITY_UNAVAILABLE',
        'running',
        'The retained backend has no terminal interrupt lane.',
        { capability: 'io.terminal', certainty: 'proved' },
      );
    const diagnosticBefore = entry.diagnosticOccurrences.at(-1);
    try {
      const outcome = await backend.interruptTerminal({
        claim: entry.claim,
        stream: streams.output,
      });
      this.publish(entry);
      return { ok: true, value: outcome };
    } catch (error) {
      const mapped = asOperationError(error, 'running');
      this.observeControlFailure(entry, mapped, diagnosticBefore);
      return { ok: false, error: mapped };
    }
  }
  async closeTerminal(input: {
    session: string;
    selector: StreamSelector;
    direction?: 'in' | 'out';
    drainDeadlineMs?: number;
  }): Promise<Outcome<PipeConnectionCloseResult>> {
    if (
      (input.direction !== undefined &&
        input.direction !== 'in' &&
        input.direction !== 'out') ||
      (input.drainDeadlineMs !== undefined &&
        !isSafePositive(input.drainDeadlineMs))
    )
      return brokerFailure(
        'ARGUMENT_INVALID',
        'close',
        'Terminal close needs a valid direction and positive exact drain duration.',
      );
    const operation = selectorOperation(input.selector);
    if (operation === null)
      return brokerFailure(
        'STREAM_UNBOUND',
        'close',
        'A terminal close addresses an operation stream.',
      );
    const located = this.locate(input.session, operation);
    if (!located.ok) return located;
    const entry = located.value;
    const lane = this.terminalLaneRejection(entry, input.selector);
    if (lane !== null) return { ok: false, error: lane };
    const streams = entry.terminalStreams;
    if (streams === null || entry.claim === null || !entry.nativeDispatched)
      return brokerFailure(
        'STREAM_UNBOUND',
        'close',
        'The operation has no dispatched terminal pair.',
      );
    const stream = [streams.input, streams.output].find(
      (item) =>
        item.streamNumber === input.selector.streamNumber &&
        item.direction === input.selector.direction,
    );
    if (
      stream === undefined ||
      (input.direction !== undefined && stream.direction !== input.direction)
    )
      return brokerFailure(
        'STREAM_UNBOUND',
        'close',
        'The selected terminal stream does not match the requested direction.',
      );
    const backend = this.services.backend;
    if (backend?.closeTerminal === undefined)
      return brokerFailure(
        'CAPABILITY_UNAVAILABLE',
        'close',
        'The retained backend has no terminal close method.',
        { capability: 'io.terminal' },
      );
    const scope = input.direction ?? 'whole';
    const duration =
      input.drainDeadlineMs ?? entry.limits.endpoints.closeDrainDefaultMs;
    const drainDeadlineNativeMs =
      entry.terminalCloseDeadlines.get(scope) ??
      Math.min(entry.nativeDeadlineMs, backend.clock().nowMs() + duration);
    if (!Number.isSafeInteger(drainDeadlineNativeMs))
      return brokerFailure(
        'ARGUMENT_INVALID',
        'close',
        'The terminal close deadline exceeds the exact native clock range.',
      );
    let finalOffset: number | undefined;
    if (input.direction !== 'out' && entry.writeLedger !== null) {
      const pendingInput = this.terminalInputFenceError(entry);
      if (pendingInput !== null) return { ok: false, error: pendingInput };
      finalOffset =
        entry.writeLedger.fencedFinalOffset ??
        entry.writeLedger.counters().accepted;
      const fence = entry.writeLedger.requestFence(finalOffset);
      if (fence.kind === 'rejected') return { ok: false, error: fence.error };
    }
    entry.terminalCloseDeadlines.set(scope, drainDeadlineNativeMs);
    this.publish(entry);
    const diagnosticBefore = entry.diagnosticOccurrences.at(-1);
    try {
      return {
        ok: true,
        value: await backend.closeTerminal({
          claim: entry.claim,
          stream,
          ...(input.direction === undefined
            ? {}
            : { direction: input.direction }),
          ...(finalOffset === undefined ? {} : { finalOffset }),
          drainDeadlineNativeMs,
        }),
      };
    } catch (error) {
      const mapped = asOperationError(error, 'close');
      this.observeControlFailure(entry, mapped, diagnosticBefore, scope);
      return { ok: false, error: mapped };
    }
  }

  private terminalCloseDeadline(
    entry: OperationEntry,
    direction: 'in' | 'out' | 'whole',
    duration: number,
  ): number {
    const retained = entry.terminalCloseDeadlines.get(direction);
    if (retained !== undefined) return retained;
    const deadline = Math.min(
      entry.nativeDeadlineMs,
      nativeMs(this.services.backend) + duration,
    );
    entry.terminalCloseDeadlines.set(direction, deadline);
    return deadline;
  }

  private terminalInputFenceError(
    entry: OperationEntry,
  ): OperationError | null {
    if (entry.terminalStreams === null || entry.terminalInputWrite === 'idle')
      return null;
    if (entry.terminalInputWrite === 'pending')
      return {
        code: 'REQUEST_CONFLICT',
        phase: 'write',
        message: 'The terminal input acceptance is still pending.',
        retryable: true,
        certainty: 'proved',
      };
    return { ...entry.terminalInputWrite };
  }

  /**
   * A cell ending is not only a cancellation request. Work that is already
   * terminal but still draining is unfinished owned work too, so cleanup is
   * requested without touching the committed terminal cause.
   */
  private onCellCompletion(entry: OperationEntry): void {
    if (entry.terminal === null) {
      this.requestCancellation(entry);
      return;
    }
    this.requestOwnedCleanup(entry);
  }

  private requestOwnedCleanup(entry: OperationEntry): void {
    if (entry.disposed || entry.claim === null) {
      return;
    }
    if (entry.cleanup.complete && entry.cleanup.certainty === 'proved') {
      return;
    }
    const backend = this.services.backend;
    if (backend === null) {
      return;
    }
    this.noteNativeCleanupIntent(entry.nativeObservation);
    void backend.cancel(entry.claim).catch(() => undefined);
    this.scheduleAdvance(entry);
  }

  /**
   * The one cancellation path for an explicit request and for host-driven cell
   * completion. A record-less cancellation is never latched here: the
   * admission continuation owns the first terminal.
   */
  private requestCancellation(entry: OperationEntry): void {
    if (entry.terminal !== null || entry.cancelRequested) {
      return;
    }
    this.noteNativeCleanupIntent(entry.nativeObservation);
    entry.cancelRequested = true;
    entry.cancelRequestedAt = new Date().toISOString();
    // With a durable record the requested cancellation is the first cause, so it
    // is committed before the native effect. The reference byte path delivers a
    // forced-close producer end synchronously from `stop()`; latching after that
    // effect would let the teardown outcome win the terminal race instead.
    if (entry.recordVersion > 0 && entry.terminalSnapshot?.decision == null) {
      this.latch(entry, 'cancelled', {
        kind: 'cancelled',
        requestedAt: entry.cancelRequestedAt,
      });
    } else {
      // A retained native decision stays first. Before a durable record exists,
      // the admission continuation owns publication of requested cancellation.
      this.publish(entry);
    }
    const backend = this.services.backend;
    if (backend !== null && entry.claim !== null) {
      void backend.cancel(entry.claim).catch(() => undefined);
    }
  }

  async cancel(input: {
    session: string;
    operation: string;
  }): Promise<Outcome<CancelToolResult>> {
    const copy = this.services.copy ?? null;
    if (copy !== null && !this.entries.has(input.operation)) {
      const copyStatus = copy.status(input.operation);
      if (copyStatus !== null) {
        const result = await copy.cancel({
          session: input.session,
          operation: input.operation,
        });
        return result.ok
          ? { ok: true, value: result.value }
          : { ok: false, error: result.error };
      }
    }
    const located = this.locate(input.session, input.operation);
    if (!located.ok) {
      return located;
    }
    const entry = located.value;
    this.requestCancellation(entry);
    // A terminal operation can still own live descendants: cleanup of what it
    // still owns is requested without touching the committed terminal cause.
    if (entry.terminal !== null) this.requestOwnedCleanup(entry);
    const discarded =
      entry.captures
        .map((item) => item.capture.snapshot().status.gaps)
        .find((page) => page !== null) ?? null;
    return {
      ok: true,
      value: {
        requested: true,
        acknowledgedAt: new Date().toISOString(),
        cleanup:
          entry.cleanup.complete && entry.shellClean
            ? entry.cleanup.certainty === 'proved'
              ? 'complete'
              : 'uncertain'
            : entry.cleanupObservedAt > 0 &&
                entry.cleanup.certainty === 'uncertain'
              ? 'uncertain'
              : 'pending',
        scope: entry.cleanup.scope,
        discarded,
      },
    };
  }

  async extendDeadline(input: {
    session: string;
    operation: string;
    totalMsFromAdmission: number;
  }): Promise<
    Outcome<{
      deadlineAt: Iso8601;
      accepted: boolean;
      effectiveDeadlineAt?: Iso8601;
      limitingStageIndices?: number[];
    }>
  > {
    const copy = this.services.copy ?? null;
    if (copy !== null && !this.entries.has(input.operation)) {
      const copyStatus = copy.status(input.operation);
      if (copyStatus !== null) {
        const result = await copy.extendDeadline({
          session: input.session,
          operation: input.operation,
          totalMsFromAdmission: input.totalMsFromAdmission,
        });
        return result.ok
          ? { ok: true, value: result.value }
          : { ok: false, error: result.error };
      }
    }
    const located = this.locate(input.session, input.operation);
    if (!located.ok) {
      return located;
    }
    const entry = located.value;
    const backend = this.services.backend;
    if (backend === null) {
      return brokerFailure(
        'BACKEND_UNAVAILABLE',
        'running',
        'no managed backend is connected',
      );
    }
    const nowMs = backend.clock().nowMs();
    if (
      entry.terminal !== null ||
      entry.resolveStarted ||
      entry.terminalSnapshot?.decision != null
    ) {
      return brokerFailure(
        'DEADLINE_EXTENSION_REFUSED',
        'running',
        'the operation is already terminal or committing',
        { certainty: 'proved' },
      );
    }
    if (nowMs >= entry.nativeDeadlineMs) {
      return brokerFailure(
        'DEADLINE_EXTENSION_REFUSED',
        'running',
        'the old deadline already elapsed; elapsed work is never revived',
        { certainty: 'proved' },
      );
    }
    const planned = planDeadlineExtension({
      admissionAt: Math.round(entry.admissionNativeAnchor),
      requestedTotalMs: input.totalMsFromAdmission,
      now: Math.round(nowMs),
      terminal: null,
      committing: entry.resolveStarted,
    });
    if (!planned.ok) {
      return planned;
    }
    if (planned.value.deadlineAt <= entry.nativeDeadlineMs)
      return brokerFailure(
        'DEADLINE_EXTENSION_REFUSED',
        'running',
        'The requested deadline does not extend the current deadline.',
        { certainty: 'proved' },
      );
    if (entry.claim === null) {
      if (entry.pipelinePlan === null) {
        return brokerFailure(
          'DEADLINE_EXTENSION_REFUSED',
          'running',
          'the operation has no launched claim to extend',
          { certainty: 'proved' },
        );
      }
      // Preparation: a pipeline whose stages have not launched has no native
      // claim yet, so the recorded graph bound is the one the launch reads.
      // Explicit stage caps are absolute and never move with it.
      entry.nativeDeadlineMs = planned.value.deadlineAt;
      entry.deadlineAt = isoAfter(
        entry.admissionIso,
        entry.nativeDeadlineMs - entry.admissionNativeAnchor,
      );
      entry.heartbeatAt = new Date().toISOString();
      this.publish(entry);
      const caps = entry.pipelinePlan.stages.map((stage) =>
        stage.localDeadlineMs === null
          ? null
          : entry.admissionNativeAnchor + stage.localDeadlineMs,
      );
      const limit = caps.reduce<number>(
        (earliest, cap) => (cap === null ? earliest : Math.min(earliest, cap)),
        entry.nativeDeadlineMs,
      );
      const limiting = caps.flatMap((cap, index) =>
        cap !== null && cap === limit ? [index] : [],
      );
      return {
        ok: true,
        value: {
          accepted: true,
          deadlineAt: entry.deadlineAt,
          effectiveDeadlineAt: isoAfter(
            entry.admissionIso,
            limit - entry.admissionNativeAnchor,
          ),
          limitingStageIndices: limiting,
        },
      };
    }
    const outcome = await backend.extendDeadline(
      entry.claim,
      planned.value.deadlineAt,
    );
    if (!outcome.accepted) {
      return brokerFailure(
        'DEADLINE_EXTENSION_REFUSED',
        'running',
        'the native backend refused the extension',
        { certainty: 'proved' },
      );
    }
    const pipeline = entry.pipelinePlan !== null;
    if (
      pipeline &&
      backend.capabilities().pipelineStageDeadlines === 1 &&
      (outcome.effectiveDeadlineNativeMs === undefined ||
        outcome.limitingStageIndices === undefined)
    )
      return brokerFailure(
        'PROTOCOL_VIOLATION',
        'running',
        'The pipeline extension omitted its effective deadline.',
        { certainty: 'uncertain' },
      );
    entry.nativeDeadlineMs = outcome.nativeDeadlineMs;
    entry.deadlineAt = isoAfter(
      entry.admissionIso,
      outcome.nativeDeadlineMs - entry.admissionNativeAnchor,
    );
    entry.heartbeatAt = new Date().toISOString();
    this.publish(entry);
    return {
      ok: true,
      value: {
        accepted: true,
        deadlineAt: entry.deadlineAt,
        ...(pipeline
          ? {
              effectiveDeadlineAt: isoAfter(
                entry.admissionIso,
                (outcome.effectiveDeadlineNativeMs ??
                  outcome.nativeDeadlineMs) - entry.admissionNativeAnchor,
              ),
              limitingStageIndices: [...(outcome.limitingStageIndices ?? [])],
            }
          : {}),
      },
    };
  }

  async explain(input: {
    session: string;
    spec: IoSpec;
  }): Promise<Outcome<ResolvedPlan>> {
    if (this.closing)
      return brokerFailure(
        'OPERATION_TERMINAL',
        'lookup',
        'The operation broker is closing.',
      );
    const current = this.currentHandle(input.session);
    if (!current.ok) return { ok: false, error: current.error };
    const descriptor = current.result;
    if (input.spec.kind === 'pipeline')
      return this.explainPipeline(input.session, input.spec, descriptor);
    const shape =
      input.spec.kind === 'shell'
        ? shellSpawnSpec(input.spec)
        : input.spec.kind === 'cmd-file'
          ? cmdSpawnSpec(input.spec)
          : { ok: true as const, value: input.spec };
    if (!shape.ok) return shape;
    if (input.spec.kind === 'shell' && this.services.shell === undefined)
      return unsupportedKind('shell');
    if (
      input.spec.kind === 'cmd-file' &&
      this.services.backend?.capabilities().rawCommandLine !== true
    )
      return brokerFailure(
        'CAPABILITY_UNAVAILABLE',
        'launch',
        'The provisioned backend does not support structured command files.',
        { capability: 'io.shell', certainty: 'proved' },
      );
    const structural = validateSpawnStructure(shape.value, descriptor.limits);
    if (!structural.ok) return structural;
    const captured = this.services.registry.captureManagedConfiguration(
      input.session,
    );
    if (!captured.ok) return captured;
    const capture = captured.result;
    const normalization: SpawnNormalizationInput = {
      owner: { ...capture.owner },
      requestId: mintRequestId(this.services.admission.retryTimestamp()),
      configVersion: capture.configVersion,
      captureCwd: capture.cwd,
      captureEnv: baselineValues(capture.env),
      spec: input.spec,
      limits: capture.limits,
    };
    let shell: PreparedShellOperation | null = null;
    let cmd: PreparedCmdOperation | null = null;
    let normalized: OperationResult<NormalizedSpawn>;
    if (input.spec.kind === 'shell' && this.services.shell !== undefined) {
      const planned = await this.services.shell.plan({
        ...normalization,
        spec: input.spec,
        operationId:
          'explain.' +
          createHash('sha256').update(JSON.stringify(input.spec)).digest('hex'),
      });
      if (!planned.ok) return planned;
      shell = planned.value;
      normalized = { ok: true, value: shell.normalized };
    } else if (input.spec.kind === 'cmd-file') {
      const planned = await planCmdFile({ ...normalization, spec: input.spec });
      if (!planned.ok) return planned;
      cmd = planned.value;
      normalized = { ok: true, value: cmd.normalized };
    } else normalized = normalizeSpawn(normalization);
    if (!normalized.ok) return normalized;
    const resolved =
      cmd !== null
        ? { path: normalized.value.program, error: null }
        : await resolveExecutable({
            program: normalized.value.program,
            cwd: normalized.value.cwd,
            env: normalized.value.env,
          });
    if (resolved.path === null)
      return {
        ok: false,
        error: resolved.error ?? {
          code: 'PROGRAM_NOT_FOUND',
          phase: 'lookup',
          message: 'The executable could not be resolved.',
          retryable: false,
        },
      };
    return {
      ok: true,
      value: {
        ...projectResolvedPlan({
          normalized: normalized.value,
          envBaselineId: descriptor.envBaselineId,
          argvParser:
            cmd !== null
              ? 'cmd-file'
              : process.platform === 'win32'
                ? 'crt'
                : 'direct-exec',
          program: resolved.path,
          backend: {
            native: this.services.nativeKind ?? 'node-reference',
            cleanupScope:
              this.services.backend?.capabilities().ownership ?? null,
          },
          warnings: [],
        }),
        ...(cmd === null
          ? {}
          : {
              kind: 'cmd-file' as const,
              argv: [cmd.target, ...cmd.args],
              engine: 'cmd' as const,
              profile: false,
              interactive: false,
            }),
        ...(shell === null
          ? {}
          : {
              kind: 'shell' as const,
              engine: shell.plan.engine,
              engineVersion: shell.plan.engineVersion,
              profile: shell.plan.profile,
              interactive: shell.plan.interactive,
              decoder: shell.plan.decoder,
            }),
      },
    };
  }

  // ---- native facts ----------------------------------------------------

  private async explainPipeline(
    session: string,
    spec: Extract<IoSpec, { kind: 'pipeline' }>,
    descriptor: SessionDescriptor,
  ): Promise<Outcome<ResolvedPlan>> {
    const captured =
      this.services.registry.captureManagedConfiguration(session);
    if (!captured.ok) return captured;
    const capture = captured.result;
    const planned = planLinearPipeline({
      owner: { ...capture.owner },
      requestId: mintRequestId(this.services.admission.retryTimestamp()),
      configVersion: capture.configVersion,
      captureCwd: capture.cwd,
      captureEnv: baselineValues(capture.env),
      spec,
      limits: capture.limits,
    });
    if (!planned.ok) return planned;
    if (
      this.services.backend?.capabilities().pipeline !== true ||
      (planned.value.completion === 'consumer' &&
        this.services.backend?.capabilities().pipelineConsumerRelay !== 1) ||
      (this.services.backend?.capabilities().pipelineStageDeadlines !== 1 &&
        planned.value.stages.some((stage) => stage.localDeadlineMs !== null))
    )
      return unsupportedKind('pipeline');
    const plan = planned.value;
    if (
      plan.completion === 'consumer' &&
      2 * plan.stages.length + 2 + Number(plan.stdin === 'pipe') >
        capture.limits.threads.blockingPoolPerWorker
    )
      return brokerFailure(
        'CAPACITY_EXCEEDED',
        'admission',
        'The consumer pipeline exceeds its captured worker thread capacity.',
        { dimension: 'threads.blockingPoolPerWorker', certainty: 'proved' },
      );
    const end = performance.now() + Math.min(3000, plan.deadlineMs);
    const stages: NonNullable<ResolvedPlan['stages']> = [];
    for (const stage of plan.stages) {
      let timer: ReturnType<typeof setTimeout> | undefined;
      const result = await Promise.race([
        resolveExecutable({
          program: stage.program,
          cwd: stage.cwd,
          env: stage.env,
        }),
        new Promise<Awaited<ReturnType<typeof resolveExecutable>>>(
          (resolve) => {
            timer = setTimeout(
              () =>
                resolve({
                  path: null,
                  error: {
                    code: 'DEADLINE_EXPIRED',
                    phase: 'lookup',
                    message:
                      'Pipeline explanation exceeded its resolution deadline.',
                    retryable: true,
                    certainty: 'uncertain',
                  },
                }),
              Math.max(0, end - performance.now()),
            );
          },
        ),
      ]).finally(() => {
        if (timer !== undefined) clearTimeout(timer);
      });
      if (result.path === null) return { ok: false, error: result.error! };
      if (performance.now() >= end)
        return brokerFailure(
          'DEADLINE_EXPIRED',
          'lookup',
          'Pipeline explanation exceeded its resolution deadline.',
          { retryable: true, certainty: 'uncertain' },
        );
      stages.push({
        index: stage.index,
        program: result.path,
        argv: [...stage.argv],
        cwd: stage.cwd,
        stdin: stage.index === 0 ? 'graph' : 'edge',
        stdout: stage.stdoutExposed ? 'capture' : 'edge',
        stderr: stage.stderr,
        deadlineMs: stage.deadlineMs,
        localDeadlineMs: stage.localDeadlineMs,
      });
    }
    const final = plan.stages[plan.stages.length - 1]!;
    return {
      ok: true,
      value: {
        kind: 'pipeline',
        program: null,
        argv: [],
        argvParser: process.platform === 'win32' ? 'crt' : 'direct-exec',
        cwd: capture.cwd,
        envBaselineId: descriptor.envBaselineId,
        engine: null,
        profile: null,
        interactive: null,
        stdin: typeof plan.stdin === 'string' ? plan.stdin : 'file',
        endpoints: [],
        backend: {
          native: this.services.nativeKind ?? 'node-reference',
          cleanupScope: this.services.backend?.capabilities().ownership ?? null,
        },
        budgets: {
          deadlineAt: null,
          deadlineMs: plan.deadlineMs,
          capture: final.stdout.capture,
          previewBytes: final.stdoutPolicy.previewBytes,
        },
        warnings: [],
        stages,
      },
    };
  }

  private onTerminalSnapshot(
    entry: OperationEntry,
    snapshot: TerminalSnapshot,
  ): void {
    const previous = entry.terminalSnapshot;
    if (
      previous?.decision != null &&
      JSON.stringify(previous.decision) !== JSON.stringify(snapshot.decision)
    ) {
      this.onFailure(entry, {
        code: 'PROTOCOL_VIOLATION',
        phase: 'running',
        message: 'The terminal first decision changed.',
        retryable: false,
        certainty: 'uncertain',
      });
      return;
    }
    // The adapter validates and merges native history before this callback.
    // Dedicated exit/end/progress/cleanup callbacks own those lifecycle facts.
    entry.terminalSnapshot = structuredClone(snapshot);
    // Launch is an independent fact, including when the same observation
    // carries a terminal decision or an earlier spawn reply was uncertain.
    if (snapshot.launch.state === 'launched') this.onLaunched(entry);
    const decision = snapshot.decision;
    if (decision !== null && entry.terminal === null) {
      if (decision.cause === 'cancelled')
        this.latch(entry, 'cancelled', {
          kind: 'cancelled',
          requestedAt:
            entry.cancelRequestedAt ??
            isoAfter(
              entry.admissionIso,
              decision.atNativeMs - entry.admissionNativeAnchor,
            ),
        });
      else if (decision.cause === 'deadline')
        this.onDeadline(entry, decision.atNativeMs);
      else if (decision.cause === 'lost')
        this.latch(entry, 'lost', { kind: 'lost', reason: 'unknown' });
      else if (decision.cause === 'failed' && decision.error !== null) {
        this.recordFailure(entry, decision.error);
        this.latch(entry, 'failed', {
          kind: 'resource',
          error: decision.error,
        });
      }
    }
    if (
      snapshot.input.fence?.fence === 'applied' &&
      entry.writeLedger?.fencedFinalOffset === snapshot.input.fence.finalOffset
    )
      entry.writeLedger.fenceApplied();
    this.publish(entry);
  }

  private onOutput(
    entry: OperationEntry,
    direction: 'stdout' | 'stderr' | number,
    batch: {
      offset: ExactU64;
      bytes: Uint8Array;
      observation: BatchObservation | null;
    },
  ): Promise<OutputCallbackResult> {
    const capture = this.captureFor(entry, direction);
    if (capture === null) {
      return Promise.resolve({
        acceptedBytes: 0,
        error: {
          code: 'STREAM_UNBOUND',
          phase: 'write',
          message: 'the capture is not bound to this direction',
          retryable: false,
        },
      });
    }
    const attempt = capture.tryAppend({
      offset: batch.offset,
      bytes: batch.bytes,
      observation: batch.observation,
    });
    if (attempt.kind === 'busy') {
      return Promise.resolve({
        acceptedBytes: 0,
        error: {
          code: 'CAPACITY_EXCEEDED',
          phase: 'write',
          message: 'the append credit is not available; the worker must wait',
          retryable: true,
          certainty: 'proved',
        },
      });
    }
    if (attempt.kind === 'closed') {
      return Promise.resolve({ acceptedBytes: 0, error: attempt.error });
    }
    return attempt.completion.then((outcome) => {
      if (outcome.error !== null) {
        this.onFailure(entry, outcome.error);
      }
      return { acceptedBytes: outcome.acceptedBytes, error: outcome.error };
    });
  }

  private onProducerEnd(
    entry: OperationEntry,
    direction: 'stdout' | 'stderr' | number,
    end: ProducerEndFact,
  ): void {
    const capture = this.captureFor(entry, direction);
    if (capture === null) {
      return;
    }
    const result = capture.endProducer(end);
    if (!result.ok) {
      this.onFailure(entry, result.error);
    }
    if (typeof direction === 'string') entry.producerEnd[direction] = end;
    else if (direction === entry.streams?.stdout.streamNumber)
      entry.producerEnd.stdout = end;
    else if (direction === entry.streams?.stderr.streamNumber)
      entry.producerEnd.stderr = end;
    else if (direction === entry.terminalStreams?.output.streamNumber)
      entry.producerEnd.terminal = end;
    if (end.kind === 'eof') {
      const eofName =
        direction === 'stdout' ||
        direction === entry.streams?.stdout.streamNumber
          ? 'stdout'
          : direction === 'stderr' ||
              direction === entry.streams?.stderr.streamNumber
            ? 'stderr'
            : null;
      if (eofName !== null && entry.milestones.outputEofAt[eofName] === null)
        entry.milestones.outputEofAt[eofName] = new Date().toISOString();
    }
    entry.heartbeatAt = new Date().toISOString();
    this.publish(entry);
    if (end.kind === 'forced-close') {
      this.latch(entry, 'failed', {
        kind: 'resource',
        error: capture.snapshot().failure ?? {
          code: 'STREAM_GAP',
          phase: 'running',
          message: 'output ended in a forced close',
          retryable: false,
          certainty: 'uncertain',
        },
      });
      return;
    }
    void this.advance(entry);
  }

  private onStageExit(
    entry: OperationEntry,
    fact: PipelineStageExitFact,
  ): void {
    const previous = entry.stageExits.get(fact.stageIndex);
    if (previous !== undefined) {
      if (
        previous.exitCode !== fact.exitCode ||
        previous.signal !== fact.signal ||
        previous.atNativeMs !== fact.atNativeMs ||
        previous.certainty !== fact.certainty ||
        previous.terminated !== fact.terminated ||
        previous.timedOut !== fact.timedOut
      )
        this.onFailure(entry, {
          code: 'PROTOCOL_VIOLATION',
          phase: 'running',
          message: 'A pipeline stage exit fact changed.',
          retryable: false,
          certainty: 'uncertain',
        });
      return;
    }
    entry.stageExits.set(fact.stageIndex, { ...fact });
    this.publish(entry);
    if (entry.terminal === null && fact.certainty === 'uncertain') {
      this.latch(entry, 'lost', { kind: 'lost', reason: 'unknown' });
    } else if (
      entry.terminal === null &&
      (fact.exitCode !== 0 || fact.signal !== null || fact.terminated) &&
      !(
        entry.pipelineConsumer !== null &&
        managedPipelineExit(entry.pipelineConsumer.snapshot(), fact)
      )
    ) {
      this.latch(entry, 'failed', {
        kind: 'exited',
        exitCode: fact.exitCode,
        signal: fact.signal,
        coreDump: fact.coreDump ?? null,
      });
    }
    void this.advance(entry);
  }

  private settlePipelineRetirementEvidence(
    entry: OperationEntry,
    code: OperationError['code'],
    message: string,
  ): void {
    if (entry.disposed || entry.pipelineConsumer === null) return;
    const changed = entry.pipelineConsumer.settleUnobservedStops(
      {
        code,
        phase: 'cleanup',
        certainty: 'uncertain',
        retryable: false,
        message,
      },
      nativeMs(this.services.backend),
    );
    if (changed) {
      this.publish(entry);
      void this.advance(entry);
    }
  }

  private onConsumerFact(
    entry: OperationEntry,
    fact: PipelineConsumerFact,
  ): void {
    const ledger = entry.pipelineConsumer;
    if (ledger === null) {
      this.onFailure(entry, {
        code: 'PROTOCOL_VIOLATION',
        phase: 'running',
        message: 'Consumer facts arrived for a strict operation.',
        retryable: false,
        certainty: 'uncertain',
      });
      return;
    }
    const before = ledger.snapshot();
    if (
      fact.kind === 'retirement' &&
      !before.retirements.some((item) => item.sequence === fact.sequence)
    ) {
      // Late native actions remain observable after a host cancellation. They
      // never replace the already selected terminal result or authorize work.
      const issue = validatePipelineRetirement(
        fact,
        before,
        entry.stageExits,
        entry.pipelinePlan?.stages.every(
          (stage) => entry.stageLaunches.get(stage.index)?.state === 'launched',
        ) === true,
        false,
      );
      if (issue !== null) {
        this.onFailure(entry, issue);
        return;
      }
    }
    const result = ledger.accept(fact);
    if (!result.ok) {
      this.onFailure(entry, result.error);
      return;
    }
    if (result.value.changed) {
      this.publish(entry);
      if (
        fact.kind === 'relay-settlement' &&
        fact.state === 'failed' &&
        fact.error !== null
      ) {
        this.recordFailure(entry, fact.error);
        this.latch(entry, 'failed', { kind: 'resource', error: fact.error });
        void this.advance(entry);
        return;
      }
      void this.advance(entry);
    }
  }

  private onExit(entry: OperationEntry, fact: ProcessExitFact): void {
    // A proved root exit also proves launch, even if its callback precedes the
    // accepted spawn continuation. An uncertain observation proves neither.
    if (
      fact.certainty === 'proved' &&
      (fact.exitCode !== null || fact.signal !== null)
    )
      this.onLaunched(entry);
    if (entry.exit === null) {
      entry.exit = fact;
    }
    if (entry.milestones.processExitAt === null)
      entry.milestones.processExitAt = isoAfter(
        entry.admissionIso,
        fact.atNativeMs - entry.admissionNativeAnchor,
      );
    entry.heartbeatAt = new Date().toISOString();
    entry.cleanupDeadline =
      performance.now() + entry.limits.cancellation.cleanupObjectiveMs;
    this.publish(entry);
    if (entry.terminal === null) {
      if (fact.certainty === 'uncertain') {
        this.latch(entry, 'lost', { kind: 'lost', reason: 'unknown' });
        return;
      }
      if (fact.exitCode !== null && fact.exitCode !== 0) {
        this.latch(entry, 'failed', {
          kind: 'exited',
          exitCode: fact.exitCode,
          signal: fact.signal,
          coreDump: fact.coreDump ?? null,
        });
        return;
      }
      if (fact.signal !== null) {
        this.latch(entry, 'failed', {
          kind: 'exited',
          exitCode: null,
          signal: fact.signal,
          coreDump: fact.coreDump ?? null,
        });
        return;
      }
    }
    const timer = setTimeout(() => {
      void this.advance(entry);
    }, entry.limits.drain.descendantWindowMs);
    timer.unref();
    void this.advance(entry);
  }

  private onDeadline(entry: OperationEntry, atNativeMs: number): void {
    if (entry.deadlineObservedAt === null) {
      entry.deadlineObservedAt = atNativeMs;
    }
    this.publish(entry);
    this.latch(entry, 'timed_out', { kind: 'deadline' });
  }

  private onPipelineDeadline(
    entry: OperationEntry,
    fact: PipelineDeadlineFact,
  ): void {
    if (entry.pipelineDeadline !== null) {
      const previous = entry.pipelineDeadline;
      if (
        previous.source !== fact.source ||
        previous.deadlineNativeMs !== fact.deadlineNativeMs ||
        previous.atNativeMs !== fact.atNativeMs ||
        previous.stageIndices.length !== fact.stageIndices.length ||
        previous.stageIndices.some(
          (index, offset) => index !== fact.stageIndices[offset],
        )
      )
        this.onFailure(entry, {
          code: 'PROTOCOL_VIOLATION',
          phase: 'running',
          message: 'A pipeline deadline decision changed.',
          retryable: false,
          certainty: 'uncertain',
        });
      return;
    }
    if (entry.terminal !== null) return;
    entry.pipelineDeadline = { ...fact, stageIndices: [...fact.stageIndices] };
    entry.deadlineObservedAt = fact.atNativeMs;
    this.publish(entry);
    this.latch(entry, 'timed_out', this.deadlineCause(entry));
  }

  private deadlineCause(entry: OperationEntry): TerminalCause {
    const fact = entry.pipelineDeadline;
    return fact === null
      ? { kind: 'deadline' }
      : {
          kind: 'deadline',
          source: fact.source,
          stageIndices: [...fact.stageIndices],
        };
  }

  private effectiveDeadline(entry: OperationEntry): {
    deadlineNativeMs: number;
    stageIndices: number[];
  } {
    let deadlineNativeMs = entry.nativeDeadlineMs;
    let stageIndices: number[] = [];
    for (const stage of entry.pipelinePlan?.stages ?? []) {
      if (stage.localDeadlineMs === null || entry.stageExits.has(stage.index))
        continue;
      const cap = entry.admissionNativeAnchor + stage.localDeadlineMs;
      if (cap < deadlineNativeMs) {
        deadlineNativeMs = cap;
        stageIndices = [stage.index];
      } else if (
        cap === deadlineNativeMs &&
        deadlineNativeMs < entry.nativeDeadlineMs
      ) {
        stageIndices.push(stage.index);
      }
    }
    return { deadlineNativeMs, stageIndices };
  }

  private notePreparationDeadline(entry: OperationEntry): void {
    if (
      entry.pipelinePlan === null ||
      entry.nativeDispatched ||
      entry.pipelineDeadline !== null ||
      entry.terminal !== null
    )
      return;
    const atNativeMs = nativeMs(this.services.backend);
    const effective = this.effectiveDeadline(entry);
    if (atNativeMs < effective.deadlineNativeMs) return;
    entry.pipelineDeadline = {
      ...effective,
      source: effective.stageIndices.length === 0 ? 'graph' : 'stage',
      atNativeMs,
    };
    entry.deadlineObservedAt = atNativeMs;
    for (const stage of entry.pipelinePlan.stages)
      entry.stageLaunches.set(stage.index, {
        stageIndex: stage.index,
        state: 'not-launched',
        error: null,
      });
  }

  private clearPreparationDeadline(entry: OperationEntry): void {
    if (entry.preparationTimer !== null) clearTimeout(entry.preparationTimer);
    entry.preparationTimer = null;
  }

  private armPreparationDeadline(entry: OperationEntry): void {
    if (
      entry.pipelinePlan === null ||
      entry.nativeDispatched ||
      entry.terminal !== null ||
      entry.disposed
    )
      return;
    this.clearPreparationDeadline(entry);
    const remaining =
      this.effectiveDeadline(entry).deadlineNativeMs -
      nativeMs(this.services.backend);
    entry.preparationTimer = setTimeout(
      () => {
        entry.preparationTimer = null;
        if (entry.nativeDispatched || entry.terminal !== null || entry.disposed)
          return;
        if (
          nativeMs(this.services.backend) <
          this.effectiveDeadline(entry).deadlineNativeMs
        ) {
          this.armPreparationDeadline(entry);
          return;
        }
        const error: OperationError = {
          code: 'DEADLINE_EXPIRED',
          phase: 'launch',
          message:
            'The pipeline execution deadline elapsed during preparation.',
          retryable: false,
          certainty: 'proved',
        };
        this.notePreparationDeadline(entry);
        this.failPreparation(entry, error);
        entry.claim?.revoke(error);
      },
      Math.max(1, Math.min(2_147_483_647, remaining)),
    );
    entry.preparationTimer.unref();
  }

  private onCleanup(entry: OperationEntry, facts: CleanupFacts): void {
    this.noteNativeCleanupProof(entry.nativeObservation, facts);
    if (!this.mergeCleanup(entry, facts)) return;
    this.publish(entry);
    void this.advance(entry);
  }

  private onFailure(entry: OperationEntry, error: OperationError): void {
    this.recordFailure(entry, error);
    this.publish(entry);
    if (entry.terminal !== null) {
      return;
    }
    if (error.phase === 'launch') {
      this.latch(entry, 'failed', { kind: 'launch-failure', error });
      return;
    }
    if (error.phase === 'write' || error.phase === 'artifact') {
      this.latch(entry, 'failed', { kind: 'resource', error });
      return;
    }
    if (error.certainty === 'uncertain' && error.phase === 'cleanup') {
      this.latch(entry, 'lost', { kind: 'lost', reason: 'unknown' });
      return;
    }
    if (
      error.phase === 'running' ||
      error.phase === 'read' ||
      error.phase === 'close'
    ) {
      // A failed transport cannot promise a future exit observation. Retain the
      // exact native owner for reconciliation, but end the caller's wait now,
      // naming a proved worker death as what it is instead of "unknown".
      this.latch(entry, 'lost', {
        kind: 'lost',
        reason:
          error.code === 'NATIVE_HANDLE_STALE' ? 'worker-failure' : 'unknown',
      });
      return;
    }
    void this.advance(entry);
  }

  private onLaunched(entry: OperationEntry): void {
    if (entry.disposed || entry.startedAt !== null) return;
    entry.startedAt = new Date().toISOString();
    entry.heartbeatAt = entry.startedAt;
    if (
      entry.terminal === null &&
      (entry.state === 'starting' || entry.state === 'queued')
    )
      entry.state = 'running';
    this.publish(entry);
  }

  // ---- terminal selection, commit and settlement -----------------------

  private latch(
    entry: OperationEntry,
    terminal: TerminalState,
    cause: TerminalCause,
  ): void {
    if (entry.terminal !== null || entry.disposed) {
      return;
    }
    this.blockedTrace.delete(entry.operationId);
    this.noteNativeCleanupIntent(entry.nativeObservation);
    entry.terminal = {
      terminal,
      cause,
      at: this.services.admission.retryTimestamp(),
    };
    if (
      (cause.kind === 'resource' || cause.kind === 'launch-failure') &&
      !entry.failures.some((existing) => sameError(existing, cause.error))
    )
      this.observeAdoptedFailure(entry, cause.error);
    entry.state = 'draining';
    this.publish(entry);
    for (const item of entry.captures) {
      void item.capture
        .owningTerminal(entry.terminal.at)
        .catch(() => undefined);
    }
    void this.commitTerminal(entry);
  }

  /** Resolution or retirement means no owned work remains, so drop the binding. */
  private detachCell(entry: OperationEntry): void {
    const detach = entry.cellDetach;
    if (detach === null) {
      return;
    }
    entry.cellDetach = null;
    const index = entry.unsubscribers.indexOf(detach);
    if (index >= 0) {
      entry.unsubscribers.splice(index, 1);
    }
    detach();
  }

  /**
   * A terminal or resolve snapshot may only be frozen once every retirement it
   * reports is final: the lookup lane serves that snapshot after the live
   * entry is gone, so a stop that can still move must hold the commit back.
   * Lost operations never receive the missing facts, so they are exempt.
   */
  private retirementFactsFinal(entry: OperationEntry): boolean {
    if (entry.terminal?.terminal === 'lost') return true;
    const consumer = entry.pipelineConsumer?.snapshot();
    if (consumer === undefined) return true;
    return consumerRetirementsFinal(consumer);
  }

  /** One durable terminal transition at a time; committed only after a result. */
  private commitTerminal(entry: OperationEntry): Promise<void> {
    if (entry.terminalCommitted || entry.disposed) {
      return Promise.resolve();
    }
    if (entry.commitInFlight !== null) {
      return entry.commitInFlight;
    }
    const task = (async () => {
      if (entry.terminal === null) {
        return;
      }
      if (!this.retirementFactsFinal(entry)) {
        this.scheduleAdvance(entry);
        return;
      }
      if (entry.recordVersion === 0) {
        // No durable record: this uncertainty cannot be resolved by the broker
        // and must not be retired as if it were settled.
        entry.pinnedUnresolvable = true;
        this.publish(entry);
        return;
      }
      const terminal = await this.services.admission.transition(
        {
          requestId: entry.requestId,
          version: entry.recordVersion,
          owner: entry.owner,
          workerIncarnation: entry.workerIncarnation,
        },
        {
          kind: entry.terminal.terminal === 'lost' ? 'lost' : 'terminal',
          lookup: operationLookup(this.statusOf(entry, entry.state)),
        },
      );
      if (terminal.kind !== 'committed') {
        if (terminal.kind === 'uncertain') {
          this.recordFailure(entry, terminal.error);
        }
        this.scheduleAdvance(entry);
        return;
      }
      entry.recordVersion = terminal.record.version;
      entry.terminalCommitted = true;
      this.publish(entry);
      this.scheduleAdvance(entry);
    })()
      .catch((error: unknown) =>
        this.recordFailure(entry, asOperationError(error, 'cleanup')),
      )
      .finally(() => {
        entry.commitInFlight = null;
      });
    entry.commitInFlight = task;
    return task;
  }

  /**
   * Resolve and release only after settled I/O and proved cleanup. The committed
   * resolution record is retained, so a local release refusal retries locally
   * instead of issuing a second durable resolve.
   */
  private async settleResolution(entry: OperationEntry): Promise<void> {
    if (
      entry.terminal === null ||
      !entry.terminalCommitted ||
      entry.finalized ||
      entry.resolveStarted ||
      entry.disposed ||
      entry.pinnedUnresolvable
    ) {
      return;
    }
    entry.resolveStarted = true;
    try {
      const backend = this.services.backend;
      if (
        backend !== null &&
        entry.claim !== null &&
        !entry.nativeReleaseProved
      ) {
        const observed = await backend
          .cleanup(entry.claim)
          .catch((error: unknown) =>
            uncertainCleanup(
              entry.cleanup.scope,
              asOperationError(error, 'cleanup'),
            ),
          );
        this.noteNativeCleanupProof(entry.nativeObservation, observed);
        this.mergeCleanup(entry, observed);
        await this.releaseNativeOwner(entry);
      }

      // lifecycle 5.1: a required output is complete only when it reached its
      // final offset. The worker's EOF fact can trail a committed natural exit
      // by a few milliseconds, and finalizing first closes the sinks, so the EOF
      // is then dropped for good: stdout keeps a null outputEofAt and
      // outputComplete stays false forever. Wait for it, bounded, before
      // finalizing. A cancel or deadline is not natural and never waits.
      if (
        !entry.cancelRequested &&
        entry.terminal?.cause?.kind === 'exited' &&
        !entry.finalizeAttempted &&
        !this.producerEndsObserved(entry)
      ) {
        entry.producerEndDeadline ??= performance.now() + PRODUCER_EOF_WAIT_MS;
        if (performance.now() < entry.producerEndDeadline) {
          this.scheduleAdvance(entry);
          return;
        }
      }

      // The finalization ATTEMPT is settled even when it fails; a sticky sink
      // failure must still be able to resolve after closure is proved.
      if (!entry.finalizeAttempted) {
        for (const item of entry.captures) {
          const finalized = await item.capture.finalizeSinks();
          if (!finalized.ok) {
            this.recordFailure(entry, finalized.error);
          }
          const snapshot = item.capture.snapshot();
          if (snapshot.failure !== null) {
            this.recordFailure(entry, snapshot.failure);
          }
        }
        entry.finalizeAttempted = true;
        entry.sinksFinalized = entry.captures.every(
          (item) => item.capture.snapshot().failure === null,
        );
      }
      // Sink closure comes after the finalization attempt and before the durable
      // resolve. Incomplete closure retains the operation and lease; a later
      // retry observes the cleared pending set.
      if (!entry.sinksClosed && entry.reservation !== null) {
        const closed = await entry.reservation.closeSinks();
        if (!closed.ok) {
          this.recordFailure(entry, closed.error);
          this.scheduleAdvance(entry);
          return;
        }
        entry.sinksPending = [...closed.value.pending];
        if (!closed.value.complete || closed.value.pending.length > 0) {
          this.scheduleAdvance(entry);
          return;
        }
        entry.sinksClosed = true;
      }
      // Resolution proves closed sinks and settled I/O, not output success.
      const settledIo =
        entry.terminalInputWrite !== 'pending' &&
        entry.captures.every((item) => item.capture.snapshot().pendingIo === 0);
      if (!settledIo || !entry.sinksClosed) {
        this.scheduleAdvance(entry);
        return;
      }
      if (!entry.cleanup.complete || entry.cleanup.certainty !== 'proved') {
        this.scheduleAdvance(entry);
        return;
      }
      if (!this.retirementFactsFinal(entry)) {
        this.scheduleAdvance(entry);
        return;
      }

      if (entry.shellStorage !== null && !entry.shellClean) {
        if (entry.shellPreparing) {
          this.scheduleAdvance(entry);
          return;
        }
        const proof = entry.nativeDispatched
          ? { kind: 'cleanup-proved' as const, cleanup: entry.cleanup }
          : { kind: 'never-dispatched' as const };
        const script = await entry.shell!.plan.cleanup(proof);
        if (script.pending) {
          this.scheduleAdvance(entry);
          return;
        }
        const storage = await entry.shellStorage.cleanup(
          entry.nativeDispatched
            ? { scriptAbsent: true, processCleanup: entry.cleanup }
            : { scriptAbsent: true, neverDispatched: true },
        );
        if (!storage.complete || storage.pending.length > 0) {
          this.scheduleAdvance(entry);
          return;
        }
        entry.shellClean = true;
        this.publish(entry);
      }

      if (entry.resolvedRecord === null) {
        if (entry.recordVersion === 0) {
          entry.pinnedUnresolvable = true;
          this.publish(entry);
          return;
        }
        const resolved = await this.services.admission.transition(
          {
            requestId: entry.requestId,
            version: entry.recordVersion,
            owner: entry.owner,
            workerIncarnation: entry.workerIncarnation,
          },
          {
            kind: 'resolve',
            lookup: operationLookup(this.statusOf(entry, entry.state)),
          },
        );
        if (resolved.kind !== 'committed') {
          if (resolved.kind === 'uncertain') {
            this.recordFailure(entry, resolved.error);
          }
          this.scheduleAdvance(entry);
          return;
        }
        entry.recordVersion = resolved.record.version;
        entry.resolvedRecord = resolved.record;
      }
      const record = entry.resolvedRecord;
      const released = await entry.reservation?.releaseAfterResolution(record);
      if (released !== undefined && !released.ok) {
        this.recordFailure(entry, released.error);
        this.scheduleAdvance(entry);
        return;
      }
      const lease = entry.lease;
      if (lease !== null) {
        try {
          lease.releaseAfterResolution({ kind: 'committed', record });
        } catch (error) {
          this.recordFailure(entry, asOperationError(error, 'cleanup'));
          this.scheduleAdvance(entry);
          return;
        }
      }
      entry.finalized = true;
      this.detachCell(entry);
      this.observeCleanupTiming(entry);
      entry.retireAt =
        record.lifecycleResolvedAt === null
          ? null
          : record.lifecycleResolvedAt +
            entry.limits.records.completedRetentionMs;
      this.publish(entry);
    } catch (error) {
      this.recordFailure(entry, asOperationError(error, 'cleanup'));
      this.scheduleAdvance(entry);
    } finally {
      if (!entry.finalized) {
        entry.resolveStarted = false;
      }
    }
  }

  private async advance(entry: OperationEntry): Promise<void> {
    return this.enqueue(entry, async () => {
      try {
        if (entry.disposed) {
          return;
        }
        if (
          entry.prepError !== null &&
          (!entry.submitted || entry.admissionRejection !== null)
        ) {
          await this.settleUnsubmitted(entry);
          return;
        }
        const backend = this.services.backend;
        if (
          entry.claim !== null &&
          !entry.nativeReleaseProved &&
          entry.exit !== null &&
          backend !== null &&
          this.cleanupQueryable(entry)
        ) {
          const facts = await backend.cleanup(entry.claim).catch(() => null);
          if (facts !== null) {
            this.noteNativeCleanupProof(entry.nativeObservation, facts);
            this.mergeCleanup(entry, facts);
          }
        }
        // lifecycle 5.1: a zero exit is a fact, not a terminal cause. A clean
        // exit whose required sink is merely blocked is not lost, and the
        // cancellation cleanup objective (5.4) is not a loss trigger: every
        // byte is retained and the operation stays non-terminal until
        // finalization completes, fails, or a cancel or deadline wins.
        const blocked =
          entry.terminal === null ? this.successBlocked(entry) : null;
        if (blocked !== null) this.traceBlocked(entry, blocked);
        if (entry.terminal === null && blocked === null) {
          let failure: OperationError | null = null;
          for (const item of entry.captures) {
            const finalized = await item.capture.finalizeSinks();
            if (!finalized.ok) {
              failure = finalized.error;
            }
          }
          if (failure !== null) {
            this.recordFailure(entry, failure);
            this.latch(entry, 'failed', { kind: 'resource', error: failure });
          } else {
            entry.sinksFinalized = true;
            this.latch(entry, 'succeeded', {
              kind: 'exited',
              exitCode: 0,
              signal: null,
              coreDump: false,
            });
          }
        }
        if (entry.terminal !== null) {
          await this.commitTerminal(entry);
          if (entry.terminalCommitted) {
            await this.settleResolution(entry);
          }
        } else if (
          entry.exit !== null &&
          (performance.now() < entry.cleanupDeadline ||
            // Past the objective the poll continues only while a query can
            // still change the census it is refreshing.
            (this.ownsDetachedDescendant(entry) &&
              this.cleanupQueryable(entry)))
        ) {
          this.scheduleAdvance(entry);
        }
      } catch (error) {
        this.recordFailure(entry, asOperationError(error, 'cleanup'));
      }
    });
  }

  /**
   * Trace the first fact still blocking success, once per clause transition.
   * Development-only: it observes state and never decides anything.
   */
  private traceBlocked(entry: OperationEntry, clause: string): void {
    const trace = this.services.trace;
    if (trace === undefined) return;
    if (this.blockedTrace.get(entry.operationId) === clause) return;
    this.blockedTrace.set(entry.operationId, clause);
    const consumer = entry.pipelineConsumer?.snapshot();
    // A relay block is a policy verdict: name the settlement fact it refuses so
    // the frame order is visible instead of inferred.
    const relays =
      consumer === undefined
        ? null
        : consumerRelayBlocked(consumer, entry.pipelinePlan!.stages.length, {
            exits: entry.stageExits,
            cleanup: entry.cleanup,
          });
    trace({
      t: 'advance-blocked',
      operationId: entry.operationId,
      clause,
      exit:
        entry.exit === null
          ? null
          : [entry.exit.exitCode, entry.exit.signal, entry.exit.certainty],
      stages: [...entry.stageExits.keys()].sort((left, right) => left - right),
      relays: consumer?.settlements.length ?? null,
      relayBlocked: relays,
      retirements: (consumer?.retirements ?? []).map((decision) => [
        decision.sequence,
        decision.cutConsumerStageIndex,
        decision.atNativeMs,
      ]),
      settlements: (consumer?.settlements ?? []).map((fact) => [
        fact.edgeIndex,
        fact.state,
        fact.error === null ? null : fact.error.code,
        fact.retainedBytes,
        fact.discarded.length,
        fact.writtenPrefix,
        fact.readPrefix,
        fact.atNativeMs,
      ]),
      closures: (consumer?.closures ?? []).map((fact) => [
        fact.edgeIndex,
        fact.atNativeMs,
      ]),
      stops: (consumer?.stops ?? []).map((stop) => [
        stop.stageIndex,
        stop.status,
      ]),
      producerEnds: [
        entry.producerEnd.stdout?.kind ?? null,
        entry.producerEnd.stderr?.kind ?? null,
        entry.producerEnd.terminal?.kind ?? null,
      ],
      failures: entry.failures.map((error) => `${error.phase}:${error.code}`),
      cleanup: [
        entry.cleanup.complete,
        entry.cleanup.certainty,
        entry.cleanup.pending.length,
      ],
      captures: entry.captures.map((item) => {
        const snapshot = item.capture.snapshot();
        const end = snapshot.producerEnd;
        return [
          item.name,
          snapshot.failure?.code ?? null,
          snapshot.pendingIo,
          end?.kind ?? null,
          end?.kind === 'eof' ? end.finalOffset : null,
          snapshot.status.counters.accepted,
        ];
      }),
    });
  }

  /**
   * The first fact that still prevents a success terminal, named so a stuck
   * drain is observable. Null means every success predicate already holds.
   */
  private successBlocked(entry: OperationEntry): string | null {
    if (
      entry.terminalStreams !== null &&
      entry.terminalSnapshot?.decision?.cause !== 'exited'
    )
      return 'terminal-decision';
    if (entry.terminalStreams !== null && entry.terminalInputWrite !== 'idle')
      return 'terminal-input';
    const consumer = entry.pipelineConsumer?.snapshot();
    if (
      consumer !== undefined &&
      consumerRelayBlocked(consumer, entry.pipelinePlan!.stages.length, {
        exits: entry.stageExits,
        cleanup: entry.cleanup,
      }) !== null
    )
      return 'relays';
    if (entry.pipelinePlan !== null) {
      for (const stage of entry.pipelinePlan.stages) {
        const fact = entry.stageExits.get(stage.index);
        const succeeded =
          consumer !== undefined
            ? consumerStageSucceeded(consumer, stage.index, fact)
            : fact !== undefined &&
              fact.certainty === 'proved' &&
              fact.exitCode === 0 &&
              fact.signal === null &&
              !fact.terminated;
        if (!succeeded) return `stage-${stage.index}`;
      }
    }
    const exit = entry.exit;
    if (exit === null) return 'no-exit';
    if (exit.certainty !== 'proved') return 'exit-uncertain';
    if (exit.exitCode !== 0 || exit.signal !== null) return 'exit-failed';
    if (
      entry.terminalStreams !== null
        ? entry.producerEnd.terminal?.kind !== 'eof'
        : entry.producerEnd.stdout === null ||
          entry.producerEnd.stderr === null ||
          entry.producerEnd.stdout.kind !== 'eof' ||
          entry.producerEnd.stderr.kind !== 'eof'
    )
      return 'producer-end';
    const failure = entry.failures.find(
      (error) =>
        error.phase === 'write' ||
        error.phase === 'artifact' ||
        error.phase === 'cleanup',
    );
    if (failure !== undefined) return `failure-${failure.phase}`;
    if (!entry.cleanup.complete) return 'cleanup-incomplete';
    if (entry.cleanup.certainty !== 'proved') return 'cleanup-uncertain';
    for (const item of entry.captures) {
      const snapshot = item.capture.snapshot();
      if (snapshot.failure !== null) return `capture-${item.name}-failure`;
      if (snapshot.pendingIo !== 0) return `capture-${item.name}-pending-io`;
      const end = snapshot.producerEnd;
      if (end?.kind !== 'eof') return `capture-${item.name}-no-eof`;
      if (end.finalOffset !== snapshot.status.counters.accepted)
        return `capture-${item.name}-final-offset`;
    }
    return null;
  }

  /**
   * Whether every required output direction reported its producer end.
   *
   * A terminal channel has one combined output; a byte operation or graph has
   * one capture per output direction, and only those captures are required.
   */
  private producerEndsObserved(entry: OperationEntry): boolean {
    if (entry.terminalStreams !== null) {
      return entry.producerEnd.terminal?.kind === 'eof';
    }
    return entry.captures.every(
      (item) => item.capture.snapshot().producerEnd?.kind === 'eof',
    );
  }

  /**
   * Whether a cleanup query can still change this operation's stored facts. The
   * poll past the cleanup objective uses the same predicate as the query it
   * relies on, so it can never keep rescheduling with nothing left to learn.
   */
  private cleanupQueryable(entry: OperationEntry): boolean {
    return !entry.cleanup.complete || entry.cleanup.certainty !== 'proved';
  }

  /**
   * Whether the latest census reports an owned descendant outside the process
   * groups, or could not count at all. Such an operation is not settled by
   * elapsed time: its cleanup can only be proved once that descendant is gone,
   * so its census has to keep being refreshed after the cleanup objective
   * expired. An unfinished census keeps polling because unknown is not zero,
   * and a later census may still recover the answer.
   */
  private ownsDetachedDescendant(entry: OperationEntry): boolean {
    const detached = entry.cleanup.descendants?.detachedUncertain;
    return detached === undefined ? false : detached === null || detached > 0;
  }

  private scheduleAdvance(entry: OperationEntry): void {
    if (entry.disposed || entry.finalized || entry.advanceScheduled) {
      return;
    }
    entry.advanceScheduled = true;
    // While the operation owns a live descendant, or its census could not
    // count, the refresh takes the same backoff the resolution loop uses, so an
    // escape that outlives the cleanup objective costs a poll per second
    // rather than a hundred. Any changed census resets it, so the final zero is
    // seen promptly.
    const backedOff =
      entry.terminalCommitted || this.ownsDetachedDescendant(entry);
    const delay = backedOff ? entry.resolutionRetryMs : 10;
    if (backedOff) entry.resolutionRetryMs = Math.min(1_000, delay * 2);
    const timer = setTimeout(() => {
      entry.advanceScheduled = false;
      void this.advance(entry);
    }, delay);
    timer.unref();
  }

  /**
   * Record the durable version an admission owner just published. A terminal
   * that had to be pinned because no record existed can now be committed: the
   * pin only ever meant "no record yet", never "never resolvable".
   */
  private noteRecordVersion(entry: OperationEntry, version: number): void {
    entry.recordVersion = version;
    if (version > 0 && entry.pinnedUnresolvable) {
      entry.pinnedUnresolvable = false;
      this.scheduleAdvance(entry);
    }
  }

  /**
   * A cancelled cause carries the native escalation behind its termination
   * predicate, converted from the worker's monotonic clock to broker ISO time.
   * The cause identity is never rewritten by a late escalation.
   */
  private terminalCauseOf(entry: OperationEntry): TerminalCause | null {
    const cause = entry.terminal?.cause ?? null;
    if (cause === null || cause.kind !== 'cancelled') return cause;
    const fact = entry.escalation ?? null;
    if (fact === null) return cause;
    const at = (native: number): Iso8601 | null =>
      native === 0
        ? null
        : isoAfter(entry.admissionIso, native - entry.admissionNativeAnchor);
    return {
      ...cause,
      escalation: {
        gracefulAction: fact.gracefulAction,
        gracefulDetail: fact.gracefulDetail,
        requestedAt: at(fact.requestedAtNativeMs),
        inputClosedAt: at(fact.inputClosedAtNativeMs),
        discardedBytes: fact.discardedBytes,
        forcedAt: at(fact.forcedAtNativeMs),
        forcedScope: fact.forcedScope,
        // A worker that observed completion states the instant; otherwise the
        // broker's own proved-cleanup observation is the only honest one.
        cleanupCompletedAt:
          entry.terminalStreams !== null &&
          entry.cleanup.scope !== 'job' &&
          fact.forcedAtNativeMs === 0 &&
          entry.exit?.certainty !== 'proved'
            ? null
            : fact.cleanupCompletedAtNativeMs === 0
              ? entry.cleanupCompletedIso
              : at(fact.cleanupCompletedAtNativeMs),
      },
    };
  }

  /** Latest authoritative cleanup observation; a fresh observation replaces it. */
  private mergeCleanup(entry: OperationEntry, facts: CleanupFacts): boolean {
    // A late observation from a retired native owner cannot undo its exact
    // release proof. Captured output has its own independent settlement barrier.
    const escalationChanged =
      facts.escalation !== undefined &&
      JSON.stringify(entry.escalation) !== JSON.stringify(facts.escalation);
    if (escalationChanged) entry.escalation = facts.escalation;
    if (entry.nativeReleaseProved) return escalationChanged;
    // A proved complete cleanup is itself an empty owned scope, so a release
    // answer that carries no predicate breakdown still marks the tree exit.
    if (
      (facts.predicates?.ownedScope === 'empty' ||
        (facts.complete &&
          facts.certainty === 'proved' &&
          facts.pending.length === 0)) &&
      entry.milestones.treeExitAt === null
    )
      entry.milestones.treeExitAt = new Date().toISOString();
    const scope = facts.scope ?? entry.cleanup.scope;
    // A scope-only answer cannot unsay a census an earlier observation
    // reported, so a record without one keeps the one already stored.
    const descendants = facts.descendants ?? entry.cleanup.descendants;
    const sameDescendants =
      entry.cleanup.descendants === undefined || descendants === undefined
        ? entry.cleanup.descendants === descendants
        : entry.cleanup.descendants.detachedUncertain ===
          descendants.detachedUncertain;
    entry.cleanupObservedAt = performance.now();
    if (facts.complete && entry.cleanupCompletedIso === null) {
      entry.cleanupCompletedIso = new Date().toISOString();
    }
    if (
      entry.cleanup.scope === scope &&
      entry.cleanup.complete === facts.complete &&
      entry.cleanup.certainty === facts.certainty &&
      entry.cleanup.pending.length === facts.pending.length &&
      entry.cleanup.pending.every(
        (pending, index) => pending === facts.pending[index],
      ) &&
      sameDescendants
    )
      return escalationChanged;
    entry.resolutionRetryMs = 10;
    entry.cleanup = {
      scope,
      complete: facts.complete,
      certainty: facts.certainty,
      pending: [...facts.pending],
      // An observation that omits the four leaves cannot disprove the ones an
      // earlier observation reported: dropping them made cleanupPredicates
      // null on a settled status whenever a scope-only answer arrived last. But
      // it cannot keep a leaf the new completion contradicts either: a proved
      // completion merged beside an earlier `pending` pair is exactly the
      // inconsistency this breakdown exists to prevent.
      ...(facts.predicates === undefined
        ? entry.cleanup.predicates === undefined
          ? {}
          : {
              predicates: this.composePredicates(
                entry.cleanup.predicates,
                facts,
              ),
            }
        : { predicates: facts.predicates }),
      ...(descendants === undefined ? {} : { descendants }),
    };
    for (const item of entry.captures) {
      void item.capture
        .updateCleanup({
          scope: entry.cleanup.scope,
          complete: entry.cleanup.complete,
        })
        .catch(() => undefined);
    }
    return true;
  }

  /**
   * The leaves a settled observation can keep. `termination` is the operation's
   * own observation and is never rewritten; the other three are what a proved
   * completion establishes, so a completion merged over an earlier `pending`
   * pair upgrades them instead of standing beside it. An unproved or incomplete
   * observation changes nothing.
   */
  private composePredicates(
    stored: NonNullable<OperationStatus['cleanupPredicates']>,
    facts: CleanupFacts,
  ): NonNullable<OperationStatus['cleanupPredicates']> {
    if (!facts.complete || facts.certainty !== 'proved') return stored;
    return {
      termination: stored.termination,
      ownedScope: 'empty',
      pendingIo: 'none',
      finalization: 'complete',
    };
  }

  // ---- retention, bootstrap cleanup and disposal -----------------------

  expireRetained(): number {
    const now = this.services.admission.retryTimestamp();
    let retired = 0;
    for (const entry of [...this.entries.values()]) {
      if (entry.retireAt === null || now < entry.retireAt) {
        continue;
      }
      this.forget(entry);
      retired += 1;
    }
    if (retired > 0) {
      void this.services.output.expireCaptures().catch(() => undefined);
    }
    return retired;
  }

  /** One in-flight release per actual owner; resolved count is real. */
  reconcileBootstrap(): Promise<number> {
    const owners = [...this.bootstrapClaims.keys()];
    let resolved = 0;
    return (async () => {
      for (const operationId of owners) {
        if (await this.releaseBootstrapOwner(operationId)) {
          resolved += 1;
        }
      }
      return resolved;
    })();
  }

  async reconcile(): Promise<{
    expired: number;
    retained: number;
    pendingBootstrap: number;
    finalized: number;
    resolvedBootstrap: number;
  }> {
    const expired = this.expireRetained();
    const resolvedBootstrap = await this.reconcileBootstrap();
    return {
      expired,
      retained: this.entries.size,
      pendingBootstrap: this.bootstrapClaims.size,
      finalized: [...this.entries.values()].filter((entry) => entry.finalized)
        .length,
      resolvedBootstrap,
    };
  }

  /** Pure selected cached rows; never acquires a clock, native owner or proof. */
  diagnosticNativeOperations(
    selector?: NativeDiagnosticOwner,
  ): NativeDiagnosticObservation<readonly NativeOperationCleanupObservation[]> {
    const subjects = new Map<string, OperationNativeObservation>();
    for (const held of this.bootstrapClaims.values())
      subjects.set(held.observation.operationId, held.observation);
    for (const entry of this.entries.values())
      subjects.set(entry.operationId, entry.nativeObservation);
    const rows: NativeOperationCleanupObservation[] = [];
    for (const subject of subjects.values()) {
      if (
        selector !== undefined &&
        (subject.owner.sessionId !== selector.sessionId ||
          subject.owner.generation !== selector.generation)
      )
        continue;
      let ageMs: number | null = null;
      if (
        subject.requested &&
        subject.firstIntentAt !== null &&
        subject.clock !== null
      ) {
        try {
          const now = subject.clock();
          if (Number.isFinite(now) && now >= subject.firstIntentAt)
            ageMs = now - subject.firstIntentAt;
        } catch {
          /* Missing clock proof stays unknown. */
        }
      }
      rows.push({
        owner: { ...subject.owner },
        operationId: subject.operationId,
        requested: subject.requested,
        nativeProved: subject.proved,
        ageMs,
        objectiveMs: subject.objectiveMs,
      });
    }
    return { available: true, value: rows };
  }

  private diagnosticTimingStart(): number | null {
    try {
      if (this.services.diagnostics?.timing === undefined) return null;
      const now = this.diagnosticClock();
      return Number.isFinite(now) && now >= 0 ? now : null;
    } catch {
      return null;
    }
  }

  private observeTiming(
    stage: 'launch' | 'cleanup',
    start: number | null,
    owner: DiagnosticOwnerTag,
  ): void {
    if (start === null) return;
    try {
      const end = this.diagnosticClock();
      if (!Number.isFinite(end) || end < start) return;
      this.services.diagnostics?.timing?.(stage, end - start, {
        sessionId: owner.sessionId,
        generation: owner.generation,
      });
    } catch {
      // An unavailable clock or observer cannot change the owning lifecycle.
    }
  }

  /** Host backend invocation through settlement, including transport; not native creation time. */
  private measureLaunchCall(
    entry: OperationEntry,
    invoke: () => Promise<void>,
  ): Promise<void> {
    const start = this.diagnosticTimingStart();
    try {
      const pending = invoke();
      if (start !== null)
        void pending.then(
          () => {
            this.observeTiming('launch', start, entry.owner);
          },
          () => {
            this.observeTiming('launch', start, entry.owner);
          },
        );
      // Keep the original promise and its lifecycle settlement ordering.
      return pending;
    } catch (error) {
      this.observeTiming('launch', start, entry.owner);
      throw error;
    }
  }

  /** Whole operation ownership ends only after native, host and durable settlement. */
  private observeCleanupTiming(entry: OperationEntry): void {
    try {
      const observed = entry.nativeObservation;
      if (
        !entry.finalized ||
        !observed.requested ||
        observed.cleanupTimingFinished ||
        !observed.proved ||
        !entry.cleanup.complete ||
        entry.cleanup.certainty !== 'proved' ||
        entry.cleanup.pending.length > 0 ||
        entry.allocationPending ||
        this.bootstrapClaims.has(entry.operationId) ||
        (entry.claim !== null && !entry.nativeReleaseProved) ||
        !entry.sinksClosed ||
        entry.sinksPending.length > 0 ||
        !entry.shellClean ||
        entry.terminalInputWrite === 'pending' ||
        entry.captures.some((item) => item.capture.snapshot().pendingIo > 0) ||
        (entry.submitted &&
          entry.admissionRejection === null &&
          entry.resolvedRecord === null)
      )
        return;
      observed.cleanupTimingFinished = true;
      this.observeTiming(
        'cleanup',
        observed.hostCleanupStartedAt,
        observed.owner,
      );
    } catch {
      // Omit an unproved interval; never turn observation into release authority.
    }
  }

  private noteNativeCleanupIntent(
    observation: OperationNativeObservation,
  ): void {
    if (observation.requested) return;
    observation.requested = true;
    observation.hostCleanupStartedAt = this.diagnosticTimingStart();
    if (observation.clock === null) return;
    try {
      const now = observation.clock();
      if (Number.isFinite(now) && now >= 0) observation.firstIntentAt = now;
    } catch {
      /* Keep the first intent even when its age is unavailable. */
    }
  }

  private observeNativeRevocation(
    entry: OperationEntry,
    signal: AbortSignal,
  ): void {
    const requested = () => {
      this.noteNativeCleanupIntent(entry.nativeObservation);
      // A revocation is one of the contract's own stop causes, so what the
      // operation still owns -- including a descendant that left its group --
      // is stopped here rather than left to a release that only reports it.
      this.requestOwnedCleanup(entry);
    };
    if (signal.aborted) {
      requested();
      return;
    }
    signal.addEventListener('abort', requested, { once: true });
    entry.unsubscribers.push(() =>
      signal.removeEventListener('abort', requested),
    );
  }

  private noteNativeCleanupProof(
    observation: OperationNativeObservation,
    facts: CleanupFacts,
  ): void {
    if (
      facts.complete &&
      facts.certainty === 'proved' &&
      facts.pending.length === 0
    )
      observation.proved = true;
  }

  diagnostics(): {
    closing: boolean;
    retained: number;
    finalized: number;
    pendingBootstrap: number;
    pinnedUnresolvable: number;
    outstandingCleanup: ReadonlyArray<{
      operationId: string;
      facts: CleanupFacts;
    }>;
  } {
    const outstanding: Array<{ operationId: string; facts: CleanupFacts }> = [];
    for (const [operationId, held] of this.bootstrapClaims) {
      if (held.facts !== null) {
        outstanding.push({ operationId, facts: held.facts });
      }
    }
    for (const entry of this.entries.values()) {
      if (
        entry.claim !== null &&
        (!entry.cleanup.complete || entry.cleanup.certainty !== 'proved') &&
        entry.cleanup.pending.length > 0
      ) {
        outstanding.push({
          operationId: entry.operationId,
          facts: entry.cleanup,
        });
      }
    }
    return {
      closing: this.closing,
      retained: this.entries.size,
      finalized: [...this.entries.values()].filter((entry) => entry.finalized)
        .length,
      pendingBootstrap: this.bootstrapClaims.size,
      pinnedUnresolvable: [...this.entries.values()].filter(
        (entry) => entry.pinnedUnresolvable,
      ).length,
      outstandingCleanup: outstanding,
    };
  }

  /**
   * Frozen subject source for the upgrade drain. Capture is synchronous and
   * detached; cancellation uses this broker's existing request path, never a
   * session lookup or generation-wide revoke. The controller owns decisions and
   * passes its identity/version, which makes a repeated same-target request
   * idempotent. This hook never releases an operation's resources.
   */
  drainSource(): DrainSubjectSource {
    const source: DrainSubjectSource = {
      producer: 'managed',
      capture: () => this.captureDrainTargets(),
      cancelCaptured: (target, authority) =>
        this.cancelCapturedDrainTarget(target, authority),
      observeCaptured: (target) => this.observeCapturedDrainTarget(target),
    };
    return Object.freeze(source);
  }

  private captureDrainTargets(): readonly DrainTarget[] {
    const targets: DrainTarget[] = [];
    for (const entry of this.entries.values()) {
      if (entry.disposed || entry.finalized) continue;
      targets.push(this.drainTargetFor(entry));
    }
    return targets;
  }

  private drainTargetFor(entry: OperationEntry): DrainTarget {
    return {
      producer: 'managed',
      kind: entry.kind,
      operationId: entry.operationId,
      requestId: entry.requestId,
      owner: { ...entry.owner },
      workerIncarnation: entry.workerIncarnation,
    };
  }

  private sameDrainTarget(left: DrainTarget, right: DrainTarget): boolean {
    return (
      left.producer === right.producer &&
      left.kind === right.kind &&
      left.operationId === right.operationId &&
      left.requestId === right.requestId &&
      left.owner.hostId === right.owner.hostId &&
      left.owner.brokerInstance === right.owner.brokerInstance &&
      left.owner.sessionId === right.owner.sessionId &&
      left.owner.generation === right.owner.generation &&
      (right.workerIncarnation === null ||
        left.workerIncarnation === right.workerIncarnation)
    );
  }

  private drainTargetUnavailable(
    target: DrainTarget,
    reason: Extract<DrainTargetObservation, { kind: 'unavailable' }>['reason'],
  ): DrainTargetObservation {
    return { kind: 'unavailable', target, reason };
  }

  private observeCapturedDrainTarget(
    target: DrainTarget,
  ): DrainTargetObservation {
    if (
      target.producer !== 'managed' ||
      !isRequestId(target.requestId) ||
      !isOwner(target.owner)
    )
      return this.drainTargetUnavailable(target, 'identity-mismatch');
    const entry = this.entries.get(target.operationId);
    if (entry !== undefined) {
      if (entry.disposed)
        return this.drainTargetUnavailable(target, 'proof-unavailable');
      const live = this.drainTargetFor(entry);
      if (!this.sameDrainTarget(live, target))
        return this.drainTargetUnavailable(target, 'identity-mismatch');
      // The controller freezes the exact captured target key. A null captured
      // incarnation may hand off to the entry's launch incarnation, but the
      // observation must still name the frozen identity, not a relabeled one.
      return {
        kind: 'observed',
        target: this.detachedDrainTarget(target),
        state: entry.state,
        terminal: entry.terminal?.terminal ?? null,
        lifecycleResolved: entry.finalized,
        cleanup: {
          complete: entry.cleanup.complete,
          certainty: entry.cleanup.certainty,
          scope: entry.cleanup.scope,
        },
      };
    }
    const completed = this.completedDrainObservations.get(target.operationId);
    if (completed === undefined)
      return this.drainTargetUnavailable(target, 'owner-missing');
    if (!this.sameDrainTarget(completed.target, target))
      return this.drainTargetUnavailable(target, 'identity-mismatch');
    // Detach every mutable branch: the cached proof must not share its target,
    // owner object or cleanup facts with a caller-visible observation.
    return {
      kind: 'observed',
      target: this.detachedDrainTarget(target),
      state: completed.state,
      terminal: completed.terminal,
      lifecycleResolved: completed.lifecycleResolved,
      cleanup: { ...completed.cleanup },
    };
  }

  private detachedDrainTarget(target: DrainTarget): DrainTarget {
    return {
      producer: target.producer,
      kind: target.kind,
      operationId: target.operationId,
      requestId: target.requestId,
      owner: { ...target.owner },
      workerIncarnation: target.workerIncarnation,
    };
  }

  private drainCancellationUnavailable(
    code: DrainFailure['code'],
    message: string,
  ): DrainCancellationResult {
    return {
      kind: 'unavailable',
      error: {
        code,
        phase: 'drain',
        message,
        retryable: false,
        certainty: 'proved',
        retained: null,
      },
    };
  }

  private async cancelCapturedDrainTarget(
    target: DrainTarget,
    authority: DrainCancellationAuthority,
  ): Promise<DrainCancellationResult> {
    if (
      target.producer !== 'managed' ||
      typeof target.operationId !== 'string' ||
      target.operationId.length === 0 ||
      target.operationId.length > 256 ||
      !isRequestId(target.requestId) ||
      !isOwner(target.owner)
    )
      return this.drainCancellationUnavailable(
        'OPERATION_NOT_OWNED',
        'The captured target is not a structurally valid managed subject.',
      );
    const entry = this.entries.get(target.operationId);
    if (entry === undefined) {
      const completed = this.completedDrainObservations.get(target.operationId);
      return completed !== undefined &&
        this.sameDrainTarget(completed.target, target)
        ? { kind: 'already-resolved' }
        : this.drainCancellationUnavailable(
            'OPERATION_UNKNOWN',
            'No live or retained managed ownership matches the captured target.',
          );
    }
    const live = this.drainTargetFor(entry);
    if (!this.sameDrainTarget(live, target))
      return this.drainCancellationUnavailable(
        'OPERATION_NOT_OWNED',
        'The captured target does not match the live owner.',
      );
    if (authority.identity.brokerInstance !== entry.owner.brokerInstance)
      return this.drainCancellationUnavailable(
        'SESSION_WRONG_BROKER',
        'The drain authority belongs to another broker instance.',
      );
    if (entry.finalized) return { kind: 'already-resolved' };
    if (entry.terminal !== null) {
      // Terminal does not imply cleanup or durable resolution. Ask the same
      // owning cleanup path to retry its settlement; no cancel intent is
      // recorded and this hook releases nothing itself.
      this.requestOwnedCleanup(entry);
      return { kind: 'already-resolved' };
    }
    const previous = entry.drainCancel;
    if (previous !== null) {
      return previous.drainId === authority.identity.drainId &&
        previous.decisionVersion === authority.decisionVersion
        ? { kind: 'already-requested' }
        : this.drainCancellationUnavailable(
            'DRAIN_EPOCH_STALE',
            'Another drain decision already owns this cancellation.',
          );
    }
    entry.drainCancel = {
      drainId: authority.identity.drainId,
      decisionVersion: authority.decisionVersion,
    };
    const alreadyRequested = entry.cancelRequested;
    this.requestCancellation(entry);
    return { kind: alreadyRequested ? 'already-requested' : 'requested' };
  }

  private recordCompletedDrainObservation(entry: OperationEntry): void {
    if (!entry.finalized) return;
    const capacity = Math.max(
      1,
      Math.trunc(entry.limits.operations.activeGlobal),
    );
    while (this.completedDrainObservations.size >= capacity) {
      const oldest = this.completedDrainObservations.keys().next().value;
      if (oldest === undefined) break;
      this.completedDrainObservations.delete(oldest);
    }
    this.completedDrainObservations.set(entry.operationId, {
      kind: 'observed',
      target: this.drainTargetFor(entry),
      state: entry.state,
      terminal: entry.terminal?.terminal ?? null,
      lifecycleResolved: true,
      cleanup: {
        complete: entry.cleanup.complete,
        certainty: entry.cleanup.certainty,
        scope: entry.cleanup.scope,
      },
    });
  }

  /**
   * Close intake synchronously, keep every unproved owner, and retry releases.
   * Repeated calls retry; an entry leaves only after proved cleanup and
   * resolution.
   */
  async dispose(): Promise<{
    released: number;
    pending: string[];
    outstandingCleanup: ReadonlyArray<{
      operationId: string;
      facts: CleanupFacts;
    }>;
  }> {
    this.closing = true;
    const deadline = performance.now() + this.defaultCleanupObjective();
    let released = 0;
    const pending: string[] = [];
    const entries = [...this.entries.values()];
    // Revoke every launch before awaiting one slow owner. In-flight admission
    // remains owned; its continuation records cancellation after commitment.
    for (const entry of entries) {
      if (!entry.finalized) {
        this.noteNativeCleanupIntent(entry.nativeObservation);
        entry.cancelRequested = true;
        entry.cancelRequestedAt ??= new Date().toISOString();
        entry.claim?.revoke({
          code: 'OPERATION_TERMINAL',
          phase: 'cleanup',
          message: 'The operation broker is closing.',
          retryable: false,
        });
      }
    }
    await Promise.all(
      entries.map(async (entry) => {
        // Bounded observation of registered lifecycle work.
        await Promise.race([entry.background, sleepUntil(deadline)]);
        if (entry.disposed) return;
        if (
          entry.recordVersion > 0 &&
          entry.terminal === null &&
          entry.terminalSnapshot?.decision == null
        ) {
          this.latch(entry, 'cancelled', {
            kind: 'cancelled',
            requestedAt: entry.cancelRequestedAt!,
          });
        }
        if (entry.claim !== null && !entry.nativeReleaseProved) {
          await Promise.race([
            this.releaseNativeOwner(entry),
            sleepUntil(deadline),
          ]);
        }
        if (
          (entry.terminal !== null || entry.exit !== null) &&
          !entry.finalized
        ) {
          await Promise.race([this.advance(entry), sleepUntil(deadline)]);
        }
        if (!entry.finalized) {
          pending.push(entry.operationId);
          return;
        }
        if (!entry.cleanup.complete || entry.cleanup.certainty !== 'proved') {
          pending.push(entry.operationId);
          return;
        }
        this.forget(entry);
        released += 1;
      }),
    );
    await Promise.all(
      [...this.bootstrapClaims.keys()].map(async (operationId) => {
        const resolved = await Promise.race([
          this.releaseBootstrapOwner(operationId),
          sleepUntil(deadline).then(() => false),
        ]);
        if (!resolved && this.bootstrapClaims.has(operationId)) {
          pending.push(operationId);
        }
      }),
    );
    const endpoints = this.services.endpoints ?? null;
    if (endpoints !== null) {
      const closed = await endpoints.dispose();
      for (const identity of closed.pending) pending.push(identity);
    }
    const copy = this.services.copy ?? null;
    if (copy !== null) {
      const disposed = await copy.dispose();
      for (const item of disposed.pending) pending.push(item);
    }
    if (this.services.pipes != null) {
      const disposed = await this.services.pipes.dispose();
      for (const item of disposed.pending) pending.push(item);
    }
    for (const held of this.services.shell?.pending() ?? [])
      pending.push('script:' + (held.operationId ?? held.reason));
    return {
      released,
      pending: [...new Set(pending)],
      outstandingCleanup: this.diagnostics().outstandingCleanup,
    };
  }

  private defaultCleanupObjective(): number {
    for (const entry of this.entries.values()) {
      return entry.limits.cancellation.cleanupObjectiveMs;
    }
    return 5_000;
  }

  /** One release per owned claim, shared across disposal and local settlement. */
  private releaseNativeOwner(entry: OperationEntry): Promise<boolean> {
    this.noteNativeCleanupIntent(entry.nativeObservation);
    if (entry.nativeReleaseProved) return Promise.resolve(true);
    if (entry.nativeReleaseInFlight !== null)
      return entry.nativeReleaseInFlight;
    if (this.bootstrapClaims.has(entry.operationId))
      return this.releaseBootstrapOwner(entry.operationId);
    const claim = entry.claim;
    const backend = this.services.backend;
    if (claim === null || backend === null) return Promise.resolve(false);
    const job = backend
      .release(claim)
      .catch((error: unknown) =>
        uncertainCleanup(
          entry.cleanup.scope,
          asOperationError(error, 'cleanup'),
        ),
      )
      .then((facts) => {
        this.noteNativeCleanupProof(entry.nativeObservation, facts);
        this.mergeCleanup(entry, facts);
        if (
          facts.complete &&
          facts.certainty === 'proved' &&
          facts.pending.length === 0
        ) {
          entry.nativeReleaseProved = true;
          this.settlePipelineRetirementEvidence(
            entry,
            'NATIVE_HANDLE_STALE',
            'Native pipeline ownership ended before reporting the retirement stop outcome.',
          );
        }
        this.publish(entry);
        this.scheduleAdvance(entry);
        return entry.nativeReleaseProved;
      })
      .finally(() => {
        entry.nativeReleaseInFlight = null;
      });
    entry.nativeReleaseInFlight = job;
    return job;
  }

  /** Retain the actual claim until a release proves complete. */
  private async releaseBootstrap(operationId: string): Promise<void> {
    await this.releaseBootstrapOwner(operationId);
  }

  /**
   * Release one actual bootstrap owner. Concurrent callers share the in-flight
   * promise; the latest facts stay visible and only proved closure removes it.
   */
  private releaseBootstrapOwner(operationId: string): Promise<boolean> {
    const held = this.bootstrapClaims.get(operationId);
    if (held === undefined) {
      return Promise.resolve(false);
    }
    this.noteNativeCleanupIntent(held.observation);
    // A late allocation may still add resources to this exact claim. Revocation
    // stops launch intent; the exact allocation must settle before release.
    const preparing = this.entries.get(operationId);
    if (preparing?.allocationPending === true) return Promise.resolve(false);
    if (held.release !== null) {
      return held.release;
    }
    const backend = this.services.backend;
    if (backend === null) {
      return Promise.resolve(false);
    }
    const task = (async (): Promise<boolean> => {
      const facts = await backend
        .release(held.claim)
        .catch((error: unknown) =>
          uncertainCleanup(null, asOperationError(error, 'cleanup')),
        );
      const current = this.bootstrapClaims.get(operationId);
      if (current === undefined || current !== held) {
        return false;
      }
      current.facts = facts;
      this.noteNativeCleanupProof(held.observation, facts);
      const live = this.entries.get(operationId);
      if (live !== undefined && !live.disposed) {
        this.mergeCleanup(live, facts);
        this.publish(live);
      }
      if (
        facts.complete &&
        facts.certainty === 'proved' &&
        facts.pending.length === 0
      ) {
        if (live !== undefined && live.claim === held.claim) {
          live.nativeReleaseProved = true;
          this.settlePipelineRetirementEvidence(
            live,
            'NATIVE_HANDLE_STALE',
            'Native pipeline ownership ended before reporting the retirement stop outcome.',
          );
        }
        this.bootstrapClaims.delete(operationId);
        return true;
      }
      return false;
    })().finally(() => {
      held.release = null;
    });
    held.release = task;
    return task;
  }

  private async retireEntry(entry: OperationEntry): Promise<void> {
    try {
      entry.lease?.rollbackUnsubmitted();
    } catch {
      // A submitted lease cannot roll back; the release path owns it instead.
    }
    await this.releaseBootstrap(entry.operationId);
    this.forget(entry);
  }

  private forget(entry: OperationEntry): void {
    this.clearPreparationDeadline(entry);
    entry.writeLedger?.dispose();
    this.recordCompletedDrainObservation(entry);
    entry.disposed = true;
    entry.cellDetach = null;
    for (const unsubscribe of entry.unsubscribers.splice(0)) {
      unsubscribe();
    }
    if (this.entries.get(entry.operationId) === entry) {
      this.entries.delete(entry.operationId);
    }
    if (this.pendingByRequest.get(entry.requestId) === entry) {
      this.pendingByRequest.delete(entry.requestId);
    }
    if (
      entry.provisional !== null &&
      !entry.submitted &&
      entry.preLaunchRefusal === null
    ) {
      // The row was never superseded: mark it lost rather than leave an
      // admitted record pointing at an owner nobody holds. A selected refusal
      // is handled by the refusal journal write.
      void this.services.admission
        .abandonProvisional?.(entry.requestId)
        .catch(() => undefined);
    }
    for (const resolve of entry.waiters) {
      resolve();
    }
    entry.waiters.clear();
  }

  /**
   * Resolve the provisional row as the refusal that stopped this start. The
   * durable service only rewrites a row the full admission has not superseded;
   * a superseded row belongs to a real launch and is left alone.
   */
  private async recordPreLaunchRefusal(
    entry: OperationEntry,
    refusal: OperationError,
  ): Promise<void> {
    if (entry.provisional === null || entry.preLaunchRefusal !== null) return;
    // A close or a cancel is not a refusal: that outcome has its own cause.
    if (refusal.code === 'OPERATION_TERMINAL') return;
    entry.preLaunchRefusal = refusal;
    // Keep settlement behind the journal write. An identical replay can use
    // the selected refusal while the live owner still holds the entry.
    await this.services.admission
      .refuseProvisional?.(entry.requestId, refusal)
      .catch(() => undefined);
  }

  // ---- helpers ---------------------------------------------------------

  private createProvisionalEntry(input: {
    operationId: string;
    kind: DrainTarget['kind'];
    requestId: RequestId;
    owner: Owner;
    configVersion: number;
    canonicalHash: string;
    cwd: string;
    limits: LimitSet;
    lifetime: Lifetime;
    deadlineMs: number;
    anchorIso: string;
    anchorMs: number;
    observationClock: (() => number) | null;
  }): OperationEntry {
    const nowIso = new Date().toISOString();
    return {
      operationId: input.operationId,
      kind: input.kind,
      requestId: input.requestId,
      owner: { ...input.owner },
      configVersion: input.configVersion,
      lifetime: input.lifetime,
      canonicalHash: input.canonicalHash,
      cwd: input.cwd,
      limits: input.limits,
      createdAtIso: nowIso,
      admissionIso: input.anchorIso,
      admissionNativeAnchor: input.anchorMs,
      deadlineMs: input.deadlineMs,
      nativeObservation: {
        owner: {
          sessionId: input.owner.sessionId,
          generation: input.owner.generation,
        },
        operationId: input.operationId,
        objectiveMs: input.limits.cancellation.cleanupObjectiveMs,
        clock: input.observationClock,
        requested: false,
        firstIntentAt: null,
        proved: false,
        hostCleanupStartedAt: null,
        cleanupTimingFinished: false,
      },
      terminalMode: false,
      shell: null,
      cmd: null,
      pipelinePlan: null,
      pipelineConfig: null,
      pipelineStreams: null,
      pipelineDeadline: null,
      pipelineConsumer: null,
      preparationTimer: null,
      stageExits: new Map(),
      stageLaunches: new Map(),
      shellStorage: null,
      shellPreparing: false,
      shellClean: true,
      nativeDispatched: false,
      normalized: null,
      resolvedProgram: null,
      claim: null,
      streams: null,
      terminalStreams: null,
      terminalConfig: null,
      terminalSnapshot: null,
      terminalCloseDeadlines: new Map(),
      terminalInputWrite: 'idle',
      reservation: null,
      captures: [],
      writeLedger: null,
      lease: null,
      prepared: deferred(),
      admissionSettled: deferred(),
      prepError: null,
      prepDone: false,
      allocationPending: false,
      prepublished: false,
      recordVersion: 0,
      settledRecord: null,
      provisionalWrite: null,
      provisional: null,
      preLaunchRefusal: null,
      retainedRecord: null,
      workerIncarnation: null,
      state: 'queued',
      terminal: null,
      exit: null,
      producerEnd: { stdout: null, stderr: null, terminal: null },
      cleanup: {
        scope: null,
        complete: false,
        // Nothing is proved before an observation arrives.
        certainty: 'uncertain',
        pending: [],
      },
      cleanupObservedAt: 0,
      cleanupCompletedIso: null,
      milestones: {
        processExitAt: null,
        treeExitAt: null,
        outputEofAt: { stdout: null, stderr: null },
      },
      failures: [],
      diagnosticOccurrences: [],
      diagnosticControlFailures: new Set(),
      admissionError: null,
      cancelRequested: false,
      cancelRequestedAt: null,
      drainCancel: null,
      deadlineObservedAt: null,
      cleanupDeadline: 0,
      nativeDeadlineMs: input.anchorMs + input.deadlineMs,
      deadlineAt: isoAfter(input.anchorIso, input.deadlineMs),
      startedAt: null,
      heartbeatAt: nowIso,
      version: 0,
      submitted: false,
      admissionRejection: null,
      nativeReleaseProved: false,
      nativeReleaseInFlight: null,
      terminalCommitted: false,
      commitInFlight: null,
      resolveStarted: false,
      producerEndDeadline: null,
      resolvedRecord: null,
      finalizeAttempted: false,
      sinksFinalized: false,
      sinksClosed: false,
      sinksPending: [],
      finalized: false,
      pinnedUnresolvable: false,
      advanceScheduled: false,
      resolutionRetryMs: 10,
      disposed: false,
      retireAt: null,
      background: Promise.resolve(),
      lifecycle: null,
      tail: Promise.resolve(),
      waiters: new Set(),
      unsubscribers: [],
      cellDetach: null,
    };
  }

  private captureFor(
    entry: OperationEntry,
    direction: 'stdout' | 'stderr' | number,
  ): OutputCapture | null {
    return (
      entry.captures.find((item) =>
        typeof direction === 'number'
          ? item.capture.stream.streamNumber === direction
          : item.name === direction,
      )?.capture ?? null
    );
  }

  private locate(
    session: string,
    operationId: string,
  ): Outcome<OperationEntry> {
    // The handle names one generation. A stale handle fails here, before any
    // operation state is read, with SESSION_GENERATION_STALE (API-01).
    const current = this.currentHandle(session);
    if (!current.ok) return { ok: false, error: current.error };
    const descriptor = current.result;
    const entry = this.entries.get(operationId);
    if (entry === undefined || entry.disposed) {
      return brokerFailure(
        'OPERATION_UNKNOWN',
        'lookup',
        'no live operation has this identity in this broker',
      );
    }
    if (
      entry.owner.hostId !== descriptor.hostId ||
      entry.owner.brokerInstance !== descriptor.brokerInstance ||
      entry.owner.sessionId !== descriptor.sessionId
    ) {
      return brokerFailure(
        'OPERATION_NOT_OWNED',
        'lookup',
        'the operation belongs to another session',
      );
    }
    if (entry.owner.generation !== descriptor.generation) {
      return brokerFailure(
        'SESSION_GENERATION_STALE',
        'lookup',
        'the operation belongs to another generation',
        { certainty: 'proved' },
      );
    }
    return { ok: true, value: entry };
  }

  /**
   * A terminal operation owns exactly one input lane and one combined output
   * lane, so a stream number outside that pair addresses a stream that cannot
   * exist, such as a separate stderr (API PTY-02.1). A lane that does exist but
   * is addressed with the wrong direction stays a STREAM_UNBOUND mismatch.
   */
  private terminalLaneRejection(
    entry: OperationEntry,
    selector: StreamSelector,
  ): OperationError | null {
    const streams = entry.terminalStreams;
    if (streams === null) return null;
    if (
      selector.streamNumber === streams.input.streamNumber ||
      selector.streamNumber === streams.output.streamNumber
    )
      return null;
    return brokerFailure(
      'ARGUMENT_INVALID',
      'admission',
      'The operation is a terminal: it has one input lane and one combined output lane and no separate stderr stream.',
      { dimension: 'selector', streamNumber: selector.streamNumber },
    ).error;
  }

  private resolveReadableStream(
    descriptor: SessionDescriptor,
    selector: StreamSelector,
  ): Outcome<StreamRef> {
    if (!('operation' in selector)) {
      return brokerFailure(
        'ENDPOINT_UNSUPPORTED',
        'read',
        'standalone endpoints are not implemented in this path',
        { capability: 'io.file.source' },
      );
    }
    const entry = this.entries.get(selector.operation);
    if (
      entry === undefined ||
      entry.disposed ||
      entry.owner.sessionId !== descriptor.sessionId
    ) {
      return brokerFailure(
        'OPERATION_UNKNOWN',
        'read',
        'no live operation has this identity',
      );
    }
    const match = entry.captures.find(
      (item) => item.capture.stream.streamNumber === selector.streamNumber,
    );
    if (match === undefined) {
      const lane = this.terminalLaneRejection(entry, selector);
      if (lane !== null) return { ok: false, error: lane };
      return brokerFailure(
        'STREAM_UNBOUND',
        'read',
        'the stream is not bound to this operation',
      );
    }
    return { ok: true, value: match.capture.stream };
  }

  private statusOf(
    entry: OperationEntry,
    state: OperationState,
  ): OperationStatus {
    // A cancelled operation never claims complete output, per stream or in
    // aggregate: the producer was stopped, so its last observed EOF is an
    // artifact of the kill, not the producer finishing. The rule lives here so
    // every reader of completeness sees one answer.
    const cancelled = entry.terminal?.cause?.kind === 'cancelled';
    const statuses = entry.captures.map((item) => ({
      ...item.capture.snapshot().status,
      ...(item.stageIndex === undefined ? {} : { stageIndex: item.stageIndex }),
      ...(cancelled ? { outputComplete: false } : {}),
    }));
    const streams: StatusStreamFacts[] = statuses.map((status) => ({
      ...(status.stageIndex === undefined
        ? {}
        : { stageIndex: status.stageIndex }),
      stream: status.stream,
      counters: status.counters,
      oldestReplayableOffset: status.oldestReplayableOffset,
      finalOffset: status.finalOffset,
      outputComplete: status.outputComplete,
      disposition: status.disposition,
      gaps: status.gaps,
      lineTiming: status.lineTiming,
      artifact: status.artifact,
    }));
    if (entry.terminalStreams !== null && statuses.length === 0) {
      // Allocation can outlive refused capture preparation while its exact
      // native owner is releasing. Preserve both known refs without implying
      // that a capture was opened, output ended, or the operation launched.
      streams.push({
        stream: entry.terminalStreams.output,
        counters: {
          accepted: 0,
          written: 0,
          peerRead: null,
          retained: 0,
          discarded: 0,
        },
        oldestReplayableOffset: null,
        finalOffset: null,
        outputComplete: false,
        disposition: 'complete',
        gaps: null,
        lineTiming: null,
        artifact: null,
      });
    }
    const stdin = entry.terminalStreams?.input ?? entry.streams?.stdin ?? null;
    if (stdin !== null && entry.terminalStreams !== null) {
      const input = entry.terminalSnapshot?.input;
      const host = entry.writeLedger?.counters();
      const native = input?.counters;
      streams.push({
        stream: stdin,
        counters: {
          accepted: Math.max(host?.accepted ?? 0, native?.accepted ?? 0),
          written: Math.max(host?.written ?? 0, native?.written ?? 0),
          peerRead: null,
          retained: host?.retained ?? 0,
          discarded: Math.max(host?.discarded ?? 0, native?.discarded ?? 0),
        },
        oldestReplayableOffset:
          entry.writeLedger?.oldestReplayableOffset ?? null,
        finalOffset:
          input?.fence?.finalOffset ??
          entry.writeLedger?.fencedFinalOffset ??
          null,
        outputComplete: input?.closed ?? false,
        disposition:
          (input?.counters.discarded ?? 0) > 0 ? 'discarded' : 'complete',
        gaps: input?.discarded ?? null,
        lineTiming: null,
        artifact: null,
      });
    } else if (stdin !== null && entry.writeLedger !== null) {
      streams.push({
        stream: stdin,
        counters: entry.writeLedger.counters(),
        oldestReplayableOffset: entry.writeLedger.oldestReplayableOffset,
        finalOffset: entry.writeLedger.fencedFinalOffset,
        outputComplete: entry.finalized,
        disposition: 'complete',
        gaps: null,
        lineTiming: null,
        artifact: null,
      });
    }
    const artifacts = statuses
      .map((status) => status.artifact)
      .filter((artifact): artifact is ArtifactReceipt => artifact !== null);
    const retainedEnd = statuses.reduce(
      (max, status) => Math.max(max, status.counters.accepted),
      0,
    );
    const nativeError =
      entry.failures.length === 0
        ? null
        : (entry.failures[entry.failures.length - 1] as OperationError);
    // One owner read per projection: a second read could observe a different
    // descriptor version and project contradictory fields into one status.
    const ownerDescriptor =
      this.services.registry.describeOwner?.(entry.owner) ?? null;
    return projectOperationStatus({
      version: entry.version,
      owner: entry.owner,
      workerIncarnation: entry.workerIncarnation,
      operationId: entry.operationId,
      requestId: entry.requestId,
      lifetime: entry.lifetime,
      state,
      terminal: entry.terminal?.terminal ?? null,
      terminalCause: this.terminalCauseOf(entry),
      secondaryErrors: entry.failures,
      cleanup: entry.shellClean
        ? entry.cleanup
        : {
            ...entry.cleanup,
            complete: false,
            pending: [...entry.cleanup.pending, 'script:' + entry.operationId],
          },
      outputComplete:
        statuses.length > 0 &&
        statuses.every((status) => status.outputComplete),
      streams,
      stages: this.stageStatuses(entry),
      ...(entry.pipelineConsumer === null
        ? {}
        : {
            retirements: entry.pipelineConsumer
              .snapshot()
              .retirements.map((fact) => ({
                sequence: fact.sequence,
                cutConsumerStageIndex: fact.cutConsumerStageIndex,
                edgeIndex: fact.edgeIndex,
                reason: fact.reason,
                affectedPrefix: [...fact.affectedPrefix],
                targets: fact.targets.map((target) => ({ ...target })),
                atNativeMs: fact.atNativeMs,
              })),
          }),
      startedAt: entry.startedAt,
      deadlineAt: entry.deadlineAt,
      expiresAt: ownerDescriptor?.expiresAt ?? null,
      heartbeatAt: entry.heartbeatAt,
      resolved: {
        program: entry.resolvedProgram,
        cwd: entry.normalized?.cwd ?? entry.cwd,
        envBaselineId: ownerDescriptor?.envBaselineId ?? '',
        engine: entry.cmd !== null ? 'cmd' : (entry.shell?.plan.engine ?? null),
        profile:
          entry.cmd !== null ? false : (entry.shell?.plan.profile ?? null),
        interactive:
          entry.cmd !== null ? false : (entry.shell?.plan.interactive ?? null),
        ...(entry.shell === null
          ? {}
          : {
              engineVersion: entry.shell.plan.engineVersion,
              decoder: entry.shell.plan.decoder,
            }),
        backend: this.services.nativeKind ?? 'node-reference',
        cleanupScope: entry.cleanup.scope,
      },
      retainedRange: retainedEnd === 0 ? null : { start: 0, end: retainedEnd },
      artifacts,
      nativeError,
      cleanupPredicates: entry.cleanup.predicates ?? null,
      descendants: entry.cleanup.descendants,
      milestones: entry.milestones,
    });
  }

  private stageStatuses(entry: OperationEntry): StageStatus[] {
    const plan = entry.pipelinePlan;
    if (plan === null) return [];
    const consumer = entry.pipelineConsumer?.snapshot();
    return plan.stages.map((stage) => {
      const fact = entry.stageExits.get(stage.index);
      const launch = entry.stageLaunches.get(stage.index);
      const stderr = entry.captures
        .find(
          (item) => item.name === 'stderr' && item.stageIndex === stage.index,
        )
        ?.capture.snapshot().status;
      const stdout = stage.stdoutExposed
        ? this.captureFor(entry, 'stdout')?.snapshot().status
        : undefined;
      const retirement =
        consumer === undefined
          ? undefined
          : projectStageRetirement(consumer, stage.index, fact);
      let terminal: StageStatus['terminal'] = null;
      if (fact !== undefined) {
        terminal =
          fact.certainty !== 'proved'
            ? 'lost'
            : fact.terminated
              ? entry.terminal?.terminal === 'timed_out' &&
                entry.pipelineDeadline?.source !== 'stage'
                ? 'timed_out'
                : entry.terminal?.terminal === 'cancelled'
                  ? 'cancelled'
                  : 'failed'
              : fact.exitCode === 0 && fact.signal === null
                ? 'succeeded'
                : 'failed';
      } else if (launch?.state === 'failed') terminal = 'failed';
      if (
        entry.terminal?.terminal === 'timed_out' &&
        entry.pipelineDeadline?.source === 'stage' &&
        entry.pipelineDeadline.stageIndices.includes(stage.index)
      )
        terminal = 'timed_out';
      if (
        retirement?.status === 'retired' &&
        fact !== undefined &&
        managedPipelineExit(consumer!, fact) &&
        terminal !== 'cancelled' &&
        terminal !== 'timed_out' &&
        !(fact.terminated && entry.terminal?.terminal === 'failed')
      )
        terminal = 'retired';
      return {
        index: stage.index,
        deadlineAt: isoAfter(
          entry.admissionIso,
          Math.min(
            entry.nativeDeadlineMs,
            stage.localDeadlineMs === null
              ? Infinity
              : entry.admissionNativeAnchor + stage.localDeadlineMs,
          ) - entry.admissionNativeAnchor,
        ),
        launch: launch?.state ?? (fact !== undefined ? 'launched' : 'pending'),
        launchError: launch?.error ?? null,
        state:
          terminal !== null ||
          fact !== undefined ||
          launch?.state === 'failed' ||
          launch?.state === 'not-launched'
            ? 'draining'
            : launch?.state === 'launched'
              ? 'running'
              : entry.state === 'queued'
                ? 'queued'
                : 'starting',
        terminal,
        ...(retirement === undefined ? {} : { retirement }),
        exitCode: fact?.exitCode ?? null,
        signal: fact?.signal ?? null,
        counters: {
          stdin:
            stage.index === 0 && entry.writeLedger !== null
              ? entry.writeLedger.counters().written
              : null,
          stdout: stdout?.counters.accepted ?? null,
          stderr: stderr?.counters.accepted ?? null,
        },
        gaps: stderr?.gaps ?? null,
        stderrArtifact: stderr?.artifact ?? null,
        cleanup: {
          scope: entry.cleanup.scope,
          complete: entry.cleanup.complete,
          certainty: entry.cleanup.certainty,
        },
      };
    });
  }

  private async outputWithin(
    entry: OperationEntry,
    render: RenderMode | undefined,
    remainingMs: number,
    maxEncodedBytes?: number,
    byteCursor?: ByteCursor,
  ): Promise<{ output?: BoundedOutput }> {
    if (remainingMs <= 0 || entry.captures.length === 0) {
      return {};
    }
    const preview = this.outputFor(entry, render, maxEncodedBytes, byteCursor);
    const outcome = await Promise.race<{ output?: BoundedOutput } | null>([
      preview,
      sleepUntil(performance.now() + remainingMs).then(() => null),
    ]);
    return outcome ?? {};
  }

  private async outputFor(
    entry: OperationEntry,
    render: RenderMode | undefined,
    maxEncodedBytes?: number,
    byteCursor?: ByteCursor,
  ): Promise<{ output?: BoundedOutput }> {
    if (entry.captures.length === 0) {
      return {};
    }
    try {
      const preview = await this.services.output.preview({
        cursors: entry.captures.map((item) => ({
          stream: item.capture.stream,
          cursor:
            entry.pipelinePlan === null
              ? (byteCursor?.[item.name] ?? 0)
              : (byteCursor?.streams?.[
                  String(item.capture.stream.streamNumber)
                ] ?? 0),
          ...(item.stageIndex === undefined
            ? {}
            : { stageIndex: item.stageIndex }),
        })),
        render: render ?? 'raw',
        maxBytes: entry.limits.bytes.modelPreviewDefault,
        maxEstimatedTokens: entry.limits.bytes.modelPreviewTokenBudget,
        // Remaining budget AFTER the reply's mandatory parts (output-contract
        // PreviewRequest.maxEncodedBytes), never the raw ceiling when known.
        maxEncodedBytes: Math.max(
          0,
          Math.min(
            entry.limits.managed.resultMaxBytes,
            maxEncodedBytes ?? entry.limits.managed.resultMaxBytes,
          ),
        ),
      });
      return preview.ok ? { output: preview.value } : {};
    } catch {
      return {};
    }
  }

  private cursorOf(entry: OperationEntry): ByteCursor {
    const cursor: ByteCursor = {};
    if (entry.pipelinePlan !== null) cursor.streams = {};
    for (const item of entry.captures) {
      const accepted = item.capture.snapshot().status.counters.accepted;
      if (cursor.streams !== undefined)
        cursor.streams[String(item.capture.stream.streamNumber)] = accepted;
      else cursor[item.name] = accepted;
    }
    return cursor;
  }

  private writeDeadlineAt(entry: OperationEntry): string {
    const native = Math.min(
      entry.nativeDeadlineMs,
      nativeMs(this.services.backend) +
        entry.limits.operations.writeDeadlineDefaultMs,
    );
    return isoAfter(entry.admissionIso, native - entry.admissionNativeAnchor);
  }

  private publish(entry: OperationEntry): void {
    if (entry.disposed) {
      return;
    }
    entry.version += 1;
    for (const resolve of [...entry.waiters]) {
      resolve();
    }
    entry.waiters.clear();
  }

  private waitForChange(
    entry: OperationEntry,
    milliseconds: number,
  ): Promise<boolean> {
    if (milliseconds <= 0 || entry.disposed) {
      return Promise.resolve(false);
    }
    return new Promise((resolve) => {
      let settled = false;
      const finish = (changed: boolean): void => {
        if (settled) {
          return;
        }
        settled = true;
        clearTimeout(timer);
        entry.waiters.delete(onChange);
        resolve(changed);
      };
      const onChange = (): void => finish(true);
      entry.waiters.add(onChange);
      const timer = setTimeout(() => finish(false), milliseconds);
      timer.unref();
    });
  }

  /**
   * Attach only the facts this entry already proves at the failure boundary:
   * the drain decision that owns the cancellation, an observed cleanup proof
   * and a capture that really produced an artifact. Absent facts stay absent.
   */
  private withEntryFacts(
    entry: OperationEntry,
    error: OperationError,
  ): OperationError {
    let next = error;
    if (next.drainId === undefined && entry.drainCancel !== null) {
      next = { ...next, drainId: entry.drainCancel.drainId };
    }
    if (next.cleanup === undefined && entry.cleanupObservedAt > 0) {
      next = {
        ...next,
        cleanup: {
          scope: entry.cleanup.scope,
          complete: entry.cleanup.complete,
        },
      };
    }
    if (next.partialOutput === undefined) {
      const artifact = entry.captures
        .map((item) => item.capture.snapshot().status.artifact)
        .find((value): value is ArtifactReceipt => value !== null);
      const retained = entry.captures.reduce(
        (sum, item) => sum + item.capture.snapshot().status.counters.retained,
        0,
      );
      if (artifact !== undefined && isExactU64(retained)) {
        next = {
          ...next,
          partialOutput: { retainedBytes: retained, artifact },
        };
      }
    }
    return next;
  }

  /**
   * Record a refusal that never created an entry. The class of a missing
   * backend is exactly what the diagnostics bundle must distinguish, and a
   * pre-admission refusal owns no entry to hang the fact on.
   */
  private observeUnbackedFailure(
    requestId: string,
    error: OperationError,
  ): void {
    const observer = this.services.diagnostics;
    if (observer === undefined) return;
    if (
      !DIAGNOSTIC_ERROR_CODES.has(error.code) ||
      !DIAGNOSTIC_PHASES.has(error.phase)
    )
      return;
    observer.error({
      code: error.code,
      phase: error.phase,
      at: new Date().toISOString(),
      requestId,
      ...(error.certainty === 'proved' || error.certainty === 'uncertain'
        ? { certainty: error.certainty }
        : {}),
    });
  }
  private recordFailure(entry: OperationEntry, error: OperationError): void {
    error = this.withEntryFacts(entry, error);
    if (entry.failures.some((existing) => sameError(existing, error))) {
      return;
    }
    if (entry.failures.length >= 8) {
      return;
    }
    entry.failures.push({ ...error });
    const cause = entry.terminal?.cause;
    if (
      cause !== undefined &&
      (cause.kind === 'resource' || cause.kind === 'launch-failure') &&
      sameError(cause.error, error)
    )
      return;
    this.observeAdoptedFailure(entry, error);
  }

  private rememberDiagnosticOccurrence(
    entry: OperationEntry,
    error: OperationError,
    source: OperationDiagnosticOccurrence['source'],
  ): void {
    // A bounded correlation window, not an error identity or retry authority.
    if (entry.diagnosticOccurrences.length === 8)
      entry.diagnosticOccurrences.shift();
    entry.diagnosticOccurrences.push({ error, source, paired: false });
  }

  private diagnosticObserverEnabled(): boolean {
    try {
      return this.services.diagnostics !== undefined;
    } catch {
      return false;
    }
  }

  private observeAdoptedFailure(
    entry: OperationEntry,
    error: OperationError,
  ): void {
    if (!this.diagnosticObserverEnabled()) return;
    if (
      entry.diagnosticOccurrences.some(
        (item) => item.source === 'effect' && item.error === error,
      )
    )
      return;
    this.rememberDiagnosticOccurrence(entry, error, 'adoption');
    this.observeFailure(entry, error);
  }

  private observeControlFailure(
    entry: OperationEntry,
    error: OperationError,
    before: OperationDiagnosticOccurrence | undefined,
    retained?: RetainedDiagnosticControl,
    sourceError: OperationError = error,
  ): void {
    if (!this.diagnosticObserverEnabled()) return;
    if (retained !== undefined) {
      if (entry.diagnosticControlFailures.has(retained)) return;
      // The existing fence/close owner defines a single logical command.
      entry.diagnosticControlFailures.add(retained);
    }
    const index =
      before === undefined ? -1 : entry.diagnosticOccurrences.indexOf(before);
    // Only an exact failure adopted during this invocation proves that the
    // callback already emitted it. Identical prose is not causal identity.
    const adopted =
      before === undefined || index >= 0
        ? entry.diagnosticOccurrences
            .slice(index + 1)
            .find(
              (item) =>
                item.source === 'adoption' &&
                !item.paired &&
                item.error === sourceError,
            )
        : undefined;
    if (adopted !== undefined) {
      // One callback occurrence can cover one failed invocation, never two.
      adopted.paired = true;
      return;
    }
    this.rememberDiagnosticOccurrence(entry, sourceError, 'effect');
    this.observeFailure(entry, error);
  }

  /** Export only an owned occurrence's known scalar facts, never its payload. */
  private observeFailure(entry: OperationEntry, error: OperationError): void {
    try {
      const observer = this.services.diagnostics;
      if (
        observer === undefined ||
        !DIAGNOSTIC_ERROR_CODES.has(error.code) ||
        !DIAGNOSTIC_PHASES.has(error.phase)
      )
        return;
      const retainedBytes =
        entry.captures.length > 0
          ? entry.captures.reduce(
              (sum, item) =>
                sum + item.capture.snapshot().status.counters.retained,
              0,
            )
          : error.partialOutput?.retainedBytes;
      const cleanup =
        error.cleanup ??
        (entry.cleanupObservedAt > 0 ? entry.cleanup : undefined);
      observer.error({
        code: error.code,
        phase: error.phase,
        at: new Date().toISOString(),
        requestId: entry.requestId,
        operationId: entry.operationId,
        owner: {
          sessionId: entry.owner.sessionId,
          generation: entry.owner.generation,
        },
        ...(error.certainty === 'proved' || error.certainty === 'uncertain'
          ? { certainty: error.certainty }
          : {}),
        ...((typeof error.nativeCode === 'number' &&
          Number.isSafeInteger(error.nativeCode)) ||
        (typeof error.nativeCode === 'string' &&
          isDiagnosticNativeCode(error.nativeCode))
          ? { nativeCode: error.nativeCode }
          : {}),
        ...(isExactU64(retainedBytes)
          ? { partialOutput: { retainedBytes } }
          : {}),
        ...(cleanup !== undefined &&
        typeof cleanup.complete === 'boolean' &&
        (cleanup.scope === null ||
          cleanup.scope === 'job' ||
          cleanup.scope === 'cgroup' ||
          cleanup.scope === 'process-group')
          ? { cleanup: { scope: cleanup.scope, complete: cleanup.complete } }
          : {}),
      });
    } catch {
      // An observation cannot change first cause, cleanup or resource ownership.
    }
  }

  private enqueue(
    entry: OperationEntry,
    task: () => Promise<void>,
  ): Promise<void> {
    const next = entry.tail.then(task, task);
    entry.tail = next.catch(() => undefined);
    return next;
  }
}

const MAX_BOOTSTRAP_CLAIMS = 64;

function sleepUntil(deadline: number): Promise<void> {
  const remaining = deadline - performance.now();
  if (remaining <= 0) {
    return Promise.resolve();
  }
  return new Promise((resolve) => {
    const timer = setTimeout(resolve, remaining);
    timer.unref();
  });
}
function nativeMs(backend: ProcessBackend | null): number {
  return backend === null ? 0 : backend.clock().nowMs();
}

function baselineValues(
  env: Readonly<NodeJS.ProcessEnv>,
): Record<string, string> {
  const values: Record<string, string> = {};
  for (const [key, value] of Object.entries(env)) {
    if (typeof value === 'string') {
      values[key] = value;
    }
  }
  return values;
}

function mintRequestId(retryTimestamp: RetryTimestamp): RequestId {
  return `r1.${retryTimestamp}.${randomBytes(16).toString('hex')}`;
}

function operationOrigin(
  owner: Owner,
  requestId: RequestId,
  workerIncarnation: string,
  operationId: string,
  name: 'stdout' | 'stderr' | 'terminal',
  stream: StreamRef,
): ArtifactOrigin {
  return {
    requestId,
    owner: { ...owner },
    workerIncarnation,
    streamNumber: stream.streamNumber,
    direction: 'out',
    kind: 'operation',
    operationId,
    name,
  };
}

function operationLookup(
  status: OperationStatus,
): AdmissionCandidate['lookup'] {
  return { lookupKind: 'operation', operation: status };
}

function canonicalSorted(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map((item) => canonicalSorted(item));
  }
  if (value !== null && typeof value === 'object') {
    const entries = Object.entries(value as Record<string, unknown>).sort(
      ([left], [right]) => left.localeCompare(right),
    );
    return Object.fromEntries(
      entries.map(([key, item]) => [key, canonicalSorted(item)]),
    );
  }
  return value;
}

/**
 * Hash the ORIGINAL caller semantics plus the stable supplied session handle.
 * No inherited environment or resolved cwd is included, so an identical retry
 * still matches after a session config change or retirement.
 */
export function callerHash(
  session: string,
  requestId: RequestId,
  spec: IoSpec,
): string {
  const value = spec as unknown as Record<string, unknown>;
  const pick = (key: string): unknown =>
    value !== null && typeof value === 'object' ? value[key] : undefined;
  const canonical = JSON.stringify(
    canonicalSorted({
      session,
      requestId,
      kind: pick('kind') ?? null,
      program: pick('program') ?? null,
      args: pick('args') ?? null,
      cwd: pick('cwd') ?? null,
      env: pick('env') ?? null,
      stdin: pick('stdin') ?? null,
      mode: pick('mode') ?? null,
      terminal: pick('terminal') ?? null,
      output: pick('output') ?? null,
      lifetime: pick('lifetime') ?? null,
      deadlineMs: pick('deadlineMs') ?? null,
      // Variant-specific launch inputs are part of the same immutable caller
      // snapshot. Keep established spawn/copy hashes unchanged.
      ...(pick('kind') === 'pipeline'
        ? {
            stages: pick('stages') ?? null,
            completion: pick('completion') ?? null,
          }
        : {}),
      ...(pick('kind') === 'shell'
        ? {
            engine: pick('engine') ?? null,
            script: pick('script') ?? null,
            profile: pick('profile') ?? null,
            interactive: pick('interactive') ?? null,
            decoder: pick('decoder') ?? null,
          }
        : {}),
      ...(pick('kind') === 'cmd-file' ? { path: pick('path') ?? null } : {}),
      // Copy semantics live in nested sides; omitting them let two different
      // copies hash identically. Only copies gain these keys, so process
      // hashes stay byte-identical.
      ...(pick('kind') === 'copy'
        ? {
            source: pick('source') ?? null,
            sink: pick('sink') ?? null,
            hash: pick('hash') ?? null,
          }
        : {}),
    }),
  );
  return createHash('sha256').update(canonical).digest('hex');
}

function selectorOperation(selector: StreamSelector): string | null {
  return 'operation' in selector ? selector.operation : null;
}

function selectorEndpoint(selector: StreamSelector): string | null {
  return 'endpointId' in selector ? selector.endpointId : null;
}

function sameStream(left: StreamRef, right: StreamRef): boolean {
  return (
    left.streamNumber === right.streamNumber &&
    left.operationId === right.operationId &&
    left.direction === right.direction
  );
}

function sameError(left: OperationError, right: OperationError): boolean {
  return (
    left.code === right.code &&
    left.phase === right.phase &&
    left.message === right.message
  );
}

function uncertainCleanup(
  scope: CleanupScope | null,
  error: OperationError,
): CleanupFacts {
  return {
    scope,
    complete: false,
    certainty: 'uncertain',
    pending: [error.message],
  };
}

function asOperationError(
  error: unknown,
  phase: OperationError['phase'],
): OperationError {
  if (
    typeof error === 'object' &&
    error !== null &&
    'code' in error &&
    'phase' in error &&
    'message' in error
  ) {
    return error as OperationError;
  }
  return {
    code: 'INTERNAL',
    phase,
    message:
      error instanceof Error ? error.message : 'managed operation failed',
    retryable: false,
    certainty: 'uncertain',
  };
}
