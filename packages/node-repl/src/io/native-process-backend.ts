/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Native process backend for the host worker.
 *
 * The backend owns the broker side of the reviewed worker transport: two framed,
 * duplex private connections to the product worker, which are a named pipe the
 * broker serves on Windows or the two descriptors a Unix addon creates for the
 * claim. It never carries bulk bytes through JSON, never accepts a pid as
 * authority, and never retries a write that may already have been accepted.
 *
 * Product capabilities require a product worker manifest. A development fixture
 * manifest (`worker.kind !== 'native-worker'`) never claims byte spawn. Terminal
 * cause selection, admission and replay stay in the broker.
 */

import { randomBytes } from 'node:crypto';
import { closeSync } from 'node:fs';
import net from 'node:net';
import {
  NodeReferenceBytes,
  namesReferenceTransport,
  referencePipeNames,
  type ReferencePipeNames,
} from './node-reference-bytes.js';
import { NativeEndpointBindings } from './native-endpoint-bindings.js';
import { NativePipeTransport } from './native-pipe-transport.js';
import type { EndpointIdentityBackend } from './endpoint-contract.js';
import type {
  NativeDiagnosticObservation,
  NativeEndpointDiagnosticProvider,
  NativeOwnerDiagnosticProvider,
  NativeOwnerObservation,
} from './native-diagnostics.js';

import { resolveExecutable } from './executable.js';
import { createDefaultLimits } from './limits.js';
import {
  DATA_FRAME_MAX,
  FRAME_TYPE,
  FrameError,
  FrameParser,
  encodeFrame,
  frameClass,
  requireEpoch,
  type Direction,
  type Frame,
  type FrameHeader,
} from './frame-codec.js';
import {
  loadOwnershipBootstrap,
  type OwnershipBootstrap,
  type OwnershipCleanupView,
  type OwnershipResult,
  type OwnershipSnapshot,
} from './native-ownership.js';
import { protocolMajor } from './native-ownership-loader.js';
import type { GapRecord } from './types.js';
import type {
  PipelineDeadlineFact,
  PipelineLaunchConfig,
  PipelineSpawnInput,
  PipelineStageLaunchFact,
  PipelineStageExitFact,
  PipelineStageStreamIds,
  PipelineStreamAllocation,
} from './pipeline-contract.js';
import {
  exposedReaderNumbers,
  parsePipelineDeadlineFact,
  parsePipelineStageExit,
  pipelineProtocolError,
  pipelineReserveStages,
  pipelineSpawnStages,
  samePipelineDeadlineFact,
  sameStageExit,
  validatePipelineDeadlineAck,
  validatePipelineFinalExit,
  validatePipelineLaunch,
  validatePipelineReserveAck,
  parsePipelineSpawnReply,
  type PipelineGraphStdin,
} from './native-pipeline-protocol.js';
import {
  PipelineConsumerLedger,
  parsePipelineConsumerFact,
  parsePipelineConsumerSnapshot,
} from './native-pipeline-consumer-protocol.js';
import type {
  PipelineConsumerFact,
  PipelineConsumerSnapshot,
} from './pipeline-consumer-contract.js';
import {
  parseTerminalSnapshot,
  validateTerminalCloseAck,
  validateTerminalEndFrame,
  validateTerminalReserveAck,
  validateTerminalResizeAck,
  validateTerminalSpawnAck,
  validateTerminalStdinCloseAck,
  validateTerminalStreamAllocation,
  type TerminalSnapshotContext,
} from './native-terminal-protocol.js';
import type {
  CapturedTerminalConfig,
  TerminalCloseInput,
  TerminalGeometry,
  TerminalInterruptOutcome,
  TerminalResizeInput,
  TerminalResizeOutcome,
  TerminalSnapshot,
  TerminalSpawnInput,
  TerminalStreamAllocation,
} from './terminal-contract.js';
import {
  TerminalLedger,
  sameTerminalValue,
  type TerminalEvent,
} from './native-terminal-state.js';
import type { PipeConnectionCloseResult, StreamDirection } from './types.js';
import type {
  BackendCapabilities,
  CapturedProcessConfig,
  CleanupFacts,
  CleanupPredicates,
  DeadlineOutcome,
  LaunchClaim,
  NativeEscalation,
  OutputCallbackResult,
  ProcessBackend,
  ProcessStreamAllocation,
  ProducerEndFact,
  ProcessExitFact,
  SpawnInput,
  StdinFenceOutcome,
  WriteOutcome,
} from './process-contract.js';
import type { BatchObservation } from './output-contract.js';
import type {
  CleanupScope,
  ExactU64,
  LimitSet,
  OperationError,
  Owner,
  StreamRef,
} from './types.js';
import { ERROR_CODES } from './types.js';

const CONTACT_TIMEOUT_MS = 15_000;
const CONTROL_TIMEOUT_MS = 10_000;
const DATA_TIMEOUT_MS = 10_000;
// A terminal spawn acknowledgement is answered only after the worker's own
// attach deadline expires, so this exchange needs more room than the control
// budget. A shorter wait would replace the worker's refusal with a local one.
const TERMINAL_SPAWN_TIMEOUT_MS = 15_000;
const PRODUCT_WORKER_KIND = 'native-worker';
/**
 * The worker transport major this broker speaks. A newer minor is compatible;
 * a different major means the peer speaks a contract this broker cannot use.
 */
const SUPPORTED_HELLO_PROTOCOL_MAJOR = 1;
/**
 * One live claim per backend. The router opens a backend per claim, and one
 * worker token can only be proved gone as a whole.
 */
const MAX_ACTIVE_CLAIMS = 1;
/** Bounded wait for EOF to be preceded by its accepted data frames. */
const EOF_DRAIN_MS = 5_000;
/** Bounded outbound queue; a saturated peer fails instead of growing forever. */
const OUTBOUND_BUDGET = 262_144;
/** Bounded wait for borrowed output callbacks to settle before a release. */
const OUTPUT_SETTLE_MS = 2_000;
/**
 * Bounded pre-decision queue: stage exits and consumer facts observed before the
 * launch outcome is known. The wire bounds its own production, so overflow is a
 * protocol failure rather than a dropped or unbounded history.
 */
const PIPELINE_PENDING_EVENT_MAX = 128;
/** One active resize plus its bounded completed replay cache. */
const MAX_TERMINAL_COMMANDS = 8;
const PIPELINE_CONSUMER_KINDS: ReadonlySet<string> = new Set([
  'producer-eof',
  'consumer-closure',
  'relay-settlement',
  'retirement',
  'retirement-stop',
]);
const CONSUMER_ERROR_PHASES: ReadonlySet<string> = new Set([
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
]);
const WORKER_ERROR_CODES: ReadonlySet<string> = new Set(ERROR_CODES);

/**
 * One wall-clock sample for the batch a DATA frame just delivered. The capture
 * ignores it unless the stream asked for `lineTimestamps: 'observed'`, so the
 * sample is taken unconditionally at first observation and never re-taken.
 */
function observeBatch(): BatchObservation {
  return {
    utcMilliseconds: Date.now(),
    utcOffsetMinutes: -new Date().getTimezoneOffset(),
  };
}

type NativeWorkerTarget = 'windows' | 'linux' | 'macos';

/**
 * Worker target names per platform. The loader admits Windows only today, so the
 * Unix names are wired but never selected until `QUALIFIED_TARGETS` admits one;
 * the transport they select is already the addon's own descriptors.
 */
const NATIVE_WORKER_TARGETS: Readonly<
  Partial<Record<NodeJS.Platform, NativeWorkerTarget>>
> = {
  win32: 'windows',
  linux: 'linux',
  darwin: 'macos',
};

const workerTarget = (platform: NodeJS.Platform): NativeWorkerTarget => {
  const target = NATIVE_WORKER_TARGETS[platform];
  if (target === undefined) {
    throw new Error(`native process backend has no target for ${platform}`);
  }
  return target;
};

function error(
  code: OperationError['code'],
  phase: OperationError['phase'],
  message: string,
  extra: Partial<OperationError> = {},
): OperationError {
  return {
    code,
    phase,
    message,
    retryable: false,
    certainty: 'proved',
    ...extra,
  };
}

/** Typed host control-cap timeout; never remapped to a caller deadline. */
export const CONTROL_CAP_TIMEOUT_NATIVE = 'control-cap-timeout';

/** Pre-send deadline: no control frame was written; definite and reclaimable. */
export const CONTROL_NOT_SENT_NATIVE = 'control-not-sent';

export type ControlWaitBound = 'caller-deadline' | 'control-cap';

/** Silence after the caller's absolute deadline was reached (frame was sent). */
export function silentControlDeadlineError(): OperationError {
  return error(
    'DEADLINE_EXPIRED',
    'admission',
    'The pipe command deadline elapsed before a reply arrived.',
    { retryable: true, certainty: 'uncertain' },
  );
}

/**
 * Deadline already elapsed before any control frame was written. Distinct from
 * transmitted silence so the pipe adapter can reclaim the unsent command.
 */
export function silentControlNotSentError(): OperationError {
  return error(
    'DEADLINE_EXPIRED',
    'admission',
    'The pipe command deadline elapsed before the request was sent.',
    {
      retryable: true,
      certainty: 'proved',
      nativeCode: CONTROL_NOT_SENT_NATIVE,
    },
  );
}

/** Silence after the host control-cap wait won (typed; not a caller deadline). */
export function silentControlCapError(kind: string): OperationError {
  return error('NATIVE_ERROR', 'launch', `worker did not answer ${kind}`, {
    nativeCode: CONTROL_CAP_TIMEOUT_NATIVE,
  });
}

/** True when the waiter proved no control frame was written. */
export function isControlNotSentError(error: unknown): boolean {
  if (typeof error !== 'object' || error === null) return false;
  const fields = error as Record<string, unknown>;
  return (
    fields['code'] === 'DEADLINE_EXPIRED' &&
    fields['nativeCode'] === CONTROL_NOT_SENT_NATIVE &&
    fields['certainty'] === 'proved'
  );
}

/**
 * Choose the absolute wake instant and which bound selected it.
 * The waiter arms against `wakeAt` and rearms on early timer wakes until
 * `nativeNow() >= wakeAt`, then reports the bound that won at arm time.
 */
export function planControlWait(input: {
  readonly now: number;
  readonly deadlineNativeMs?: number;
  readonly capMs: number;
}): { readonly wakeAt: number; readonly bound: ControlWaitBound } {
  if (
    input.deadlineNativeMs !== undefined &&
    input.deadlineNativeMs - input.now <= input.capMs
  ) {
    return {
      wakeAt: input.deadlineNativeMs,
      bound: 'caller-deadline',
    };
  }
  return {
    wakeAt: input.now + input.capMs,
    bound: 'control-cap',
  };
}

function workerRejection(value: unknown, fallback: string): OperationError {
  const fields =
    typeof value === 'object' && value !== null
      ? (value as Record<string, unknown>)
      : {};
  const nativeCode = fields['code'];
  const retryable = fields['retryable'];
  const code =
    nativeCode === 'DEADLINE_ELAPSED'
      ? 'DEADLINE_EXPIRED'
      : typeof nativeCode === 'string' && WORKER_ERROR_CODES.has(nativeCode)
        ? (nativeCode as OperationError['code'])
        : 'NATIVE_ERROR';
  return error(
    code,
    'launch',
    typeof fields['message'] === 'string' ? fields['message'] : fallback,
    {
      ...(typeof nativeCode === 'string' && code !== nativeCode
        ? { nativeCode }
        : {}),
      ...(typeof retryable === 'boolean' ? { retryable } : {}),
    },
  );
}

/**
 * Map one raw relay error into the shared structured shape before the fact is
 * parsed. The native code and its certainty survive; an unknown native code is
 * carried as `nativeCode` instead of being guessed into an operation code.
 */
function mapConsumerError(
  value: unknown,
  fallback: string,
): OperationError | null {
  if (typeof value !== 'object' || value === null || Array.isArray(value))
    return null;
  const fields = value as Record<string, unknown>;
  const rawCode = fields['code'];
  const rawNative = fields['nativeCode'];
  const mappedCode =
    rawCode === 'DEADLINE_ELAPSED'
      ? 'DEADLINE_EXPIRED'
      : typeof rawCode === 'string' && WORKER_ERROR_CODES.has(rawCode)
        ? (rawCode as OperationError['code'])
        : 'NATIVE_ERROR';
  const message = fields['message'];
  const retryable = fields['retryable'];
  const certainty = fields['certainty'];
  const phase = fields['phase'];
  if (typeof message !== 'string' || typeof retryable !== 'boolean')
    return null;
  if (
    certainty !== undefined &&
    certainty !== 'proved' &&
    certainty !== 'uncertain'
  )
    return null;
  if (
    rawNative !== undefined &&
    !(
      typeof rawNative === 'string' ||
      (typeof rawNative === 'number' && Number.isSafeInteger(rawNative))
    )
  )
    return null;
  const nativeCode =
    rawNative !== undefined
      ? rawNative
      : typeof rawCode === 'string' && mappedCode !== rawCode
        ? rawCode
        : undefined;
  return error(
    mappedCode,
    typeof phase === 'string' && CONSUMER_ERROR_PHASES.has(phase)
      ? (phase as OperationError['phase'])
      : 'running',
    message.length === 0 ? fallback : message,
    {
      retryable,
      ...(certainty === undefined ? {} : { certainty }),
      ...(nativeCode === undefined ? {} : { nativeCode }),
    },
  );
}

/**
 * Normalize the native errors of one replayed consumer snapshot on a fresh copy
 * before the pure parser sees them, exactly as live STATUS does. Neither the
 * native record nor a retained fact is modified; an unmappable error rejects the
 * whole snapshot so no partial state can be staged.
 */
function consumerSnapshotWithoutRawErrors(value: unknown): unknown | null {
  if (typeof value !== 'object' || value === null || Array.isArray(value))
    return value;
  const fields = value as Record<string, unknown>;
  let clone: Record<string, unknown> | null = null;
  for (const list of ['settlements', 'stops'] as const) {
    const entries = fields[list];
    if (!Array.isArray(entries)) continue;
    let changed = false;
    let unmappable = false;
    const normalized = entries.map((entry) => {
      if (typeof entry !== 'object' || entry === null || Array.isArray(entry))
        return entry;
      const fact = entry as Record<string, unknown>;
      const raw = fact['error'];
      if (raw === undefined || raw === null) return entry;
      const mapped = mapConsumerError(
        raw,
        'The native relay reported a failure.',
      );
      if (mapped === null) {
        unmappable = true;
        return entry;
      }
      changed = true;
      return { ...fact, error: mapped };
    });
    if (unmappable) return null;
    if (!changed) continue;
    clone ??= { ...fields };
    clone[list] = normalized;
  }
  return clone ?? value;
}

function isRecordValue(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

/**
 * Canonical equality for two parsed replay snapshots. Both sides come from the
 * pure parser, so arrays are already sorted; only their normalized values are
 * compared. Object key order is never authoritative.
 */
function sameReplayValue(left: unknown, right: unknown): boolean {
  if (Object.is(left, right)) return true;
  if (Array.isArray(left) || Array.isArray(right)) {
    if (!Array.isArray(left) || !Array.isArray(right)) return false;
    if (left.length !== right.length) return false;
    for (let index = 0; index < left.length; index += 1)
      if (!sameReplayValue(left[index], right[index])) return false;
    return true;
  }
  if (isRecordValue(left) && isRecordValue(right)) {
    const keys = new Set([...Object.keys(left), ...Object.keys(right)]);
    for (const key of keys)
      if (!sameReplayValue(left[key], right[key])) return false;
    return true;
  }
  return false;
}

function sameConsumerSnapshot(
  left: PipelineConsumerSnapshot,
  right: PipelineConsumerSnapshot,
): boolean {
  return sameReplayValue(left, right);
}

const CLEANUP_SCOPES: readonly CleanupScope[] = [
  'job',
  'cgroup',
  'process-group',
];

function isCleanupScope(value: unknown): value is CleanupScope {
  return (
    typeof value === 'string' &&
    (CLEANUP_SCOPES as readonly string[]).includes(value)
  );
}

/** Before a worker declares its scope, the host platform names its family. */
function hostCleanupScope(): CleanupScope {
  return process.platform === 'win32' ? 'job' : 'process-group';
}

/** A descriptor the addon handed over; stdio and negative values are refused. */
function isBrokerDescriptor(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value > 2;
}

/** Closes a descriptor no socket owns; one that is already gone needs no help. */
function closeDescriptor(fd: number): void {
  if (fd < 0) return;
  try {
    closeSync(fd);
  } catch {
    // A descriptor that is already closed cannot be closed a second time.
  }
}

/** The descendants a process-group scope can never prove gone. */
const PROCESS_GROUP_DESCENDANTS = 'process-group-descendants';

/**
 * Whether an ownership snapshot proves the worker process itself gone. Only the
 * addon's finalize sets `finalization: complete`, and it runs after the worker
 * was observed exited and reaped. The descendants of a process group stay
 * unprovable, so this is never a proof of the whole scope.
 */
function workerProcessReaped(snapshot: OwnershipSnapshot | null): boolean {
  const cleanup = snapshot?.cleanup ?? null;
  return (
    cleanup !== null &&
    cleanup.finalization === 'complete' &&
    cleanup.pendingIo === 'none' &&
    (cleanup.termination === 'observed' ||
      cleanup.termination === 'not-requested')
  );
}

const TERMINAL_CLEANUP_LEAVES = {
  termination: ['not-requested', 'requested', 'observed'],
  jobEmptiness: ['unknown', 'active', 'empty'],
  pendingIo: ['none', 'pending'],
  finalization: ['pending', 'complete'],
  certainty: ['pending', 'uncertain', 'proved'],
} as const;

interface TerminalCleanupView {
  /** The producer's declared ownership scope; null when it declared none. */
  readonly scope: CleanupScope | null;
  readonly termination: 'not-requested' | 'requested' | 'observed';
  readonly jobEmptiness: 'unknown' | 'active' | 'empty';
  readonly pendingIo: 'none' | 'pending';
  readonly finalization: 'pending' | 'complete';
  readonly certainty: 'pending' | 'uncertain' | 'proved';
}

/** Require all five native terminal cleanup leaves before any projection. */
function terminalCleanupView(value: unknown): TerminalCleanupView | null {
  if (!isRecordValue(value)) return null;
  const pick = <K extends keyof typeof TERMINAL_CLEANUP_LEAVES>(
    key: K,
  ): (typeof TERMINAL_CLEANUP_LEAVES)[K][number] | null => {
    const present = value[key];
    return typeof present === 'string' &&
      (TERMINAL_CLEANUP_LEAVES[key] as readonly string[]).includes(present)
      ? (present as (typeof TERMINAL_CLEANUP_LEAVES)[K][number])
      : null;
  };
  const termination = pick('termination');
  const jobEmptiness = pick('jobEmptiness');
  const pendingIo = pick('pendingIo');
  const finalization = pick('finalization');
  const certainty = pick('certainty');
  if (
    termination === null ||
    jobEmptiness === null ||
    pendingIo === null ||
    finalization === null ||
    certainty === null
  )
    return null;
  const declared = value['scope'];
  let scope: CleanupScope | null = null;
  if (declared !== undefined) {
    if (!isCleanupScope(declared)) return null;
    scope = declared;
  }
  return {
    scope,
    termination,
    jobEmptiness,
    pendingIo,
    finalization,
    certainty,
  };
}

/** Fixed honest pending tags derived from the observed snapshot facts. */
function terminalPendingTags(
  snapshot: Record<string, unknown> | null,
): string[] {
  if (snapshot === null) return ['terminal-publication'];
  const tags: string[] = [];
  const launch = isRecordValue(snapshot['launch']) ? snapshot['launch'] : null;
  const state = launch?.['state'];
  if (state !== 'launched' && state !== 'failed' && state !== 'not-launched')
    tags.push('terminal-create');
  const consoleFact = isRecordValue(snapshot['console'])
    ? snapshot['console']
    : null;
  if (
    consoleFact?.['closeRequested'] === true &&
    consoleFact['closeReturned'] !== true
  )
    tags.push('terminal-close');
  const input = isRecordValue(snapshot['input']) ? snapshot['input'] : null;
  if (input?.['closed'] !== true) tags.push('terminal-input');
  const output = isRecordValue(snapshot['output']) ? snapshot['output'] : null;
  if (output?.['closed'] !== true) tags.push('terminal-output');
  const control = isRecordValue(snapshot['control'])
    ? snapshot['control']
    : null;
  const active = control?.['active'] ?? null;
  const queued = control?.['queued'];
  if (active !== null || (Array.isArray(queued) && queued.length > 0))
    tags.push('terminal-control');
  if (tags.length === 0) tags.push('terminal-publication');
  return [...new Set(tags)];
}

function terminalCleanupFacts(
  view: TerminalCleanupView,
  snapshot: Record<string, unknown> | null,
  fallbackScope: CleanupScope,
): CleanupFacts {
  const complete =
    view.certainty === 'proved' &&
    view.jobEmptiness === 'empty' &&
    view.pendingIo === 'none' &&
    view.finalization === 'complete';
  return {
    scope: view.scope ?? fallbackScope,
    complete,
    certainty: view.certainty === 'proved' ? 'proved' : 'uncertain',
    pending: complete ? [] : terminalPendingTags(snapshot),
    predicates: {
      termination: view.termination,
      ownedScope: view.jobEmptiness,
      pendingIo: view.pendingIo,
      finalization: view.finalization,
    },
  };
}

/**
 * Normalize one native terminal snapshot on a fresh copy: every raw error leaf
 * goes through the structured mapping, and the five cleanup leaves become host
 * cleanup facts. An unmappable error rejects the whole snapshot.
 */
function terminalSnapshotWithoutRawErrors(
  value: unknown,
  fallbackScope: CleanupScope,
): Record<string, unknown> | null {
  if (!isRecordValue(value)) return null;
  let clone: Record<string, unknown>;
  try {
    clone = structuredClone(value);
  } catch {
    return null;
  }
  const normalize = (raw: unknown, fallback: string): OperationError | null => {
    if (raw === null || raw === undefined) return null;
    return mapConsumerError(raw, fallback);
  };
  const launch = clone['launch'];
  if (isRecordValue(launch)) {
    const raw = launch['error'];
    if (raw !== null && raw !== undefined) {
      const mapped = normalize(
        raw,
        'The native terminal launch reported a failure.',
      );
      if (mapped === null) return null;
      launch['error'] = mapped;
    }
  }
  const closes = clone['closes'];
  if (Array.isArray(closes)) {
    for (const entry of closes) {
      if (!isRecordValue(entry)) continue;
      const raw = entry['error'];
      if (raw === null || raw === undefined) continue;
      const mapped = normalize(
        raw,
        'The native terminal close reported a failure.',
      );
      if (mapped === null) return null;
      entry['error'] = mapped;
    }
  }
  const decision = clone['decision'];
  if (isRecordValue(decision)) {
    const raw = decision['error'];
    if (raw !== null && raw !== undefined) {
      const mapped = normalize(
        raw,
        'The native terminal decision reported a failure.',
      );
      if (mapped === null) return null;
      decision['error'] = mapped;
    }
  }
  const failure = clone['failure'];
  if (failure !== null && failure !== undefined) {
    const mapped = normalize(
      failure,
      'The native terminal reported a failure.',
    );
    if (mapped === null) return null;
    clone['failure'] = mapped;
  }
  const cleanupView = terminalCleanupView(clone['cleanup']);
  if (cleanupView === null) return null;
  clone['cleanup'] = terminalCleanupFacts(cleanupView, clone, fallbackScope);
  return clone;
}

export interface NormalizedTerminalExchange {
  readonly value: Record<string, unknown>;
  readonly cleanup: CleanupFacts | null;
  readonly snapshot: Record<string, unknown> | null;
  readonly nestedSnapshot: Record<string, unknown> | null;
}

/**
 * Normalize one whole terminal-bearing reply on a fresh copy before any pure
 * parser sees it. Nested and top-level snapshots are both normalized; outer
 * cleanup leaves become host facts; the shared error surface is mapped.
 */
export function normalizeTerminalExchange(
  value: unknown,
  fallbackScope: CleanupScope,
): NormalizedTerminalExchange | null {
  if (!isRecordValue(value)) return null;
  let clone: Record<string, unknown>;
  try {
    clone = structuredClone(value);
  } catch {
    return null;
  }
  let snapshot: Record<string, unknown> | null = null;
  let snapshotCleanup: TerminalCleanupView | null = null;
  if (clone['terminal'] !== undefined && clone['terminal'] !== null) {
    const raw = clone['terminal'];
    snapshotCleanup = isRecordValue(raw)
      ? terminalCleanupView(raw['cleanup'])
      : null;
    snapshot = terminalSnapshotWithoutRawErrors(
      clone['terminal'],
      fallbackScope,
    );
    if (snapshot === null) return null;
    clone['terminal'] = snapshot;
  }
  let nestedSnapshot: Record<string, unknown> | null = null;
  let cleanup: CleanupFacts | null = null;
  const rawCleanup = clone['cleanup'];
  if (isRecordValue(rawCleanup)) {
    const nestedRaw = rawCleanup['terminal'];
    if (nestedRaw !== undefined && nestedRaw !== null) {
      const nestedCleanup = isRecordValue(nestedRaw)
        ? terminalCleanupView(nestedRaw['cleanup'])
        : null;
      if (
        nestedCleanup === null ||
        (snapshotCleanup !== null &&
          !sameTerminalValue(snapshotCleanup, nestedCleanup))
      )
        return null;
      snapshotCleanup ??= nestedCleanup;
      nestedSnapshot = terminalSnapshotWithoutRawErrors(
        nestedRaw,
        fallbackScope,
      );
      if (nestedSnapshot === null) return null;
    }
    const view = terminalCleanupView(rawCleanup);
    if (view === null) return null;
    // Host projection deliberately collapses pending/uncertain and several
    // incomplete dimensions. Compare the actual five native leaves first.
    if (snapshotCleanup !== null && !sameTerminalValue(snapshotCleanup, view))
      return null;
    cleanup = terminalCleanupFacts(
      view,
      snapshot ?? nestedSnapshot,
      fallbackScope,
    );
    clone['cleanup'] = cleanup;
  }
  const rawError = clone['error'];
  if (
    rawError !== null &&
    rawError !== undefined &&
    clone['kind'] !== 'close-ack'
  ) {
    const mapped = mapConsumerError(
      rawError,
      'The native terminal operation reported a failure.',
    );
    if (mapped === null) return null;
    clone['error'] =
      clone['kind'] === 'terminal-close-ack'
        ? {
            ...mapped,
            retryable: (rawError as Record<string, unknown>)[
              'retryable'
            ] as boolean,
          }
        : mapped;
  }
  return { value: clone, cleanup, snapshot, nestedSnapshot };
}

/**
 * A snapshot never carries the broker's own 6.1 predicate breakdown: the outer
 * answer is the only place it is synthesized, and the parsed snapshot keeps
 * exactly the four carrier facts. Compare those, never the projections whole.
 */
function sameTerminalCleanup(left: CleanupFacts, right: CleanupFacts): boolean {
  return (
    left.scope === right.scope &&
    left.complete === right.complete &&
    left.certainty === right.certainty &&
    sameTerminalValue(left.pending, right.pending)
  );
}

/** The raw form is internal and never implicitly selected for ordinary argv. */
export function nativeLaunchCommand(
  config: Pick<CapturedProcessConfig, 'argv' | 'commandLine'>,
  platform: NodeJS.Platform = process.platform,
): { argv: string[] } | { commandLine: string } {
  if (config.commandLine === undefined) return { argv: [...config.argv] };
  if (platform !== 'win32')
    throw error(
      'CAPABILITY_UNAVAILABLE',
      'launch',
      'Raw Windows command lines require the Windows native backend.',
    );
  if (
    typeof config.commandLine !== 'string' ||
    config.commandLine.length === 0 ||
    config.argv.length !== 0
  )
    throw error(
      'ARGUMENT_INVALID',
      'launch',
      'A raw command line must be nonempty and mutually exclusive with argv.',
    );
  if (config.commandLine.includes('\0'))
    throw error('ARGUMENT_NUL', 'launch', 'The command line contains NUL.');
  if (config.commandLine.length > 32_766)
    throw error(
      'ARGUMENT_TOO_LONG',
      'launch',
      'The command line exceeds the native UTF-16 capacity.',
    );
  return { commandLine: config.commandLine };
}

export function sameOwner(
  left: Readonly<Owner>,
  right: Readonly<Owner>,
): boolean {
  return (
    left.hostId === right.hostId &&
    left.brokerInstance === right.brokerInstance &&
    left.sessionId === right.sessionId &&
    left.generation === right.generation
  );
}

/**
 * Only a product worker manifest may claim managed byte spawn. A development
 * fixture is provisioned next to the product worker and must never escalate a
 * capability merely by being loadable.
 */
export function productWorkerEligible(manifest: {
  readonly worker?: { readonly kind?: unknown };
}): boolean {
  return manifest.worker?.kind === PRODUCT_WORKER_KIND;
}

interface Pending {
  resolve(value: Record<string, unknown>): void;
  reject(reason: OperationError): void;
  timer: NodeJS.Timeout;
}

type EofEvent =
  | { readonly kind: 'eof'; readonly finalOffset: ExactU64 }
  | {
      readonly kind: 'forced-close';
      readonly observedOffset: ExactU64;
      readonly cause: GapRecord['cause'];
    }
  | { readonly kind: 'failure'; readonly error: OperationError };

/**
 * Per-direction output fence.
 *
 * A frame is acknowledged only for the exact accepted prefix. EOF is held until
 * every accepted callback has settled and the acknowledged prefix equals the
 * worker's final offset. A rejected suffix is never silently skipped.
 */
export class OutputFence {
  private acknowledgedBytes = 0;
  private busy = 0;
  private pendingEof: ExactU64 | null = null;
  private pendingCause: GapRecord['cause'] | null = null;
  private drainDeadline: number | null = null;
  private dataClosed = false;
  private eofEmitted = false;

  constructor(readonly streamNumber: number) {}

  get acknowledged(): ExactU64 {
    return this.acknowledgedBytes;
  }

  get settled(): boolean {
    return this.pendingEof === null;
  }

  begin(): void {
    this.busy += 1;
  }

  /** Settle one accepted frame; returns events that must be dispatched. */
  settle(
    acceptedBytes: ExactU64,
    payloadLength: number,
    callbackError: OperationError | null,
    nowMs: number,
  ): EofEvent[] {
    this.busy = Math.max(0, this.busy - 1);
    const events: EofEvent[] = [];
    if (
      !Number.isSafeInteger(acceptedBytes) ||
      acceptedBytes < 0 ||
      acceptedBytes > payloadLength
    ) {
      events.push({
        kind: 'failure',
        error: error(
          'PROTOCOL_VIOLATION',
          'read',
          'the broker accepted a prefix outside the frame',
        ),
      });
      this.pendingEof = null;
      return events;
    }
    if (callbackError !== null) {
      events.push({ kind: 'failure', error: callbackError });
    }
    if (acceptedBytes === 0 && payloadLength > 0) {
      events.push({
        kind: 'failure',
        error: error(
          'STREAM_GAP',
          'read',
          'the broker accepted zero bytes from a non-empty frame',
        ),
      });
    }
    this.acknowledgedBytes += acceptedBytes;
    events.push(...this.maybeEmitEof(nowMs));
    return events;
  }

  /**
   * Control EOF can arrive before any DATA on the second connection. Hold it
   * until the exact accepted prefix arrives, the data channel closes, or the
   * explicit drain deadline elapses. Never infer loss from an empty queue.
   */
  eof(finalOffset: ExactU64, nowMs: number, drainMs: number): EofEvent[] {
    if (!Number.isSafeInteger(finalOffset) || finalOffset < 0) {
      return [
        {
          kind: 'failure',
          error: error('PROTOCOL_VIOLATION', 'read', 'invalid EOF offset'),
        },
      ];
    }
    if (finalOffset < this.acknowledgedBytes) {
      return [
        {
          kind: 'failure',
          error: error(
            'STREAM_OFFSET_MISMATCH',
            'read',
            'EOF is behind the acknowledged prefix',
          ),
        },
      ];
    }
    this.pendingEof = finalOffset;
    this.drainDeadline = nowMs + drainMs;
    return this.maybeEmitEof(nowMs);
  }

  /**
   * Declares the end of a direction a cancel interrupted. The worker names the
   * exact prefix it handed to the transport, so the end is emitted once that
   * prefix settles and never overtakes held data.
   */
  declareEnd(
    from: ExactU64,
    cause: GapRecord['cause'],
    nowMs: number,
    drainMs: number,
  ): EofEvent[] {
    if (!Number.isSafeInteger(from) || from < 0) {
      return [
        {
          kind: 'failure',
          error: error(
            'PROTOCOL_VIOLATION',
            'read',
            'invalid declared end offset',
          ),
        },
      ];
    }
    if (from < this.acknowledgedBytes) {
      return [
        {
          kind: 'failure',
          error: error(
            'STREAM_OFFSET_MISMATCH',
            'read',
            'a declared end is behind the acknowledged prefix',
          ),
        },
      ];
    }
    if (this.pendingEof !== null && this.pendingEof > from) {
      // Keep the further fence: the earlier declaration adds no information.
      return [];
    }
    this.pendingEof = from;
    this.pendingCause = cause;
    this.drainDeadline = nowMs + drainMs;
    return this.maybeEmitEof(nowMs);
  }

  /** The data connection closed; a pending EOF can now be decided. */
  noteDataClosed(nowMs: number): EofEvent[] {
    this.dataClosed = true;
    return this.maybeEmitEof(nowMs);
  }

  maybeEmitEof(nowMs: number): EofEvent[] {
    if (this.pendingEof === null || this.eofEmitted) {
      return [];
    }
    const finalOffset = this.pendingEof;
    if (this.acknowledgedBytes > finalOffset) {
      this.pendingEof = null;
      this.eofEmitted = true;
      return [
        {
          kind: 'failure',
          error: error(
            'STREAM_OFFSET_MISMATCH',
            'read',
            'the acknowledged prefix exceeds EOF',
          ),
        },
      ];
    }
    // Every end decision waits for borrowed callbacks, including the drain and
    // data-close fallbacks: their accepted prefix is the published offset and
    // the original deadline and close facts are kept until they settle.
    if (this.busy > 0) {
      return [];
    }
    if (this.acknowledgedBytes === finalOffset) {
      this.pendingEof = null;
      this.eofEmitted = true;
      const cause = this.pendingCause;
      this.pendingCause = null;
      return cause === null
        ? [{ kind: 'eof', finalOffset }]
        : [{ kind: 'forced-close', observedOffset: finalOffset, cause }];
    }
    if (
      this.dataClosed ||
      (this.drainDeadline !== null && nowMs >= this.drainDeadline)
    ) {
      this.pendingEof = null;
      this.eofEmitted = true;
      const cause = this.pendingCause;
      this.pendingCause = null;
      if (cause !== null) {
        // A declared end is a fact, not a suspected gap: the worker named the
        // exact prefix it delivered and the tail it discarded.
        return [
          {
            kind: 'forced-close',
            observedOffset: this.acknowledgedBytes,
            cause,
          },
        ];
      }
      return [
        {
          kind: 'failure',
          error: error(
            'STREAM_GAP',
            'read',
            'EOF reported bytes the broker never accepted',
            { certainty: 'uncertain' },
          ),
        },
        {
          kind: 'forced-close',
          observedOffset: this.acknowledgedBytes,
          cause: 'stream-reset',
        },
      ];
    }
    return [];
  }
}

/**
 * The explicit end for a direction that a release interrupted. It is emitted
 * only when nothing was reported yet, and always at the acknowledged prefix, so
 * no tail size is ever invented.
 */
export function interruptedOutput(
  fence: OutputFence,
  ended: boolean,
): EofEvent[] {
  if (ended) {
    return [];
  }
  return [
    {
      kind: 'forced-close',
      observedOffset: fence.acknowledged,
      cause: 'stream-reset',
    },
  ];
}

interface OpenBinding {
  readonly streamNumber?: number;
  readonly operationId?: string;
  readonly direction?: string;
  readonly media?: string;
  readonly owner?: Partial<Owner>;
  readonly workerIncarnation?: string;
  readonly kindName?: string;
  readonly endpointId?: unknown;
}

export interface ReserveAckInput {
  readonly operationId: string;
  readonly workerIncarnation: string;
  readonly wantsStdin: boolean;
  readonly dataFrameMax: number;
  readonly socketHighWaterMark: number;
  /** Node owns one fixed read buffer; worker queue credit is inapplicable. */
  readonly referenceBufferBytes?: number;
}

export interface ReserveAckAllocation {
  readonly reservationId: number;
  readonly referencePipes?: ReferencePipeNames;
  /** Test-only BYT-11.1 prefix; absent in a product worker's answer. */
  readonly stdinSeed?: ExactU64;
  readonly streamIds: {
    readonly stdin: number | null;
    readonly stdout: number;
    readonly stderr: number;
  };
  readonly outputCredit: Record<
    'stdout' | 'stderr',
    {
      readonly producerBufferedBytes: ExactU64;
      readonly maxBatchBytes: ExactU64;
    }
  >;
}

function exactPositive(value: unknown): number | null {
  return typeof value === 'number' && Number.isSafeInteger(value) && value > 0
    ? value
    : null;
}

function exactCount(value: unknown): number | null {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0
    ? value
    : null;
}

/**
 * Validate a reserve acknowledgement exactly: identity, distinct stream ids,
 * stdin presence, real output credit and the worker incarnation. No fallback
 * value is invented.
 */
export function validateReserveAck(
  response: Record<string, unknown>,
  input: ReserveAckInput,
):
  | { ok: true; value: ReserveAckAllocation }
  | { ok: false; error: OperationError } {
  const fail = (message: string): { ok: false; error: OperationError } => ({
    ok: false,
    error: error('PROTOCOL_VIOLATION', 'launch', message),
  });
  if (response['accepted'] === false)
    return {
      ok: false,
      error: workerRejection(
        response['error'],
        'Worker refused the reservation.',
      ),
    };
  if (response['operationId'] !== input.operationId) {
    return fail('reserve acknowledgement names another operation');
  }
  const reservationId = exactPositive(response['reservationId']);
  if (reservationId === null) {
    return fail('reserve acknowledgement has no exact reservation id');
  }
  if (
    response['workerIncarnation'] !== undefined &&
    response['workerIncarnation'] !== input.workerIncarnation
  ) {
    return fail('reserve acknowledgement names another worker incarnation');
  }
  const streams = response['streams'];
  if (typeof streams !== 'object' || streams === null) {
    return fail('reserve acknowledgement has no stream allocation');
  }
  const allocation = streams as Record<string, unknown>;
  const stdout = exactPositive(allocation['stdout']);
  const stderr = exactPositive(allocation['stderr']);
  const stdinRaw = allocation['stdin'];
  const stdin = stdinRaw === null ? null : exactPositive(stdinRaw);
  if (stdout === null || stderr === null) {
    return fail('reserve acknowledgement has no exact stdout/stderr stream');
  }
  if (stdinRaw !== null && stdin === null) {
    return fail('reserve acknowledgement has an invalid stdin stream');
  }
  if (input.wantsStdin !== (stdin !== null)) {
    return fail('reserve acknowledgement disagrees about stdin');
  }
  const numbers = new Set<number>([
    stdout,
    stderr,
    ...(stdin === null ? [] : [stdin]),
  ]);
  if (numbers.size !== (stdin === null ? 2 : 3)) {
    return fail('reserve acknowledgement reused a stream number');
  }
  // Test-only BYT-11.1: a staged worker names the accepted input prefix it
  // starts at. The host ledger is seeded with it; an absent field is zero.
  let stdinSeed: number | undefined;
  if (response['stdinSeed'] !== undefined && response['stdinSeed'] !== null) {
    const seed = exactCount(response['stdinSeed']);
    // Zero is the ordinary prefix, not a seed: a seam-enabled worker that was
    // not told otherwise reports it, and a product worker omits the field.
    if (seed === null || stdin === null)
      return fail('reserve acknowledgement has an invalid stdin seed');
    if (seed > 0) stdinSeed = seed;
  }
  if (input.referenceBufferBytes !== undefined) {
    const size = input.referenceBufferBytes;
    if (!Number.isSafeInteger(size) || size < 1 || size > input.dataFrameMax)
      return fail('reference buffer size is outside the frame bound');
    try {
      const stdio = response['stdio'];
      if (typeof stdio !== 'object' || stdio === null)
        return fail('reserve acknowledgement has no reference endpoints');
      const referencePipes = referencePipeNames(
        {
          ...stdio,
          transport: response['transport'],
          stdin: (stdio as Record<string, unknown>)['stdin'] ?? null,
        },
        input.wantsStdin,
      );
      // Capture charges producerBufferedBytes + maxBatchBytes. The supplied
      // onread buffer IS the borrowed batch; there is no second producer queue.
      const bounds = { producerBufferedBytes: 0, maxBatchBytes: size };
      return {
        ok: true,
        value: {
          reservationId,
          streamIds: { stdin, stdout, stderr },
          referencePipes,
          ...(stdinSeed === undefined ? {} : { stdinSeed }),
          outputCredit: { stdout: { ...bounds }, stderr: { ...bounds } },
        },
      };
    } catch {
      return fail('reserve acknowledgement has invalid reference endpoints');
    }
  }
  if (response['transport'] !== undefined)
    return fail(
      'reserve acknowledgement selected an unexpected byte transport',
    );
  const creditRaw = response['outputCredit'];
  if (typeof creditRaw !== 'object' || creditRaw === null) {
    return fail('reserve acknowledgement has no output credit');
  }
  const credit = creditRaw as Record<string, unknown>;
  const bounds = (name: 'stdout' | 'stderr') => {
    const entry = credit[name];
    if (typeof entry !== 'object' || entry === null) {
      return null;
    }
    const value = entry as Record<string, unknown>;
    const producer = exactPositive(value['producerBufferedBytes']);
    const batch = exactPositive(value['maxBatchBytes']);
    if (producer === null || batch === null || batch > input.dataFrameMax) {
      return null;
    }
    return {
      // The worker's own queue, the socket readable buffer and one in-flight
      // frame are all charged before capture preparation.
      producerBufferedBytes: producer + input.socketHighWaterMark + batch,
      maxBatchBytes: batch,
    };
  };
  const stdoutBounds = bounds('stdout');
  const stderrBounds = bounds('stderr');
  if (stdoutBounds === null || stderrBounds === null) {
    return fail('reserve acknowledgement has an invalid output credit');
  }
  return {
    ok: true,
    value: {
      reservationId,
      streamIds: { stdin, stdout, stderr },
      ...(stdinSeed === undefined ? {} : { stdinSeed }),
      outputCredit: { stdout: stdoutBounds, stderr: stderrBounds },
    },
  };
}

/**
 * Validate the worker's cancellation escalation: the graceful step it had (or
 * the honest absence of one), the instants of every step that happened and the
 * scope forced cleanup acted within. Instants are native monotonic milliseconds,
 * so a sequence that runs backwards is refused rather than projected as a
 * fabricated order.
 */
export function parseEscalation(raw: unknown): NativeEscalation | null {
  if (typeof raw !== 'object' || raw === null) return null;
  const view = raw as Record<string, unknown>;
  const action = view['gracefulAction'];
  if (
    action !== 'stdin-close' &&
    action !== 'interrupt' &&
    action !== 'none' &&
    action !== 'unavailable'
  )
    return null;
  const requested = exactCount(view['requestedAtNativeMs']);
  const forced = exactCount(view['forcedAtNativeMs']);
  if (requested === null || requested === 0 || forced === null) return null;
  if (forced !== 0 && forced < requested) return null;
  const detail = view['gracefulDetail'];
  if (detail !== undefined && detail !== null && typeof detail !== 'string')
    return null;
  // An absent graceful step has to say why; a present one must not carry a
  // reason for an absence it does not have.
  if (action === 'unavailable') {
    if (typeof detail !== 'string' || detail.length === 0) return null;
  } else if (typeof detail === 'string' && detail.length > 0) {
    return null;
  }
  const inputClosed = optionalCount(view['inputClosedAtNativeMs']);
  const discarded = optionalCount(view['discardedBytes']);
  const completed = optionalCount(view['cleanupCompletedAtNativeMs']);
  if (inputClosed === null || discarded === null || completed === null)
    return null;
  if (completed !== 0 && completed < requested) return null;
  const scope = view['forcedScope'];
  if (scope !== undefined && scope !== null && !isCleanupScope(scope))
    return null;
  if (forced !== 0 && scope === undefined) return null;
  return {
    gracefulAction: action,
    gracefulDetail: typeof detail === 'string' ? detail : null,
    requestedAtNativeMs: requested,
    inputClosedAtNativeMs: inputClosed,
    discardedBytes: discarded,
    forcedAtNativeMs: forced,
    forcedScope: isCleanupScope(scope) ? scope : null,
    cleanupCompletedAtNativeMs: completed,
  };
}

/** An exact non-negative count, with a missing member read as zero. */
function optionalCount(value: unknown): number | null {
  if (value === undefined || value === null) return 0;
  return exactCount(value);
}

/** The record's descendant census, present only when the record carries one. */
function descendantFacts(value: unknown): {
  descendants?: { detachedUncertain: number | null };
} {
  if (typeof value !== 'object' || value === null) return {};
  return {
    descendants: {
      detachedUncertain: exactCount(
        (value as { detachedUncertain?: unknown }).detachedUncertain,
      ),
    },
  };
}

/** Map worker cleanup facts honestly; an absent or partial ack is not proof. */
export function mapCleanupFacts(
  cleanup: unknown,
  operationId: string,
  fallbackScope: CleanupScope,
  descendants?: unknown,
): CleanupFacts {
  const descendantField = descendantFacts(descendants);
  if (typeof cleanup !== 'object' || cleanup === null) {
    return {
      scope: fallbackScope,
      complete: false,
      certainty: 'uncertain',
      pending: [operationId],
      ...descendantField,
    };
  }
  const view = cleanup as Partial<OwnershipCleanupView>;
  // The producer's declared scope wins; the worker's HELLO scope covers a
  // producer that declares none.
  const declared = (cleanup as { scope?: unknown }).scope;
  const scope = isCleanupScope(declared) ? declared : fallbackScope;
  const predicates = cleanupPredicatesOf(view);
  if (view.certainty === 'uncertain' || view.certainty === 'pending') {
    // An explicit uncertainty from the producer is authoritative and is never
    // upgraded by dimensions that happen to look complete.
    return {
      scope,
      complete: false,
      certainty: 'uncertain',
      pending: [operationId],
      ...(predicates === null ? {} : { predicates }),
      ...descendantField,
    };
  }
  const complete =
    view.jobEmptiness === 'empty' &&
    view.finalization === 'complete' &&
    view.pendingIo === 'none';
  // A legacy producer that omits certainty still proves by its dimensions.
  return {
    scope,
    complete,
    certainty: complete ? 'proved' : 'uncertain',
    pending: complete ? [] : [operationId],
    ...(predicates === null ? {} : { predicates }),
    ...descendantField,
  };
}

/** The lifecycle.md 6.1 predicate leaves a producer actually reported. */
function cleanupPredicatesOf(
  view: Partial<OwnershipCleanupView>,
): CleanupPredicates | null {
  if (
    view.termination === undefined ||
    view.jobEmptiness === undefined ||
    view.pendingIo === undefined ||
    view.finalization === undefined
  )
    return null;
  return {
    termination: view.termination,
    ownedScope: view.jobEmptiness,
    pendingIo: view.pendingIo,
    finalization: view.finalization,
  };
}

/**
 * A consumer terminal record carries the worker's cleanup view directly. Only
 * the values that producer variant defines are accepted; a malformed dimension,
 * including an unknown certainty, is a rejected record rather than an omission.
 */
function exactConsumerCleanup(value: unknown): boolean {
  if (value === undefined || value === null) return true;
  if (typeof value !== 'object' || Array.isArray(value)) return false;
  const fields = value as Record<string, unknown>;
  const allowed: Record<string, readonly string[]> = {
    termination: ['not-requested', 'requested', 'observed'],
    jobEmptiness: ['unknown', 'active', 'empty'],
    pendingIo: ['none', 'pending'],
    finalization: ['pending', 'complete'],
    certainty: ['pending', 'uncertain', 'proved'],
  };
  for (const [field, values] of Object.entries(allowed)) {
    const present = fields[field];
    if (present === undefined) continue;
    if (typeof present !== 'string' || !values.includes(present)) return false;
  }
  return true;
}

/**
 * The outer ownership snapshot proves cleanup only when it reports every
 * dimension: an empty job, no pending I/O and complete finalization. A null or
 * pending snapshot keeps the native owner reachable.
 */
export function provedOuterCleanup(
  snapshot: OwnershipSnapshot | null,
): boolean {
  return (
    snapshot !== null &&
    snapshot.cleanup !== null &&
    snapshot.cleanup.certainty === 'proved' &&
    snapshot.cleanup.jobEmptiness === 'empty' &&
    snapshot.cleanup.pendingIo === 'none' &&
    snapshot.cleanup.finalization === 'complete'
  );
}

interface PendingCleanup {
  readonly promise: Promise<Record<string, unknown>>;
  resolve(value: Record<string, unknown>): void;
  reject(reason: OperationError): void;
  timer: NodeJS.Timeout;
}

interface OperationChannel {
  /** Optional Node byte strategy; control, claims and native ownership stay shared. */
  referenceBytes: NodeReferenceBytes | null;
  operationId: string;
  owner: Owner;
  config: CapturedProcessConfig;
  streams: ProcessStreamAllocation;
  onOutput: SpawnInput['onOutput'];
  onProducerEnd: SpawnInput['onProducerEnd'];
  onExit: SpawnInput['onExit'];
  onDeadline: SpawnInput['onDeadline'];
  onCleanup: SpawnInput['onCleanup'];
  onFailure: SpawnInput['onFailure'];
  onInputProgress: SpawnInput['onInputProgress'];
  stdinCredit: number;
  stdinOffset: number;
  /** Cumulative bytes the worker reported writing to the child stdin. */
  stdinWritten: number;
  /** Cumulative bytes the worker reported discarding before the child stdin. */
  stdinDiscarded: number;
  /** Last input progress reported to the broker, for monotonicity. */
  inputProgress: { writtenBytes: number; discardedBytes: number } | null;
  outputChain: { stdout: Promise<void>; stderr: Promise<void> };
  fences: { stdout: OutputFence; stderr: OutputFence };
  cleanup: CleanupFacts;
  /** The worker's cancellation escalation, once its record carries one. */
  escalation?: NativeEscalation | null;
  terminal: boolean;
  exitMerged: boolean;
  spawnAccepted: boolean;
  eofTimers: { stdout: NodeJS.Timeout | null; stderr: NodeJS.Timeout | null };
  /** Broker callbacks queued but not yet settled for this operation. */
  pendingCallbacks: number;
  /** New output frames are refused while a release drains the callbacks. */
  intakeStopped: boolean;
  /** A producer end was reported to the broker for this direction. */
  ended: { stdout: boolean; stderr: boolean };
  /** The one stdin fence this operation accepted, remembered across retries. */
  stdinFence: { finalOffset: ExactU64; applied: boolean } | null;
  /** Graph execution for this channel; null for one-process operations. */
  pipeline: PipelineChannel | null;
  /** Exact terminal mode; null for byte and graph channels. */
  terminalMode: TerminalChannel | null;
  /** Output bytes the worker reports holding, by stream number. */
  workerBuffered: Map<number, number>;
}

/** One exposed out reader of a pipeline; edges never create one. */
interface PipelineReader {
  readonly streamNumber: number;
  readonly stageIndex: number;
  readonly direction: 'stdout' | 'stderr';
  readonly fence: OutputFence;
  chain: Promise<void>;
  ended: boolean;
  eofTimer: NodeJS.Timeout | null;
  pendingCallbacks: number;
  intakeStopped: boolean;
  /** The accepted prefix; a frame is borrowed only at this exact offset. */
  arrival: number;
  /** One DATA frame is on the wire until its callback returns the ACK. */
  outstanding: boolean;
  /** A producer end held until every borrowed callback settles. */
  pendingEof: ExactU64 | null;
  /** Native time the deferred producer end was observed. */
  pendingEofObservedAt: number | null;
}

type PipelinePendingEvent =
  | { readonly k: 'stage-exit'; readonly fact: PipelineStageExitFact }
  | { readonly k: 'consumer'; readonly fact: PipelineConsumerFact };

interface ConsumerDelivered {
  readonly eofs: Set<number>;
  readonly closures: Set<number>;
  readonly settlements: Set<number>;
  readonly decisions: Set<number>;
  /** Latest delivered revision per `decisionSequence:stageIndex` target. */
  readonly stops: Map<string, number>;
  readonly exits: Set<number>;
}

interface PipelineChannel {
  readonly config: PipelineLaunchConfig;
  readonly streams: PipelineStreamAllocation;
  readonly readers: Map<number, PipelineReader>;
  readonly onOutput: PipelineSpawnInput['onOutput'];
  readonly onProducerEnd: PipelineSpawnInput['onProducerEnd'];
  readonly onStageExit: PipelineSpawnInput['onStageExit'];
  readonly onStageLaunch: PipelineSpawnInput['onStageLaunch'];
  readonly onExit: PipelineSpawnInput['onExit'];
  readonly onDeadline: PipelineSpawnInput['onDeadline'];
  readonly onFailure: PipelineSpawnInput['onFailure'];
  readonly completion: 'strict' | 'consumer';
  /** Owned by a consumer channel only; strict keeps no consumer policy state. */
  consumerLedger: PipelineConsumerLedger | null;
  readonly onConsumerFact: ((fact: PipelineConsumerFact) => void) | null;
  readonly onConsumerControlLost: PipelineSpawnInput['onConsumerControlLost'];
  pendingConsumerControlLoss: OperationError | null;
  readonly stageExits: Map<number, PipelineStageExitFact>;
  readonly launched: Set<number>;
  readonly finalStage: number;
  /** The latest acknowledged graph bound in native milliseconds. */
  graphDeadlineNativeMs: number;
  /** The first published deadline decision; identical repetitions are ignored. */
  deadlineFact: PipelineDeadlineFact | null;
  /** The spawn decision (accepted, refused or uncertain) has been recorded. */
  launchDecided: boolean;
  /** Every stage was acknowledged launched; only then may an exit be trusted. */
  launchComplete: boolean;
  /**
   * One ordered queue of stage exits and consumer facts held until the launch
   * decision is known; never two independently drained raw sequences.
   */
  readonly pendingEvents: PipelinePendingEvent[];
  /** Facts already handed to the broker; replay never repeats one. */
  readonly delivered: ConsumerDelivered;
  /** A timely final exit held until the launch decision is known. */
  deferredExit: Record<string, unknown> | null;
  /** The validated final exit fact, retained for replay consistency. */
  finalExit: {
    exitCode: number | null;
    signal: string | null;
    atNativeMs: number;
    certainty: 'proved' | 'uncertain';
  } | null;
  /** A recovered final exit held behind the launch decision. */
  deferredFinal: NonNullable<PipelineChannel['finalExit']> | null;
  exitDelivered: boolean;
  failureReported: boolean;
  launchFacts: readonly PipelineStageLaunchFact[] | null;
}

interface TerminalResizeRecord {
  readonly requestId: string;
  readonly geometry: TerminalGeometry;
  result: TerminalResizeOutcome | null;
}

interface TerminalCloseRecord {
  readonly requestId: string;
  readonly direction: StreamDirection | null;
  readonly finalOffset: number | null;
  readonly drainDeadlineNativeMs: number;
  result: PipeConnectionCloseResult | null;
  pending: Promise<PipeConnectionCloseResult> | null;
}

interface TerminalStdinCloseRecord {
  readonly requestId: string;
  readonly finalOffset: number;
  readonly drainDeadlineNativeMs: number;
  accepted: boolean;
  pending: Promise<StdinFenceOutcome> | null;
}

/**
 * Exact retained terminal mode. The terminal allocation is the public identity;
 * the generic `streams` fields only satisfy the shared channel shape and are
 * never read or exposed on a terminal path.
 */
interface TerminalChannel {
  readonly allocation: TerminalStreamAllocation;
  readonly inputSource: 'closed' | 'pipe' | 'file';
  readonly deadlineNativeMs: number;
  readonly ledger: TerminalLedger;
  readonly fence: OutputFence;
  readonly onOutput: TerminalSpawnInput['onOutput'];
  readonly onProducerEnd: TerminalSpawnInput['onProducerEnd'];
  readonly onInputProgress: TerminalSpawnInput['onInputProgress'];
  readonly onExit: TerminalSpawnInput['onExit'];
  readonly onDeadline: TerminalSpawnInput['onDeadline'];
  readonly onCleanup: TerminalSpawnInput['onCleanup'];
  readonly onFailure: TerminalSpawnInput['onFailure'];
  readonly onTerminalSnapshot: TerminalSpawnInput['onTerminalSnapshot'];
  pendingCallbacks: number;
  pendingEnd: ProducerEndFact | null;
  arrivalOffset: number;
  outputEnd: ProducerEndFact | null;
  observedEnd: ProducerEndFact | null;
  observedExit: ProcessExitFact | null;
  observedDeadline: TerminalSnapshot['deadline'];
  launchReady: boolean;
  readonly launchBarrier: Promise<void>;
  readonly settleLaunchBarrier: () => void;
  /** The completed spawn ACK's original snapshot and initial geometry. */
  initialSnapshot: TerminalSnapshot | null;
  initialGeometry: (TerminalGeometry & { readonly requestId: string }) | null;
  readonly resizeCommands: Map<string, TerminalResizeRecord>;
  readonly closeCommands: Map<'in' | 'out' | 'whole', TerminalCloseRecord>;
  stdinCloseCommand: TerminalStdinCloseRecord | null;
}

interface ClaimState extends LaunchClaim {
  readonly owner: Owner;
  readonly operationId: string;
  readonly requestId: string;
  readonly signal: AbortSignal;
  revoked: boolean;
  error: OperationError | null;
  channel: OperationChannel | null;
  spawnAccepted: boolean;
  reservationId: number | null;
  /**
   * Exact lifecycle stage of this claim. Completion is only ever reported from
   * the stage that was actually reached, never inferred from a missing map
   * entry.
   */
  stage: ClaimStage;
  /** A spawn request is outstanding and may still create native state. */
  spawnInFlight: boolean;
}

type ClaimStage =
  /** Registered here only; the worker owns nothing for it. */
  | 'claimed'
  /** A worker reservation exists; no operation was spawned. */
  | 'allocated'
  /** The worker accepted the spawn; an operation is live. */
  | 'started'
  /** The worker proved this operation gone; only the owner remains. */
  | 'released'
  /** The outer ownership snapshot proved cleanup. Terminal. */
  | 'closed';

class FramedConnection {
  private failed = false;

  constructor(
    private readonly socket: net.Socket,
    private readonly epoch: number,
    private readonly onFrame: (frame: Frame) => void,
    private readonly onFailure: (reason: OperationError) => void,
    private readonly parser: FrameParser = new FrameParser(),
    private readonly onChunk: (bytes: number, writable: number) => void = () =>
      undefined,
    /**
     * The configured control-queue bound for the control connection:
     * `limits.control.queueMaxBytes` in total, of which the last
     * `priorityReserveBytes` only priority-class frames may use. The data
     * connection keeps its own fixed outbound budget.
     */
    private readonly controlBudget: ControlQueueBudget | null = null,
  ) {
    socket.on('data', (chunk: Buffer) => {
      this.onChunk(chunk.length, socket.writableLength);
      try {
        this.parser.push(chunk);
      } catch (cause) {
        this.fail(cause);
        return;
      }
      this.pump();
    });
    socket.on('error', (cause) => {
      this.fail(transportFailure(cause));
    });
    socket.on('close', () => {
      this.fail(
        error('NATIVE_HANDLE_STALE', 'running', 'worker connection closed'),
      );
    });
  }

  /** True once this connection has proved it can no longer carry frames. */
  get failedNow(): boolean {
    return this.failed;
  }

  get readableHighWaterMark(): number {
    return this.socket.readableHighWaterMark;
  }

  get writableLength(): number {
    return this.socket.writableLength;
  }

  /** Bytes received from the worker and not yet consumed by the broker. */
  get readableBuffered(): number {
    return this.socket.readableLength + this.parser.buffered;
  }

  /**
   * Dispatch every frame the parser already holds, including frames that
   * arrived in the same chunk as HELLO. Safe to call once at adoption.
   */
  pump(): void {
    try {
      for (
        let frame = this.parser.next();
        frame !== null;
        frame = this.parser.next()
      ) {
        requireEpoch(frame.header, this.epoch);
        this.onFrame(frame);
      }
    } catch (cause) {
      this.fail(cause);
    }
  }

  write(
    frameType: number,
    direction: Direction,
    streamNumber: number,
    byteOffset: number,
    payload: Buffer,
  ): void {
    if (this.failed) {
      throw error(
        'NATIVE_HANDLE_STALE',
        'running',
        'worker connection is closed',
      );
    }
    const encoded = encodeFrame(
      {
        frameType: frameType as FrameHeader['frameType'],
        direction,
        streamNumber,
        byteOffset,
        payloadLength: payload.length,
        incarnationEpoch: this.epoch,
      },
      payload,
    );
    const bound =
      this.controlBudget === null
        ? OUTBOUND_BUDGET
        : frameClass(frameType) === 'priority'
          ? this.controlBudget.queueMaxBytes
          : this.controlBudget.queueMaxBytes -
            this.controlBudget.priorityReserveBytes;
    if (this.socket.writableLength + encoded.length > bound) {
      throw error(
        'CONTROL_CAPACITY',
        'running',
        this.controlBudget === null
          ? 'worker output exceeded its bounded queue'
          : 'the control queue reached limits.control.queueMaxBytes',
        this.controlBudget === null
          ? {}
          : {
              dimension:
                frameClass(frameType) === 'priority'
                  ? 'control.queueMaxBytes'
                  : 'control.priorityReserveBytes',
              retryable: true,
            },
      );
    }
    this.socket.write(encoded);
  }

  close(): void {
    this.failed = true;
    this.socket.destroy();
  }

  private fail(cause: unknown): void {
    if (this.failed) {
      return;
    }
    this.failed = true;
    this.onFailure(
      cause instanceof FrameError
        ? error(cause.code, 'running', cause.message)
        : isOperationError(cause)
          ? cause
          : error('PROTOCOL_VIOLATION', 'running', String(cause)),
    );
    this.socket.destroy();
  }
}

function isOperationError(value: unknown): value is OperationError {
  return (
    typeof value === 'object' &&
    value !== null &&
    'code' in value &&
    'phase' in value &&
    'message' in value
  );
}

export interface NativeBackendOptions {
  readonly bytePath?: 'rust' | 'node-reference';
  readonly root?: string;
  readonly owner: Owner;
  readonly workerArgs?: readonly string[];
  readonly environment?: CapturedProcessConfig['env'];
  /**
   * An already loaded ownership binding. It skips artifact discovery and
   * hashing, and its manifest is still held to the product worker rule. The
   * worker token remains per instance; the binding itself carries no session
   * state into this backend.
   */
  readonly bootstrap?: OwnershipBootstrap;
  /**
   * The transport the provisioned addon gives the broker. The product default
   * follows the host: a Windows named pipe the broker serves, or the two
   * descriptors a Unix addon creates for the claim. Selecting it here is how the
   * descriptor path is exercised on a host whose own addon names a pipe.
   */
  readonly workerTransport?: 'named-pipe' | 'descriptors';
  /**
   * Test seam for the descriptor transport: wrap one broker descriptor in a
   * duplex socket. The default wraps it in a `net.Socket`, which takes ownership
   * of the descriptor.
   */
  readonly adoptWorkerSocket?: (fd: number) => net.Socket;
  /** Development trace sink; per-event evidence only, never authority. */
  readonly trace?: (event: Record<string, unknown>) => void;
  /**
   * Optional native stage-timing observer. A fact that was not observed or
   * cannot be ordered contributes no sample; observation never affects an
   * operation.
   */
  readonly diagnostics?: NativeTimingSink;
  /**
   * The configured control-queue bound (`limits.control`) applied to frames
   * this broker queues on the worker control connection. Absent means the
   * reviewed defaults.
   */
  readonly control?: ControlQueueBudget;
  /**
   * Override the control-request wait cap (default 10_000 ms). Used by
   * deterministic waiter witnesses; product callers omit it.
   */
  readonly controlTimeoutMs?: number;
}

export interface ControlQueueBudget {
  readonly queueMaxBytes: number;
  readonly priorityReserveBytes: number;
}

/** Bytes this broker holds in one worker transport, by direction. */
/** One terminal-close attempt: its result, or the refusal it threw. */
type CloseOutcome =
  | { readonly ok: true; readonly value: PipeConnectionCloseResult }
  | { readonly ok: false; readonly error: OperationError };

/** Bounded retention of first close outcomes, per target. */
const CLOSE_OUTCOME_LIMIT = 32;
/** The declared cancellation grace (lifecycle 5.4), in native milliseconds. */
const CANCEL_GRACE_NATIVE_MS = 2_000;

export interface TransportQueuedBytes {
  /** Received from the worker, not yet consumed (socket buffer and parser). */
  readonly inbound: number;
  /** Queued toward the worker on the data connection. */
  readonly outboundData: number;
  /** Queued toward the worker on the control connection. */
  readonly outboundControl: number;
  /** Output bytes the worker itself reports holding, per live operation. */
  readonly workerBuffered: number;
}

export interface NativeTimingSink {
  timing(
    stage: 'native-dispatch' | 'first-byte',
    durationMs: number,
    owner: { readonly sessionId: string; readonly generation: number },
  ): void;
}

/** Only an explicit boolean is a declaration; absence is not a denial. */
function declaredFlag(value: unknown): boolean | null {
  return value === true ? true : value === false ? false : null;
}

export class NativeProcessBackend implements ProcessBackend {
  private readonly options: NativeBackendOptions;
  private readonly endpointBindings: NativeEndpointBindings;
  private pipeAdapter: NativePipeTransport | null = null;
  /** The ownership scope the worker declared in its HELLO (host family before). */
  private workerCleanupScope: CleanupScope = hostCleanupScope();
  /** How sure the worker says its own cleanup is: its HELLO certainty. */
  private workerCleanupCertainty: 'supported' | 'uncertain' | null = null;
  /**
   * What the worker declared about itself in its HELLO. Only an explicit `false`
   * narrows the provisioned manifest; an absent member leaves it unchanged.
   */
  private workerDeclared: {
    readonly terminal: boolean | null;
    readonly pipelines: boolean | null;
    readonly userPipes: boolean | null;
    readonly oneWayPipes: boolean | null;
  } | null = null;
  /** The worker's own bounds; every broker limit it declares is a maximum. */
  private workerLimits: Record<string, unknown> | null = null;
  private bootstrap: OwnershipBootstrap | null = null;
  private bootstrapFailure: string | null = null;
  private workerIncarnation: string | null = null;
  /** Nondecreasing worker epoch this backend assigns to each restarted worker. */
  private incarnationEpoch = 0;
  private workerToken: string | null = null;
  private epoch = 0;
  private control: FramedConnection | null = null;
  private data: FramedConnection | null = null;
  private readonly pending = new Map<string, Pending>();
  /** Release answers are keyed by request id; cleanup queries by operation. */
  private readonly releaseWaiters = new Map<string, PendingCleanup>();
  private readonly interruptWaiters = new Map<string, PendingCleanup>();
  /** First settled terminal-close outcome per target (PTY-04 idempotence). */
  private readonly terminalCloseSettled = new Map<string, CloseOutcome>();
  /**
   * Cancels whose declared grace the worker may still be running, by operation:
   * the native instant the request went out. Retiring the worker inside that
   * window ends the tree with an unreported kill, which would make a forced
   * step look like it never happened.
   */
  private readonly cancelGrace = new Map<string, number>();
  private readonly queryWaiters = new Map<string, PendingCleanup>();
  private readonly operations = new Map<string, OperationChannel>();
  /** Byte channels whose process exited on its own, with no cancel requested. */
  private readonly naturalExits = new WeakSet<OperationChannel>();
  private readonly claims = new Map<string, ClaimState>();
  private readonly reservations = new Map<
    string,
    {
      reservationId: number;
      streamIds: { stdin: number | null; stdout: number; stderr: number };
      referencePipes?: ReferencePipeNames;
      /** Every graph number, including interior edges that are never exposed. */
      numbers?: readonly number[];
      pipeline?: {
        readonly stages: readonly PipelineStageStreamIds[];
        readonly stdinMode: PipelineGraphStdin;
        /** The negotiated completion mode is stored natively, never re-inferred. */
        readonly completion: 'strict' | 'consumer';
      };
      terminal?: {
        readonly input: number;
        readonly output: number;
        readonly inputSource: 'closed' | 'pipe' | 'file';
      };
    }
  >();
  private startPromise: Promise<void> | null = null;
  private starting = false;
  private closing: Promise<CleanupFacts> | null = null;
  /** Exact claim objects whose owner-level cleanup was proved. */
  private readonly completedClaims = new WeakSet<object>();
  /**
   * Exact claims retired without a proof of their descendants. They are finished
   * for admission so a restart can claim again, but they are never completed: a
   * later release must not read the absence of an owner as a proof.
   */
  private readonly unprovedRetirements = new WeakSet<object>();
  /**
   * The exact native owner this backend watches. The subscription is installed
   * before start can finish the owner, so a terminal proof is captured even if
   * the entry becomes prunable before a close is ever requested.
   */
  private ownerToken: string | null = null;
  private ownerProof: OwnershipSnapshot | null = null;
  /** Observation survives consuming the exact owner watch during retirement. */
  private retiredOwnerProved = false;
  private retiredOwnerIncarnation: string | null = null;
  private teardownRequested = false;
  private ownerSubscription: (() => void) | null = null;
  /** The one close promise, retained only while it is still pending. */
  private pendingClose: Promise<OwnershipSnapshot | null> | null = null;
  private nextRequest = 1;
  private intentionalClose = false;

  constructor(options: NativeBackendOptions) {
    this.options = options;
    this.endpointBindings = new NativeEndpointBindings({
      owner: options.owner,
      now: () => {
        this.ensureBootstrap();
        return this.nativeNow();
      },
      start: () => this.startWorker(),
      incarnation: () => this.workerIncarnation,
      request: (payload, deadline) =>
        this.request(
          String(payload['requestId']),
          {
            v: 1,
            epoch: this.epoch,
            ...payload,
          },
          deadline,
        ),
      numberInUse: (number) =>
        (this.pipeAdapter?.ownsNumber(number) ?? false) ||
        this.channelForStream(number) !== null ||
        this.reservationOwnsNumber(number),
    });
  }

  get pipeTransport(): NativePipeTransport {
    if (this.pipeAdapter === null) {
      const enabled =
        this.ensureBootstrap() &&
        this.bootstrap?.manifest.worker.nativePipes === true &&
        this.options.bytePath !== 'node-reference';
      this.pipeAdapter = new NativePipeTransport(
        {
          owner: this.options.owner,
          now: () => {
            this.ensureBootstrap();
            return this.nativeNow();
          },
          start: () => this.startWorker(),
          incarnation: () => this.workerIncarnation,
          request: (payload, deadline) =>
            this.request(
              String(payload['requestId']),
              {
                ...payload,
                v: 1,
                epoch: this.epoch,
              },
              deadline,
            ),
          sendControl: (payload) =>
            this.controlConnection().write(
              FRAME_TYPE.STATUS,
              'out',
              0,
              0,
              Buffer.from(
                JSON.stringify({ ...payload, v: 1, epoch: this.epoch }),
              ),
            ),
          sendData: (number, offset, bytes) =>
            this.dataConnection().write(
              FRAME_TYPE.DATA,
              'in',
              number,
              offset,
              Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength),
            ),
          numberInUse: (number) =>
            this.endpointBindings.ownsNumber(number) ||
            this.channelForStream(number) !== null ||
            this.reservationOwnsNumber(number),
          retireWhenSoleOwner: (endpointId, deadline) => {
            if (
              this.pipeAdapter?.size !== 1 ||
              !this.pipeAdapter.ownsEndpoint(endpointId) ||
              this.pipeAdapter.opening
            )
              return Promise.resolve({
                scope: this.workerCleanupScope,
                complete: false,
                certainty: 'uncertain',
                pending: [endpointId],
              });
            return this.retirePipeWorker(deadline);
          },
        },
        {
          enabled,
          workerDenied: () => this.workerDeclared?.userPipes === false,
          oneWayDeclared: () => this.workerDeclared?.oneWayPipes === true,
          oneWayNarrowed: () =>
            this.workerDeclared !== null &&
            this.workerDeclared.oneWayPipes !== true,
        },
      );
    }
    return this.pipeAdapter;
  }

  /** Host disposal of a dedicated pipe worker; never invoked by a single stream close. */
  async retirePipeWorker(deadlineNativeMs: number): Promise<CleanupFacts> {
    this.teardownRequested = true;
    if (
      this.operations.size > 0 ||
      this.claims.size > 0 ||
      this.reservations.size > 0 ||
      this.endpointBindings.size > 0 ||
      this.endpointBindings.opening
    )
      return {
        scope: this.workerCleanupScope,
        complete: false,
        certainty: 'uncertain',
        pending: ['native-owner'],
      };
    if (this.workerToken !== null)
      return this.closeWorker(this.workerToken, deadlineNativeMs);
    this.pipeAdapter?.workerRetired();
    return {
      scope: this.workerCleanupScope,
      complete: true,
      certainty: 'proved',
      pending: [],
    };
  }

  readonly endpointIdentity: EndpointIdentityBackend &
    NativeOwnerDiagnosticProvider &
    NativeEndpointDiagnosticProvider = {
    diagnosticNativeOwner: () => this.diagnosticNativeOwner(),
    diagnosticNativeEndpoint: (input) =>
      this.endpointBindings.diagnosticNativeEndpoint(input),
    clock: () => {
      this.ensureBootstrap();
      return {
        capability: { kind: 'monotonic', suspendAware: true },
        nowMs: () => this.nativeNow(),
      };
    },
    open: (input) => {
      if (
        !this.ensureBootstrap() ||
        this.bootstrap?.manifest.worker.endpointIdentity !== true
      )
        return Promise.reject(
          error(
            'CAPABILITY_UNAVAILABLE',
            'admission',
            'The provisioned worker has no endpoint identity transport.',
          ),
        );
      return this.endpointBindings.open(input);
    },
    release: async (input) => {
      const released = await this.endpointBindings.release(input);
      if (this.endpointBindings.opening) return false;
      if (released && this.endpointBindings.size > 0) return true;
      if (
        (this.pipeAdapter?.size ?? 0) > 0 ||
        this.pipeAdapter?.opening ||
        this.starting ||
        this.operations.size > 0
      )
        return released;
      // A lost final acknowledgement can be reconciled by retiring the exact
      // worker. Other endpoint bindings must not be invalidated to do this.
      if (this.endpointBindings.size > 1) return false;
      if (this.workerToken === null) {
        this.endpointBindings.retired();
        return true;
      }
      const facts = await this.closeWorker(
        this.workerToken,
        input.deadlineNativeMs,
      );
      if (!facts.complete || facts.certainty !== 'proved') return false;
      this.endpointBindings.retired();
      return true;
    },
  };

  /** Cached ownership only: observation never initializes, queries or closes. */
  diagnosticNativeOwner(): NativeDiagnosticObservation<NativeOwnerObservation> {
    const proved = this.ownerProof !== null || this.retiredOwnerProved;
    const state = this.starting
      ? 'starting'
      : proved
        ? 'retired'
        : this.workerToken !== null || this.ownerToken !== null
          ? 'owned'
          : 'not-started';
    return {
      available: true,
      value: {
        owner: {
          sessionId: this.options.owner.sessionId,
          generation: this.options.owner.generation,
        },
        state,
        incarnation: this.workerIncarnation ?? this.retiredOwnerIncarnation,
        cleanupScope: state === 'not-started' ? null : this.workerCleanupScope,
        cleanupCertainty:
          state === 'not-started' ? null : this.workerCleanupCertainty,
        cleanupRequested: this.teardownRequested,
        cleanupProved: proved,
      },
    };
  }

  private trace(event: Record<string, unknown>): void {
    try {
      this.options.trace?.({ at: Date.now(), ...event });
    } catch {
      // A trace sink never affects the operation.
    }
  }

  capabilities(): BackendCapabilities {
    const available = this.ensureBootstrap();
    // A worker that declares a capability unsupported overrides the provisioning
    // manifest: the manifest describes what was shipped, the hello what runs.
    const denied = {
      terminal: this.workerDeclared?.terminal === false,
      pipelines: this.workerDeclared?.pipelines === false,
    };
    // Pipeline graphs are native-captured only and need an exact bundle opt-in.
    const pipeline =
      available &&
      this.bootstrap?.manifest.worker.pipeline === true &&
      this.options.bytePath !== 'node-reference' &&
      !denied.pipelines;
    // Terminal v1 is its own exact opt-in on the native product worker. It is
    // never implied by byte spawn, pipelines or the reference transport.
    const terminal =
      available &&
      this.bootstrap?.manifest.worker.terminalProtocol === 1 &&
      this.options.bytePath !== 'node-reference' &&
      !denied.terminal;
    return {
      byteSpawn: available,
      rawCommandLine:
        available && this.bootstrap?.manifest.worker.rawCommandLine === true,
      pipeline,
      ...(terminal ? { terminalProtocol: 1 as const } : {}),
      // Stage caps need their own exact opt-in; basic pipeline support is not it.
      ...(pipeline &&
      this.bootstrap?.manifest.worker.pipelineStageDeadlines === 1
        ? { pipelineStageDeadlines: 1 as const }
        : {}),
      ...(pipeline &&
      this.bootstrap?.manifest.worker.pipelineConsumerRelay === 1
        ? { pipelineConsumerRelay: 1 as const }
        : {}),
      ownership: available ? this.workerCleanupScope : null,
      clock: { kind: 'monotonic', suspendAware: true },
      deadlineEnforcedNatively: available,
      detail: available
        ? (this.workerDenialDetail() ??
          (process.platform === 'win32'
            ? 'QueryInterruptTimePrecise is documented sleep-inclusive; qualification not run'
            : 'The native monotonic clock is sleep-inclusive on this host; qualification not run'))
        : this.bootstrapFailure,
    };
  }

  /** Names what the worker denied, or null while the manifest still applies. */
  private workerDenialDetail(): string | null {
    const denied: string[] = [];
    if (this.workerDeclared?.terminal === false) denied.push('terminal');
    if (this.workerDeclared?.pipelines === false) denied.push('pipelines');
    if (denied.length === 0) return null;
    return `The worker hello declares ${denied.join(' and ')} unsupported, so the provisioned manifest does not apply.`;
  }

  /** The same denial as a clause for an admission refusal, or nothing. */
  private workerDenialNote(feature: 'terminal' | 'pipelines'): string {
    return this.workerDeclared?.[feature] === false
      ? `: the worker hello declares ${feature} unsupported`
      : '';
  }

  /** The worker's declared bound for one byte limit, when it is lower. */
  private workerByteBound(key: string, broker: number): number {
    return this.workerBound('bytes', key, broker);
  }

  /**
   * One declared worker bound. transport.md:116: the worker's own bound is a
   * maximum, so the broker never sends a frame, chunk or queue bound above it.
   */
  private workerBound(group: string, key: string, broker: number): number {
    const declared = this.workerLimitValue(group, key);
    return declared !== null && declared < broker ? declared : broker;
  }

  private workerLimitValue(group: string, key: string): number | null {
    const block = this.workerLimits?.[group];
    const declared =
      block !== null && typeof block === 'object' && !Array.isArray(block)
        ? (block as Record<string, unknown>)[key]
        : undefined;
    return typeof declared === 'number' &&
      Number.isSafeInteger(declared) &&
      declared > 0
      ? declared
      : null;
  }

  /** The spawn frames carry exactly these effective bounds. */
  private spawnLimits(limits: LimitSet): {
    dataFrameMax: number;
    chunkBytes: number;
    queuedBytesPerStream: number;
    control: { queueMaxBytes: number; priorityReserveBytes: number };
  } {
    return {
      dataFrameMax: this.workerByteBound('dataFrameMax', DATA_FRAME_MAX),
      chunkBytes: this.workerByteBound('dataChunk', limits.bytes.dataChunk),
      queuedBytesPerStream: this.workerByteBound(
        'queuedPerStream',
        limits.bytes.queuedPerStream,
      ),
      // The writer's control-queue bound the worker enforces, narrowed to its
      // declared maximum. Absent on the wire means the worker's constants.
      control: {
        queueMaxBytes: this.workerBound(
          'control',
          'queueMaxBytes',
          limits.control.queueMaxBytes,
        ),
        priorityReserveBytes: this.workerBound(
          'control',
          'priorityReserveBytes',
          limits.control.priorityReserveBytes,
        ),
      },
    };
  }

  private requireRawCommandSupport(config: CapturedProcessConfig): void {
    if (
      config.commandLine !== undefined &&
      this.capabilities().rawCommandLine !== true
    )
      throw error(
        'CAPABILITY_UNAVAILABLE',
        'launch',
        'The provisioned worker does not support structured command files.',
        { capability: 'io.shell' },
      );
  }

  private ensureBootstrap(): boolean {
    if (this.bootstrap !== null) {
      return true;
    }
    const injected = this.options.bootstrap;
    if (injected !== undefined) {
      // The injected binding skips artifact discovery and hashing, but it is
      // held to the same product worker rule as one loaded from disk.
      if (!productWorkerEligible(injected.manifest)) {
        this.bootstrapFailure = `manifest worker kind '${String(
          injected.manifest.worker?.kind,
        )}' is not a product worker`;
        return false;
      }
      if (
        this.options.bytePath === 'node-reference' &&
        !injected.manifest.worker.bytePaths?.includes('node-reference')
      ) {
        this.bootstrapFailure =
          'The provisioned worker has no Node reference transport.';
        return false;
      }
      this.bootstrap = injected;
      return true;
    }
    const loaded = loadOwnershipBootstrap(
      this.options.root === undefined ? {} : { root: this.options.root },
    );
    if (!loaded.available) {
      this.bootstrapFailure = `${loaded.reason}${loaded.detail ? `: ${loaded.detail}` : ''}`;
      return false;
    }
    if (!productWorkerEligible(loaded.bootstrap.manifest)) {
      this.bootstrapFailure = `manifest worker kind '${String(
        loaded.bootstrap.manifest.worker?.kind,
      )}' is not a product worker`;
      return false;
    }
    if (
      this.options.bytePath === 'node-reference' &&
      !loaded.bootstrap.manifest.worker.bytePaths?.includes('node-reference')
    ) {
      this.bootstrapFailure =
        'The provisioned worker has no Node reference transport.';
      return false;
    }
    this.bootstrap = loaded.bootstrap;
    return true;
  }

  clock(): ReturnType<ProcessBackend['clock']> {
    const bootstrap = this.bootstrap;
    if (bootstrap === null) {
      throw error(
        'BACKEND_UNAVAILABLE',
        'running',
        this.bootstrapFailure ?? 'unavailable',
      );
    }
    return {
      capability: { kind: 'monotonic', suspendAware: true },
      nowMs: () => bootstrap.monotonicMillis(),
      // The worker compares its floored observation to an integer deadline.
      // Anchor at the next boundary so admission loses no fractional budget.
      ...(process.platform === 'win32'
        ? { deadlineAnchorMs: () => bootstrap.monotonicMillis() + 1 }
        : {}),
    };
  }

  private nativeNow(): number {
    const bootstrap = this.bootstrap;
    if (bootstrap === null) {
      throw error(
        'BACKEND_UNAVAILABLE',
        'running',
        this.bootstrapFailure ?? 'unavailable',
      );
    }
    return bootstrap.monotonicMillis();
  }

  claim(
    owner: Readonly<Owner>,
    operationId: string,
    requestId: string,
    leaseSignal: AbortSignal,
  ): LaunchClaim {
    if (!this.ensureBootstrap()) {
      throw error(
        'BACKEND_UNAVAILABLE',
        'admission',
        this.bootstrapFailure ?? 'unavailable',
      );
    }
    if (!sameOwner(owner, this.options.owner)) {
      throw error(
        'SESSION_WRONG_BROKER',
        'admission',
        'the claim owner does not belong to this native backend',
      );
    }
    if (
      operationId.length === 0 ||
      operationId.length > 256 ||
      requestId.length === 0 ||
      requestId.length > 256
    ) {
      throw error(
        'ARGUMENT_INVALID',
        'admission',
        'operation identity is not bounded',
      );
    }
    if (this.claims.size >= MAX_ACTIVE_CLAIMS) {
      throw error(
        'CAPACITY_EXCEEDED',
        'admission',
        'this backend already owns a live claim',
        {
          retryable: true,
          dimension: 'operations.activeGlobal',
        },
      );
    }
    const claim: ClaimState = {
      owner,
      operationId,
      requestId,
      signal: leaseSignal,
      revoked: false,
      error: null,
      channel: null,
      spawnAccepted: false,
      reservationId: null,
      stage: 'claimed',
      spawnInFlight: false,
      revoke: (reason) => this.revokeClaim(claim, reason),
    };
    const abort = () => {
      const reason = abortReason(leaseSignal);
      this.revokeClaim(claim, reason);
      const channel = claim.channel ?? this.operations.get(operationId);
      if (channel !== undefined && channel !== null) {
        void this.cancel(claim).catch(() => undefined);
      }
    };
    if (leaseSignal.aborted) {
      abort();
    } else {
      leaseSignal.addEventListener('abort', abort, { once: true });
    }
    this.claims.set(operationId, claim);
    return claim;
  }

  /** A reserved graph number is in use even when it is never exposed. */
  private reservationOwnsNumber(number: number): boolean {
    for (const item of this.reservations.values()) {
      if (Object.values(item.streamIds).includes(number)) return true;
      if (item.numbers?.includes(number) === true) return true;
    }
    return false;
  }

  private revokeClaim(claim: ClaimState, reason: OperationError): void {
    if (claim.revoked) {
      return;
    }
    claim.revoked = true;
    claim.error = reason;
    claim.channel?.referenceBytes?.stop();
  }

  async resolveProgram(input: {
    readonly program: string;
    readonly cwd: string;
    readonly env: Readonly<Record<string, string>>;
  }): Promise<{ path: string | null; error: OperationError | null }> {
    return resolveExecutable(input);
  }

  async allocateStreams(
    claim: LaunchClaim,
    config: CapturedProcessConfig,
  ): Promise<ProcessStreamAllocation> {
    nativeLaunchCommand(config);
    this.requireRawCommandSupport(config);
    await this.startWorker();
    this.requireLive(claim);
    const state = claim as ClaimState;
    if (!sameOwner(state.owner, config.owner)) {
      throw error(
        'ARGUMENT_INVALID',
        'launch',
        'capture owner does not match the claim',
      );
    }
    const wantsStdin = config.stdin === 'pipe';
    const requestId = `reserve-${this.nextRequest++}`;
    const response = await this.request(requestId, {
      v: 1,
      epoch: this.epoch,
      kind: 'reserve',
      requestId,
      operationId: claim.operationId,
      streams: { stdin: wantsStdin, stdout: true, stderr: true },
      limits: config.limits,
      ...(this.options.bytePath === 'node-reference'
        ? { referenceBytes: true }
        : {}),
    });
    if (state.revoked) {
      throw state.error ?? error('SESSION_RESET', 'admission', 'claim revoked');
    }
    const validated = validateReserveAck(response, {
      operationId: claim.operationId,
      workerIncarnation: this.workerIncarnation ?? '',
      wantsStdin,
      dataFrameMax: DATA_FRAME_MAX,
      socketHighWaterMark: this.dataConnection().readableHighWaterMark,
      ...(this.options.bytePath === 'node-reference'
        ? {
            referenceBufferBytes: Math.min(
              config.limits.bytes.dataChunk,
              DATA_FRAME_MAX,
            ),
          }
        : {}),
    });
    if (!validated.ok) {
      throw validated.error;
    }
    const allocation = validated.value;
    state.reservationId = allocation.reservationId;
    state.stage = 'allocated';
    this.reservations.set(claim.operationId, {
      reservationId: allocation.reservationId,
      streamIds: allocation.streamIds,
      ...(allocation.referencePipes === undefined
        ? {}
        : { referencePipes: allocation.referencePipes }),
    });
    const incarnation = this.workerIncarnation;
    if (incarnation === null || incarnation.length === 0) {
      throw error(
        'PROTOCOL_VIOLATION',
        'launch',
        'worker incarnation is unknown',
      );
    }
    return {
      workerIncarnation: incarnation,
      stdin:
        allocation.streamIds.stdin === null
          ? null
          : this.streamRef(
              state.owner,
              claim.operationId,
              allocation.streamIds.stdin,
              'in',
              'process-stdin',
            ),
      stdout: this.streamRef(
        state.owner,
        claim.operationId,
        allocation.streamIds.stdout,
        'out',
        'process-stdout',
      ),
      stderr: this.streamRef(
        state.owner,
        claim.operationId,
        allocation.streamIds.stderr,
        'out',
        'process-stderr',
      ),
      outputCredit: allocation.outputCredit,
      ...(allocation.stdinSeed === undefined
        ? {}
        : { stdinSeed: allocation.stdinSeed }),
    };
  }

  async allocatePipelineStreams(
    claim: LaunchClaim,
    config: PipelineLaunchConfig,
  ): Promise<PipelineStreamAllocation> {
    if (this.capabilities().pipeline !== true) {
      throw error(
        'CAPABILITY_UNAVAILABLE',
        'launch',
        `The provisioned worker does not support direct native pipelines${this.workerDenialNote('pipelines')}.`,
        { capability: 'io.process.pipeline', certainty: 'proved' },
      );
    }
    const stageDeadlines = this.capabilities().pipelineStageDeadlines === 1;
    if (
      !stageDeadlines &&
      config.stages.some((stage) => stage.deadlineNativeMs !== null)
    ) {
      // Basic pipeline support does not imply the stage-deadline wire. Refuse
      // explicit caps before the reservation creates any native state.
      throw error(
        'CAPABILITY_UNAVAILABLE',
        'launch',
        'The provisioned worker does not negotiate pipeline stage deadlines.',
        { capability: 'io.process.pipeline', certainty: 'proved' },
      );
    }
    const shaped = validatePipelineLaunch(config);
    if (!shaped.ok) throw shaped.error;
    const modes = shaped.value;
    const completion = config.completion ?? 'strict';
    if (completion === 'consumer') {
      // The relay wire and the unchanged consumer thread demand are both proved
      // before a worker is started or a reservation creates any native state.
      if (this.capabilities().pipelineConsumerRelay !== 1) {
        throw error(
          'CAPABILITY_UNAVAILABLE',
          'launch',
          'The provisioned worker does not negotiate consumer relay.',
          { capability: 'io.process.pipeline', certainty: 'proved' },
        );
      }
      const threadNeed = 2 * modes.length + 2 + (modes[0] === 'pipe' ? 1 : 0);
      if (threadNeed > config.limits.threads.blockingPoolPerWorker) {
        throw error(
          'CAPACITY_EXCEEDED',
          'launch',
          'The consumer pipeline exceeds its captured worker thread capacity.',
          { dimension: 'threads.blockingPoolPerWorker', certainty: 'proved' },
        );
      }
    }
    await this.startWorker();
    this.requireLive(claim);
    const state = claim as ClaimState;
    if (!sameOwner(state.owner, config.owner)) {
      throw error(
        'ARGUMENT_INVALID',
        'launch',
        'capture owner does not match the claim',
      );
    }
    const requestId = `reserve-${this.nextRequest++}`;
    const response = await this.request(requestId, {
      v: 1,
      epoch: this.epoch,
      kind: 'reserve',
      requestId,
      operationId: claim.operationId,
      graph: { kind: 'pipeline', stages: pipelineReserveStages(modes) },
      ...(completion === 'consumer' ? { completion: 'consumer' as const } : {}),
      limits: config.limits,
    });
    if (state.revoked) {
      throw state.error ?? error('SESSION_RESET', 'admission', 'claim revoked');
    }
    const validated = validatePipelineReserveAck(response, {
      operationId: claim.operationId,
      workerIncarnation: this.workerIncarnation ?? '',
      stageCount: modes.length,
      stdinMode: modes[0] as PipelineGraphStdin,
      dataFrameMax: DATA_FRAME_MAX,
      socketHighWaterMark: this.dataConnection().readableHighWaterMark,
      stageDeadlines,
      ...(completion === 'consumer' ? { completion: 'consumer' as const } : {}),
    });
    if (!validated.ok) throw validated.error;
    const allocation = validated.value;
    const incarnation = this.workerIncarnation;
    if (incarnation === null || incarnation.length === 0) {
      throw error(
        'PROTOCOL_VIOLATION',
        'launch',
        'worker incarnation is unknown',
      );
    }
    state.reservationId = allocation.reservationId;
    state.stage = 'allocated';
    const numbers: number[] = [];
    for (const row of allocation.stages) {
      if (row.stdin !== null) numbers.push(row.stdin);
      numbers.push(row.stdout, row.stderr);
    }
    this.reservations.set(claim.operationId, {
      reservationId: allocation.reservationId,
      streamIds: allocation.compatibility,
      numbers,
      pipeline: {
        stages: allocation.stages,
        stdinMode: modes[0] as PipelineGraphStdin,
        completion,
      },
    });
    const exposed = exposedReaderNumbers(
      allocation.stages,
      allocation.compatibility.stdin,
    );
    const stderr = allocation.stages.map((row) => ({
      stageIndex: row.index,
      stream: this.streamRef(
        state.owner,
        claim.operationId,
        row.stderr,
        'out',
        'process-stderr',
      ),
    }));
    const stdoutRow = allocation.stages[
      allocation.stages.length - 1
    ] as PipelineStageStreamIds;
    return {
      workerIncarnation: incarnation,
      reservationId: allocation.reservationId,
      stages: allocation.stages,
      exposed: {
        stdin:
          exposed.stdin === null
            ? null
            : this.streamRef(
                state.owner,
                claim.operationId,
                exposed.stdin,
                'in',
                'process-stdin',
              ),
        stdout: this.streamRef(
          state.owner,
          claim.operationId,
          stdoutRow.stdout,
          'out',
          'process-stdout',
        ),
        stderr,
      },
      outputCredit: allocation.credit,
    };
  }

  async allocateTerminalStreams(
    claim: LaunchClaim,
    config: CapturedTerminalConfig,
  ): Promise<TerminalStreamAllocation> {
    if (this.capabilities().terminalProtocol !== 1)
      throw error(
        'CAPABILITY_UNAVAILABLE',
        'launch',
        `The provisioned worker does not negotiate terminal protocol v1${this.workerDenialNote('terminal')}.`,
        { capability: 'io.terminal', certainty: 'proved' },
      );
    nativeLaunchCommand(config);
    this.requireRawCommandSupport(config);
    const geometry = this.terminalGeometry(config.terminal);
    const inputSource: 'closed' | 'pipe' | 'file' =
      config.stdin === 'pipe'
        ? 'pipe'
        : config.stdin === 'closed'
          ? 'closed'
          : 'file';
    await this.startWorker();
    this.requireLive(claim);
    const state = claim as ClaimState;
    if (!sameOwner(state.owner, config.owner))
      throw error(
        'ARGUMENT_INVALID',
        'launch',
        'capture owner does not match the claim',
      );
    const requestId = `reserve-${this.nextRequest++}`;
    const response = await this.request(requestId, {
      v: 1,
      epoch: this.epoch,
      kind: 'reserve',
      requestId,
      operationId: claim.operationId,
      limits: config.limits,
      terminal: {
        version: 1,
        cols: geometry.cols,
        rows: geometry.rows,
        stdin: inputSource,
      },
    });
    if (state.revoked)
      throw state.error ?? error('SESSION_RESET', 'admission', 'claim revoked');
    const incarnation = this.workerIncarnation;
    if (incarnation === null || incarnation.length === 0)
      throw error(
        'PROTOCOL_VIOLATION',
        'launch',
        'worker incarnation is unknown',
      );
    const validated = validateTerminalReserveAck(response, {
      epoch: this.epoch,
      requestId,
      operationId: claim.operationId,
      workerIncarnation: incarnation,
      geometry,
      dataFrameMax: DATA_FRAME_MAX,
      socketHighWaterMark: this.dataConnection().readableHighWaterMark,
    });
    if (!validated.ok) throw validated.error;
    const input = this.terminalStreamRef(
      state.owner,
      claim.operationId,
      validated.value.streams.input,
      'in',
    );
    const output = this.terminalStreamRef(
      state.owner,
      claim.operationId,
      validated.value.streams.output,
      'out',
    );
    const allocation = validateTerminalStreamAllocation(
      {
        workerIncarnation: incarnation,
        reservationId: validated.value.reservationId,
        terminalProtocol: 1,
        input,
        output,
        geometry: validated.value.geometry,
        outputCredit: validated.value.outputCredit,
      },
      {
        owner: state.owner,
        operationId: claim.operationId,
        workerIncarnation: incarnation,
      },
    );
    if (!allocation.ok) throw allocation.error;
    state.reservationId = validated.value.reservationId;
    state.stage = 'allocated';
    this.reservations.set(claim.operationId, {
      reservationId: validated.value.reservationId,
      streamIds: {
        stdin: input.streamNumber,
        stdout: output.streamNumber,
        stderr: output.streamNumber,
      },
      numbers: [input.streamNumber, output.streamNumber],
      terminal: {
        input: input.streamNumber,
        output: output.streamNumber,
        inputSource,
      },
    });
    return allocation.value;
  }

  async spawnPipeline(input: PipelineSpawnInput): Promise<void> {
    this.requireLive(input.claim);
    if (this.capabilities().pipeline !== true) {
      throw error(
        'CAPABILITY_UNAVAILABLE',
        'launch',
        'The provisioned worker does not support direct native pipelines.',
        { capability: 'io.process.pipeline', certainty: 'proved' },
      );
    }
    const state = input.claim as ClaimState;
    const config = input.config;
    const completion = config.completion ?? 'strict';
    if (completion === 'consumer') {
      if (this.capabilities().pipelineConsumerRelay !== 1) {
        throw error(
          'CAPABILITY_UNAVAILABLE',
          'launch',
          'The provisioned worker does not negotiate consumer relay.',
          { capability: 'io.process.pipeline', certainty: 'proved' },
        );
      }
      if (input.onConsumerFact === undefined) {
        throw error(
          'ARGUMENT_INVALID',
          'launch',
          'A consumer pipeline needs a consumer fact callback.',
        );
      }
    }
    const stageDeadlines = this.capabilities().pipelineStageDeadlines === 1;
    if (stageDeadlines) {
      for (const stage of config.stages) {
        const cap = stage.deadlineNativeMs;
        if (cap === null) continue;
        if (exactPositive(cap) === null) {
          throw error(
            'ARGUMENT_INVALID',
            'launch',
            'A stage deadline is not an exact positive native millisecond count.',
          );
        }
        if (cap > input.deadlineNativeMs) {
          throw error(
            'ARGUMENT_INVALID',
            'launch',
            'A stage deadline exceeds the graph deadline.',
          );
        }
      }
    } else if (config.stages.some((stage) => stage.deadlineNativeMs !== null)) {
      throw error(
        'CAPABILITY_UNAVAILABLE',
        'launch',
        'The provisioned worker does not negotiate pipeline stage deadlines.',
        { capability: 'io.process.pipeline', certainty: 'proved' },
      );
    }
    if (
      !sameOwner(state.owner, config.owner) ||
      state.operationId !== input.claim.operationId
    ) {
      throw error(
        'ARGUMENT_INVALID',
        'launch',
        'capture identity does not match the claim',
      );
    }
    const reservation = this.reservations.get(input.claim.operationId);
    if (reservation === undefined || reservation.pipeline === undefined) {
      throw error(
        'STREAM_UNBOUND',
        'launch',
        'no pipeline reservation exists for this claim',
      );
    }
    const shaped = validatePipelineLaunch(config);
    if (!shaped.ok) throw shaped.error;
    const modes = shaped.value;
    const stages = reservation.pipeline.stages;
    if (
      stages.length !== config.stages.length ||
      modes.length !== stages.length
    ) {
      throw error(
        'REQUEST_CONFLICT',
        'launch',
        'the pipeline configuration disagrees with the reservation',
      );
    }
    if (reservation.pipeline.stdinMode !== modes[0]) {
      throw error(
        'REQUEST_CONFLICT',
        'launch',
        'graph stdin shape changed after reservation',
      );
    }
    if (reservation.pipeline.completion !== completion) {
      throw error(
        'REQUEST_CONFLICT',
        'launch',
        'the completion mode changed after reservation',
      );
    }
    const streams = input.streams;
    const incarnation = this.workerIncarnation;
    const finalRow = stages[stages.length - 1];
    const stderrNumbers = streams.exposed.stderr.map(
      (item) => item.stream.streamNumber,
    );
    const reservedStderr = stages.map((row) => row.stderr);
    if (
      incarnation === null ||
      streams.workerIncarnation !== incarnation ||
      streams.reservationId !== reservation.reservationId ||
      streams.stages.length !== stages.length ||
      streams.stages.some(
        (row, index) =>
          row.index !== stages[index]?.index ||
          row.stdin !== stages[index]?.stdin ||
          row.stdout !== stages[index]?.stdout ||
          row.stderr !== stages[index]?.stderr,
      ) ||
      streams.exposed.stdout.streamNumber !== finalRow?.stdout ||
      streams.exposed.stdout.direction !== 'out' ||
      !sameOwner(streams.exposed.stdout.owner, state.owner) ||
      stderrNumbers.length !== reservedStderr.length ||
      stderrNumbers.some((number, index) => number !== reservedStderr[index]) ||
      streams.exposed.stderr.some(
        (item, index) =>
          item.stageIndex !== index ||
          item.stream.direction !== 'out' ||
          !sameOwner(item.stream.owner, state.owner),
      ) ||
      (streams.exposed.stdin === null
        ? reservation.pipeline.stdinMode === 'pipe'
        : reservation.pipeline.stdinMode !== 'pipe' ||
          streams.exposed.stdin.streamNumber !== stages[0]?.stdin ||
          streams.exposed.stdin.direction !== 'in' ||
          !sameOwner(streams.exposed.stdin.owner, state.owner))
    ) {
      throw error(
        'STREAM_OPEN_CONFLICT',
        'launch',
        'the pipeline stream allocation does not match the reservation',
      );
    }
    const readers = new Map<number, PipelineReader>();
    for (const item of streams.exposed.stderr) {
      readers.set(item.stream.streamNumber, {
        streamNumber: item.stream.streamNumber,
        stageIndex: item.stageIndex,
        direction: 'stderr',
        fence: new OutputFence(item.stream.streamNumber),
        chain: Promise.resolve(),
        ended: false,
        eofTimer: null,
        pendingCallbacks: 0,
        intakeStopped: false,
        arrival: 0,
        outstanding: false,
        pendingEof: null,
        pendingEofObservedAt: null,
      });
    }
    readers.set(streams.exposed.stdout.streamNumber, {
      streamNumber: streams.exposed.stdout.streamNumber,
      stageIndex: stages.length - 1,
      direction: 'stdout',
      fence: new OutputFence(streams.exposed.stdout.streamNumber),
      chain: Promise.resolve(),
      ended: false,
      eofTimer: null,
      pendingCallbacks: 0,
      intakeStopped: false,
      arrival: 0,
      outstanding: false,
      pendingEof: null,
      pendingEofObservedAt: null,
    });
    const pipeline: PipelineChannel = {
      config,
      streams,
      readers,
      onOutput: input.onOutput,
      onProducerEnd: input.onProducerEnd,
      onStageExit: input.onStageExit,
      onStageLaunch: input.onStageLaunch,
      onExit: input.onExit,
      onDeadline: input.onDeadline,
      onFailure: input.onFailure,
      completion,
      consumerLedger:
        completion === 'consumer'
          ? new PipelineConsumerLedger({
              operationId: input.claim.operationId,
              stageCount: stages.length,
            })
          : null,
      onConsumerFact: input.onConsumerFact ?? null,
      onConsumerControlLost: input.onConsumerControlLost,
      pendingConsumerControlLoss: null,
      stageExits: new Map(),
      launched: new Set(),
      finalStage: stages.length - 1,
      graphDeadlineNativeMs: input.deadlineNativeMs,
      deadlineFact: null,
      launchDecided: false,
      launchComplete: false,
      pendingEvents: [],
      delivered: {
        eofs: new Set(),
        closures: new Set(),
        settlements: new Set(),
        decisions: new Set(),
        stops: new Map(),
        exits: new Set(),
      },
      deferredExit: null,
      finalExit: null,
      deferredFinal: null,
      exitDelivered: false,
      failureReported: false,
      launchFacts: null,
    };
    const channel: OperationChannel = {
      referenceBytes: null,
      operationId: input.claim.operationId,
      owner: config.owner,
      config: {
        owner: config.owner,
        configVersion: config.configVersion,
        program: config.stages[0]?.program ?? '',
        argv: [],
        cwd: config.stages[0]?.cwd ?? '',
        env: {},
        stdin: config.stdin,
        output: config.output,
        limits: config.limits,
      },
      streams: {
        workerIncarnation: streams.workerIncarnation,
        stdin: streams.exposed.stdin,
        stdout: streams.exposed.stdout,
        stderr: streams.exposed.stderr[0]?.stream ?? streams.exposed.stdout,
        outputCredit: {
          stdout: streams.outputCredit.stdout,
          stderr: streams.outputCredit.stderr[0] ?? streams.outputCredit.stdout,
        },
      },
      onOutput: () => Promise.resolve({ acceptedBytes: 0, error: null }),
      onProducerEnd: () => undefined,
      onExit: input.onExit,
      onDeadline: () => undefined,
      onCleanup: input.onCleanup,
      onFailure: input.onFailure,
      onInputProgress: input.onInputProgress,
      stdinCredit: 0,
      stdinOffset: 0,
      stdinWritten: 0,
      stdinDiscarded: 0,
      inputProgress: null,
      outputChain: { stdout: Promise.resolve(), stderr: Promise.resolve() },
      fences: {
        stdout:
          readers.get(streams.exposed.stdout.streamNumber)?.fence ??
          new OutputFence(streams.exposed.stdout.streamNumber),
        stderr:
          readers.get(streams.exposed.stderr[0]?.stream.streamNumber ?? 0)
            ?.fence ??
          new OutputFence(streams.exposed.stderr[0]?.stream.streamNumber ?? 0),
      },
      cleanup: {
        scope: this.workerCleanupScope,
        complete: false,
        certainty: 'uncertain',
        pending: [],
      },
      terminal: false,
      exitMerged: false,
      spawnAccepted: false,
      eofTimers: { stdout: null, stderr: null },
      pendingCallbacks: 0,
      intakeStopped: false,
      ended: { stdout: false, stderr: false },
      stdinFence: null,
      workerBuffered: new Map(),
      pipeline,
      terminalMode: null,
    };
    this.operations.set(channel.operationId, channel);
    state.channel = channel;
    const requestId = `spawn-${this.nextRequest++}`;
    state.spawnInFlight = true;
    let response: Record<string, unknown>;
    try {
      response = await this.request(requestId, {
        v: 1,
        epoch: this.epoch,
        kind: 'spawn-pipeline',
        requestId,
        operationId: input.claim.operationId,
        reservationId: reservation.reservationId,
        sessionId: config.owner.sessionId,
        generation: config.owner.generation,
        deadlineNativeMs: input.deadlineNativeMs,
        stdin:
          config.stdin === 'closed'
            ? { mode: 'closed' }
            : config.stdin === 'pipe'
              ? { mode: 'pipe' }
              : { mode: 'file', path: config.stdin.file },
        stages: pipelineSpawnStages(config, stageDeadlines),
        ...(completion === 'consumer'
          ? { completion: 'consumer' as const }
          : {}),
        limits: this.spawnLimits(config.limits),
      });
    } catch (cause) {
      // A timeout or transport loss is not proof that no child exists. Keep the
      // channel and reservation reachable for cleanup/release.
      state.stage = 'started';
      state.spawnAccepted = false;
      this.decidePipelineLaunch(channel);
      throw cause;
    } finally {
      state.spawnInFlight = false;
    }
    if (
      response['operationId'] !== undefined &&
      response['operationId'] !== input.claim.operationId
    ) {
      this.decidePipelineLaunch(channel);
      throw error(
        'PROTOCOL_VIOLATION',
        'launch',
        'pipeline spawn acknowledgement names another operation',
      );
    }
    if (
      response['reservationId'] !== undefined &&
      response['reservationId'] !== reservation.reservationId
    ) {
      this.decidePipelineLaunch(channel);
      throw error(
        'PROTOCOL_VIOLATION',
        'launch',
        'pipeline spawn acknowledgement names another reservation',
      );
    }
    const parsed = parsePipelineSpawnReply(response, stages.length);
    if (!parsed.ok) {
      // A malformed or incomplete row set never proves that nothing launched.
      this.decidePipelineLaunch(channel);
      throw parsed.error;
    }
    const reply = parsed.value;
    const stageCaps = pipeline.config.stages.map(
      (stage) => stage.deadlineNativeMs,
    );
    if (stageDeadlines) {
      const rawDeadline = response['deadline'];
      if (rawDeadline !== undefined && rawDeadline !== null) {
        // The first decision must reach the broker before any launch or refusal
        // continuation runs, even when the status frame was a separate chunk.
        // An accepted ack can still carry it when the deadline fires after
        // every stage launched but before the acknowledgement returns.
        const fact = parsePipelineDeadlineFact(rawDeadline, stageCaps);
        const deadlineError =
          fact === null
            ? pipelineProtocolError(
                'PROTOCOL_VIOLATION',
                'the pipeline spawn acknowledgement carried an invalid deadline fact',
              )
            : this.acceptPipelineDeadline(channel, fact);
        if (deadlineError !== null) {
          this.decidePipelineLaunch(channel);
          throw deadlineError;
        }
      }
    }
    const knownLaunch = pipeline.launchFacts;
    if (knownLaunch !== null) {
      // Recovery may have published proved launch rows while this answer was
      // still in flight. The later answer must agree and never repeat them.
      const agrees =
        knownLaunch.length === reply.stages.length &&
        reply.stages.every((row, index) => {
          const known = knownLaunch[index];
          return (
            known !== undefined &&
            known.stageIndex === row.stageIndex &&
            known.state === row.state
          );
        });
      if (!agrees) {
        this.decidePipelineLaunch(channel);
        throw pipelineProtocolError(
          'PROTOCOL_VIOLATION',
          'the pipeline spawn acknowledgement contradicts recovered launch facts',
        );
      }
    } else {
      for (const row of reply.stages) {
        pipeline.onStageLaunch?.({
          stageIndex: row.stageIndex,
          state: row.state,
          error: row.error,
        });
      }
      pipeline.launchFacts = reply.stages;
    }
    if (!reply.accepted) {
      const allNotLaunched = reply.stages.every(
        (row) => row.state === 'not-launched',
      );
      // Only a proved refusal with complete valid all-not-launched facts and no
      // observed stage fact may unwind the channel and reservation.
      if (
        allNotLaunched &&
        pipeline.pendingEvents.length === 0 &&
        pipeline.stageExits.size === 0
      ) {
        this.operations.delete(channel.operationId);
        this.reservations.delete(channel.operationId);
        state.channel = null;
        state.stage = 'claimed';
        pipeline.launchDecided = true;
        throw reply.error as OperationError;
      }
      state.stage = 'started';
      state.spawnAccepted = false;
      this.decidePipelineLaunch(channel);
      throw (
        reply.error ??
        error(
          'NATIVE_ERROR',
          'launch',
          'The worker refused the pipeline with retained ownership.',
        )
      );
    }
    for (const row of reply.stages) {
      if (row.state === 'launched') pipeline.launched.add(row.stageIndex);
    }
    pipeline.launchComplete = pipeline.launched.size === stages.length;
    if (!pipeline.launchComplete) {
      state.stage = 'started';
      state.spawnAccepted = false;
      this.decidePipelineLaunch(channel);
      throw error(
        'NATIVE_ERROR',
        'launch',
        'The worker reported a partial pipeline launch.',
      );
    }
    channel.spawnAccepted = true;
    state.spawnAccepted = true;
    state.stage = 'started';
    this.decidePipelineLaunch(channel);
    if (state.revoked) {
      void this.cancel(input.claim).catch(() => undefined);
      throw state.error ?? error('SESSION_RESET', 'launch', 'claim revoked');
    }
  }

  /** Record the launch decision and release any facts held behind it. */
  private decidePipelineLaunch(channel: OperationChannel): void {
    const pipeline = channel.pipeline;
    if (pipeline === null || pipeline.launchDecided) return;
    pipeline.launchDecided = true;
    for (const event of pipeline.pendingEvents.splice(0)) {
      if (event.k === 'stage-exit') {
        // A live target stays retained until its decision has actually been
        // delivered. Checked per event, so a decision delivered by the
        // dependency pass releases its target at the observed position.
        if (!this.blockedLiveTargetExits(pipeline).has(event.fact.stageIndex))
          this.deliverStageExit(channel, event.fact);
      } else if (
        event.fact.kind !== 'retirement' &&
        event.fact.kind !== 'retirement-stop'
      ) {
        // Decisions and stops go through the dependency pass, which withholds
        // them while their actual prerequisites are missing.
        this.deliverConsumerFact(channel, event.fact);
      }
    }
    this.deliverEligibleConsumerFacts(channel);
    if (pipeline.deferredFinal !== null) {
      const final = pipeline.deferredFinal;
      pipeline.deferredFinal = null;
      this.deliverFinalExit(channel, final);
    }
    this.resolvePipelineExit(channel);
    const lost = pipeline.pendingConsumerControlLoss;
    if (lost !== null) {
      pipeline.pendingConsumerControlLoss = null;
      pipeline.onConsumerControlLost?.(lost);
    }
  }

  /** Deliver one stage exit once; retained duplicates never repeat it. */
  private deliverStageExit(
    channel: OperationChannel,
    fact: PipelineStageExitFact,
  ): void {
    const pipeline = channel.pipeline;
    if (pipeline === null || pipeline.delivered.exits.has(fact.stageIndex))
      return;
    pipeline.delivered.exits.add(fact.stageIndex);
    pipeline.onStageExit(fact);
  }

  private deliverConsumerFact(
    channel: OperationChannel,
    fact: PipelineConsumerFact,
  ): void {
    const pipeline = channel.pipeline;
    if (pipeline === null) return;
    if (!this.markConsumerDelivered(pipeline, fact)) {
      this.trace({
        t: 'consumer-fact-drop',
        kind: fact.kind,
        reason: 'delivered',
      });
      return;
    }
    pipeline.onConsumerFact?.(fact);
  }

  /** Retained proof is delivered once even when a replay repeats it. */
  private markConsumerDelivered(
    pipeline: PipelineChannel,
    fact: PipelineConsumerFact,
  ): boolean {
    const delivered = pipeline.delivered;
    switch (fact.kind) {
      case 'producer-eof': {
        if (delivered.eofs.has(fact.edgeIndex)) return false;
        delivered.eofs.add(fact.edgeIndex);
        return true;
      }
      case 'consumer-closure': {
        if (delivered.closures.has(fact.edgeIndex)) return false;
        delivered.closures.add(fact.edgeIndex);
        return true;
      }
      case 'relay-settlement': {
        if (delivered.settlements.has(fact.edgeIndex)) return false;
        delivered.settlements.add(fact.edgeIndex);
        return true;
      }
      case 'retirement': {
        if (delivered.decisions.has(fact.sequence)) return false;
        delivered.decisions.add(fact.sequence);
        return true;
      }
      case 'retirement-stop': {
        const key = `${fact.decisionSequence}:${fact.stageIndex}`;
        const previous = delivered.stops.get(key);
        if (previous !== undefined && previous >= fact.revision) return false;
        delivered.stops.set(key, fact.revision);
        return true;
      }
      default:
        return false;
    }
  }

  /**
   * Live targets of decisions that have not been delivered yet. Their raw exits
   * must stay retained, because the decision that explains them is owed first.
   */
  private blockedLiveTargetExits(pipeline: PipelineChannel): Set<number> {
    const blocked = new Set<number>();
    if (pipeline.completion !== 'consumer') return blocked;
    const snapshot = pipeline.consumerLedger?.snapshot();
    if (snapshot === undefined || snapshot === null) return blocked;
    for (const decision of snapshot.retirements) {
      if (pipeline.delivered.decisions.has(decision.sequence)) continue;
      for (const target of decision.targets)
        if (target.root === 'live') blocked.add(target.stageIndex);
    }
    return blocked;
  }

  /**
   * Build the bounded dependency order for retained consumer facts. A decision
   * is eligible only after full launch proof, its own raw consumer exit and the
   * actual raw exit of every already-exited target. A completed stop follows
   * the actual raw exit of the stage it stopped. The first missing prerequisite
   * withholds every later decision, target exit and stop; no missing
   * prerequisite is filled in from the snapshot.
   */
  private consumerDeliveryPlan(
    pipeline: PipelineChannel,
    snapshot: PipelineConsumerSnapshot,
    stageExits: ReadonlyMap<number, PipelineStageExitFact>,
    launchComplete: boolean,
  ):
    | { readonly ok: true; readonly plan: PipelinePendingEvent[] }
    | { readonly ok: false; readonly error: OperationError } {
    const plan: PipelinePendingEvent[] = [];
    const plannedExits = new Set<number>();
    const plannedStops = new Set<string>();
    const planEvent = (event: PipelinePendingEvent): void => {
      if (event.k === 'stage-exit') {
        if (plannedExits.has(event.fact.stageIndex)) return;
        plannedExits.add(event.fact.stageIndex);
      } else if (event.fact.kind === 'retirement-stop') {
        const key = `${event.fact.decisionSequence}:${event.fact.stageIndex}`;
        if (plannedStops.has(key)) return;
        plannedStops.add(key);
      }
      plan.push(event);
    };
    const liveTargets = new Set<number>();
    for (const decision of snapshot.retirements)
      for (const target of decision.targets)
        if (target.root === 'live') liveTargets.add(target.stageIndex);
    for (const fact of [...stageExits.values()].sort(
      (left, right) => left.stageIndex - right.stageIndex,
    ))
      if (!liveTargets.has(fact.stageIndex))
        planEvent({ k: 'stage-exit', fact });
    for (const fact of snapshot.producerEofs)
      planEvent({ k: 'consumer', fact });
    for (const fact of snapshot.closures) planEvent({ k: 'consumer', fact });
    for (const fact of snapshot.settlements) planEvent({ k: 'consumer', fact });

    let blocked = !launchComplete;
    const eligible: Array<PipelineConsumerSnapshot['retirements'][number]> = [];
    for (const decision of snapshot.retirements) {
      if (blocked) break;
      if (
        !stageExits.has(decision.cutConsumerStageIndex) ||
        decision.targets.some(
          (target) =>
            target.root === 'exited' && !stageExits.has(target.stageIndex),
        )
      ) {
        blocked = true;
        break;
      }
      eligible.push(decision);
    }
    for (const decision of eligible)
      planEvent({ k: 'consumer', fact: decision });
    for (const decision of eligible) {
      for (const target of decision.targets) {
        if (target.root !== 'live') continue;
        const fact = stageExits.get(target.stageIndex);
        if (fact !== undefined) planEvent({ k: 'stage-exit', fact });
      }
      for (const stop of snapshot.stops) {
        if (stop.decisionSequence !== decision.sequence) continue;
        // A completed stop reports a termination that already happened, so the
        // target's raw exit must be on the wire ahead of it.
        if (stop.status === 'completed' && !stageExits.has(stop.stageIndex)) {
          blocked = true;
          break;
        }
        planEvent({ k: 'consumer', fact: stop });
      }
      if (blocked) break;
    }
    if (plan.length > PIPELINE_PENDING_EVENT_MAX)
      return {
        ok: false,
        error: pipelineProtocolError(
          'PROTOCOL_VIOLATION',
          'the retained consumer dependency order exceeds the pending bound',
        ),
      };
    return { ok: true, plan };
  }

  /** Deliver every retained consumer fact whose actual prerequisites hold. */
  private deliverEligibleConsumerFacts(channel: OperationChannel): void {
    const pipeline = channel.pipeline;
    if (
      pipeline === null ||
      pipeline.completion !== 'consumer' ||
      !pipeline.launchDecided
    )
      return;
    const snapshot = pipeline.consumerLedger?.snapshot();
    if (snapshot === undefined || snapshot === null) return;
    const built = this.consumerDeliveryPlan(
      pipeline,
      snapshot,
      pipeline.stageExits,
      pipeline.launchComplete,
    );
    if (!built.ok) {
      this.failPipeline(channel, built.error);
      return;
    }
    for (const event of built.plan) {
      if (event.k === 'stage-exit') this.deliverStageExit(channel, event.fact);
      else this.deliverConsumerFact(channel, event.fact);
    }
  }

  /**
   * Hold one fact behind the launch decision. A higher stop revision supersedes
   * the older observation at its actual later position: the facts observed in
   * between, including the raw target exit, stay ahead of it.
   */
  private enqueuePendingEvent(
    channel: OperationChannel,
    event: PipelinePendingEvent,
  ): void {
    const pipeline = channel.pipeline;
    if (pipeline === null) return;
    if (event.k === 'consumer' && event.fact.kind === 'retirement-stop') {
      const incoming = event.fact;
      const index = pipeline.pendingEvents.findIndex((candidate) => {
        if (candidate.k !== 'consumer') return false;
        const other = candidate.fact;
        return (
          other.kind === 'retirement-stop' &&
          other.decisionSequence === incoming.decisionSequence &&
          other.stageIndex === incoming.stageIndex
        );
      });
      if (index >= 0) {
        const pending = pipeline.pendingEvents[index];
        if (
          pending.k === 'consumer' &&
          pending.fact.kind === 'retirement-stop'
        ) {
          if (pending.fact.revision >= event.fact.revision) return;
          pipeline.pendingEvents.splice(index, 1);
        }
      }
    }
    if (pipeline.pendingEvents.length >= PIPELINE_PENDING_EVENT_MAX) {
      this.failPipeline(
        channel,
        pipelineProtocolError(
          'PROTOCOL_VIOLATION',
          'too many pipeline facts arrived before the launch decision',
        ),
      );
      return;
    }
    pipeline.pendingEvents.push(event);
    this.trace({
      t: 'pending-events',
      kind: event.k === 'consumer' ? event.fact.kind : event.k,
      queued: pipeline.pendingEvents.length,
    });
  }

  /** Deliver the final exit once, or hold it until the launch decision lands. */
  private deliverFinalExit(
    channel: OperationChannel,
    final: NonNullable<PipelineChannel['finalExit']>,
  ): void {
    const pipeline = channel.pipeline;
    if (pipeline === null) return;
    pipeline.finalExit = final;
    if (!pipeline.launchDecided) {
      pipeline.deferredFinal = final;
      return;
    }
    pipeline.exitDelivered = true;
    channel.exitMerged = true;
    pipeline.onExit(final);
  }

  /** Validate and deliver a held final exit once launch facts are trustworthy. */
  private resolvePipelineExit(channel: OperationChannel): void {
    const pipeline = channel.pipeline;
    if (
      pipeline === null ||
      !pipeline.launchDecided ||
      !pipeline.launchComplete ||
      pipeline.exitDelivered ||
      pipeline.deferredExit === null
    ) {
      return;
    }
    const final = validatePipelineFinalExit(
      pipeline.deferredExit,
      pipeline.config.stages.length,
      pipeline.launched,
      pipeline.stageExits,
    );
    if (!final.ok) {
      this.failPipeline(channel, final.error);
      return;
    }
    pipeline.exitDelivered = true;
    channel.exitMerged = true;
    this.deliverFinalExit(channel, {
      exitCode: final.value.exitCode,
      signal: final.value.signal,
      atNativeMs: final.value.atNativeMs,
      certainty: final.value.certainty,
    });
  }

  private streamRef(
    owner: Owner,
    operationId: string,
    streamNumber: number,
    direction: Direction,
    kind: StreamRef['kind'],
  ): StreamRef {
    return {
      owner,
      workerIncarnation: this.workerIncarnation,
      operationId,
      endpointId: null,
      streamNumber,
      kind,
      direction,
      media: 'bytes',
      halfClose: 'unsupported',
      finalOffset: null,
    };
  }

  private terminalGeometry(value: TerminalGeometry): TerminalGeometry {
    const cols = exactPositive(value.cols);
    const rows = exactPositive(value.rows);
    if (cols === null || rows === null || cols > 1000 || rows > 1000)
      throw error(
        'ARGUMENT_INVALID',
        'launch',
        'terminal geometry must be exact integers from 1 to 1000',
        { dimension: 'terminal' },
      );
    return { cols, rows };
  }

  private terminalStreamRef(
    owner: Owner,
    operationId: string,
    streamNumber: number,
    direction: StreamDirection,
  ): StreamRef {
    return {
      owner,
      workerIncarnation: this.workerIncarnation,
      operationId,
      endpointId: null,
      streamNumber,
      kind: direction === 'in' ? 'terminal-input' : 'terminal-output',
      direction,
      media: 'terminal',
      halfClose: 'unsupported',
      finalOffset: null,
    };
  }

  private terminalContext(channel: OperationChannel): TerminalSnapshotContext {
    const terminal = channel.terminalMode as TerminalChannel;
    return {
      streams: {
        input: terminal.allocation.input.streamNumber,
        output: terminal.allocation.output.streamNumber,
      },
      inputSource: terminal.inputSource,
      ...(terminal.deadlineNativeMs > 0
        ? { deadlineNativeMs: terminal.deadlineNativeMs }
        : {}),
    };
  }

  async spawn(input: SpawnInput): Promise<void> {
    this.requireLive(input.claim);
    const state = input.claim as ClaimState;
    const config = input.config;
    const command = nativeLaunchCommand(config);
    this.requireRawCommandSupport(config);
    if (
      !sameOwner(state.owner, config.owner) ||
      state.operationId !== input.claim.operationId
    ) {
      throw error(
        'ARGUMENT_INVALID',
        'launch',
        'capture identity does not match the claim',
      );
    }
    const reservation = this.reservations.get(input.claim.operationId);
    if (reservation === undefined) {
      throw error(
        'STREAM_UNBOUND',
        'launch',
        'no stream reservation exists for this claim',
      );
    }
    const incarnation = this.workerIncarnation;
    if (
      incarnation === null ||
      input.streams.workerIncarnation !== incarnation ||
      input.streams.stdout.streamNumber !== reservation.streamIds.stdout ||
      input.streams.stderr.streamNumber !== reservation.streamIds.stderr ||
      (input.streams.stdin === null
        ? config.stdin === 'pipe'
        : reservation.streamIds.stdin === null ||
          input.streams.stdin.streamNumber !== reservation.streamIds.stdin ||
          input.streams.stdin.direction !== 'in' ||
          config.stdin !== 'pipe') ||
      input.streams.stdout.direction !== 'out' ||
      input.streams.stderr.direction !== 'out' ||
      !sameOwner(input.streams.stdout.owner, state.owner)
    ) {
      throw error(
        'STREAM_OPEN_CONFLICT',
        'launch',
        'stream allocation does not match the reservation',
      );
    }
    const requestId = `spawn-${this.nextRequest++}`;
    const channel: OperationChannel = {
      referenceBytes: null,
      operationId: input.claim.operationId,
      owner: config.owner,
      config,
      streams: input.streams,
      onOutput: input.onOutput,
      onProducerEnd: input.onProducerEnd,
      onExit: input.onExit,
      onDeadline: input.onDeadline,
      onCleanup: input.onCleanup,
      onFailure: input.onFailure,
      onInputProgress: input.onInputProgress,
      stdinCredit: 0,
      // A staged worker may name the accepted input prefix it starts at
      // (test-only BYT-11.1); a product worker never does.
      stdinOffset: input.streams.stdinSeed ?? 0,
      stdinWritten: 0,
      stdinDiscarded: 0,
      inputProgress: null,
      outputChain: { stdout: Promise.resolve(), stderr: Promise.resolve() },
      fences: {
        stdout: new OutputFence(input.streams.stdout.streamNumber),
        stderr: new OutputFence(input.streams.stderr.streamNumber),
      },
      cleanup: {
        scope: this.workerCleanupScope,
        complete: false,
        certainty: 'uncertain',
        pending: [],
      },
      terminal: false,
      exitMerged: false,
      spawnAccepted: false,
      eofTimers: { stdout: null, stderr: null },
      pendingCallbacks: 0,
      intakeStopped: false,
      ended: { stdout: false, stderr: false },
      stdinFence: null,
      workerBuffered: new Map(),
      pipeline: null,
      terminalMode: null,
    };
    this.operations.set(channel.operationId, channel);
    state.channel = channel;
    let response: Record<string, unknown>;
    state.spawnInFlight = true;
    // The ack must name exactly the transport this reservation declared. A
    // Windows reservation declares `named-pipe`; nothing else is assumed.
    const referenceTransport = reservation.referencePipes?.transport;
    try {
      if (reservation.referencePipes !== undefined) {
        const bytePath = new NodeReferenceBytes(
          {
            onOutput: input.onOutput,
            onProducerEnd: (direction, end) => {
              if (!channel.ended[direction]) {
                channel.ended[direction] = true;
                channel.onProducerEnd(direction, end);
              }
            },
            onFailure: input.onFailure,
            onInputProgress: (facts) => this.applyStdinFacts(channel, facts),
          },
          input.streams.outputCredit.stdout.maxBatchBytes,
          () => this.nativeNow(),
        );
        channel.referenceBytes = bytePath;
        await bytePath.connect(
          reservation.referencePipes,
          input.claim.signal,
          Math.min(
            input.deadlineNativeMs,
            this.nativeNow() + CONTACT_TIMEOUT_MS,
          ),
        );
        this.requireLive(input.claim);
        const attachId = `attach-${this.nextRequest++}`;
        const attach = await this.request(attachId, {
          v: 1,
          epoch: this.epoch,
          kind: 'stdio-attached',
          requestId: attachId,
          operationId: channel.operationId,
          reservationId: reservation.reservationId,
          clientPid: process.pid,
          directions: [
            'stdout',
            'stderr',
            ...(reservation.streamIds.stdin === null ? [] : ['stdin']),
          ],
        });
        if (attach['accepted'] === false)
          throw workerRejection(
            attach['error'],
            'Worker refused the reference attachment.',
          );
        if (
          attach['accepted'] !== true ||
          attach['operationId'] !== channel.operationId ||
          attach['reservationId'] !== reservation.reservationId ||
          !namesReferenceTransport(referenceTransport, attach['transport'])
        )
          throw error(
            'PROTOCOL_VIOLATION',
            'launch',
            'Reference attachment was not acknowledged.',
          );
        this.requireLive(input.claim);
      }
      response = await this.request(requestId, {
        v: 1,
        epoch: this.epoch,
        kind: 'spawn',
        requestId,
        operationId: input.claim.operationId,
        reservationId: reservation.reservationId,
        sessionId: config.owner.sessionId,
        generation: config.owner.generation,
        executable: config.program,
        ...command,
        ...(config.consoleCodePage === undefined
          ? {}
          : { consoleCodePage: config.consoleCodePage }),
        cwd: config.cwd,
        env: { ...config.env },
        stdin:
          config.stdin === 'closed'
            ? { mode: 'closed' }
            : config.stdin === 'pipe'
              ? { mode: 'pipe' }
              : { mode: 'file', path: config.stdin.file },
        capture: { stdout: { mode: 'stream' }, stderr: { mode: 'stream' } },
        deadlineNativeMs: input.deadlineNativeMs,
        limits: this.spawnLimits(config.limits),
      });
    } catch (cause) {
      // No spawn acknowledgement: the operation may or may not exist natively,
      // so the claim keeps its reservation and the worker stays owned.
      // A reference attachment owns sockets and may already own callbacks.
      // Keep the channel reachable through release even without a spawn ack.
      if (channel.referenceBytes === null) {
        this.operations.delete(channel.operationId);
        state.channel = null;
      } else channel.referenceBytes.stop();
      throw cause;
    } finally {
      state.spawnInFlight = false;
    }
    if (response['accepted'] !== true) {
      if (channel.referenceBytes === null)
        this.operations.delete(channel.operationId);
      else channel.referenceBytes.stop();
      this.reservations.delete(channel.operationId);
      if (channel.referenceBytes === null) state.channel = null;
      state.stage = 'claimed';
      throw workerRejection(response['error'], 'Worker rejected the spawn.');
    }
    const ackStreams = response['streams'];
    if (
      typeof ackStreams !== 'object' ||
      ackStreams === null ||
      (ackStreams as Record<string, unknown>)['stdout'] !==
        reservation.streamIds.stdout ||
      (ackStreams as Record<string, unknown>)['stderr'] !==
        reservation.streamIds.stderr ||
      (ackStreams as Record<string, unknown>)['stdin'] !==
        reservation.streamIds.stdin ||
      (channel.referenceBytes !== null &&
        !namesReferenceTransport(referenceTransport, response['transport']))
    ) {
      if (channel.referenceBytes === null) {
        this.operations.delete(channel.operationId);
        state.channel = null;
      } else channel.referenceBytes.stop();
      throw error(
        'PROTOCOL_VIOLATION',
        'launch',
        'spawn acknowledgement disagrees with the reservation',
      );
    }
    channel.spawnAccepted = true;
    state.spawnAccepted = true;
    state.stage = 'started';
    if (state.revoked) {
      void this.cancel(input.claim).catch(() => undefined);
      throw state.error ?? error('SESSION_RESET', 'launch', 'claim revoked');
    }
  }

  async spawnTerminal(input: TerminalSpawnInput): Promise<void> {
    this.requireLive(input.claim);
    if (this.capabilities().terminalProtocol !== 1)
      throw error(
        'CAPABILITY_UNAVAILABLE',
        'launch',
        'The provisioned worker does not negotiate terminal protocol v1.',
        { capability: 'io.terminal', certainty: 'proved' },
      );
    const state = input.claim as ClaimState;
    const config = input.config;
    const geometry = this.terminalGeometry(config.terminal);
    const command = nativeLaunchCommand(config);
    this.requireRawCommandSupport(config);
    if (
      !sameOwner(state.owner, config.owner) ||
      state.operationId !== input.claim.operationId
    )
      throw error(
        'ARGUMENT_INVALID',
        'launch',
        'capture identity does not match the claim',
      );
    const reservation = this.reservations.get(input.claim.operationId);
    if (reservation?.terminal === undefined)
      throw error(
        'STREAM_UNBOUND',
        'launch',
        'no terminal reservation exists for this claim',
      );
    const incarnation = this.workerIncarnation;
    const allocation = input.streams;
    if (
      incarnation === null ||
      allocation.workerIncarnation !== incarnation ||
      allocation.terminalProtocol !== 1 ||
      allocation.reservationId !== reservation.reservationId ||
      allocation.input.streamNumber !== reservation.terminal.input ||
      allocation.output.streamNumber !== reservation.terminal.output ||
      allocation.input.direction !== 'in' ||
      allocation.output.direction !== 'out' ||
      allocation.geometry.cols !== geometry.cols ||
      allocation.geometry.rows !== geometry.rows
    )
      throw error(
        'STREAM_OPEN_CONFLICT',
        'launch',
        'terminal allocation does not match the reservation',
      );
    const inputSource = reservation.terminal.inputSource;
    const configuredSource =
      config.stdin === 'pipe'
        ? 'pipe'
        : config.stdin === 'closed'
          ? 'closed'
          : 'file';
    if (inputSource !== configuredSource)
      throw error(
        'STREAM_OPEN_CONFLICT',
        'launch',
        'terminal input mode changed after reservation',
      );
    const fence = new OutputFence(allocation.output.streamNumber);
    let settleLaunchBarrier!: () => void;
    const launchBarrier = new Promise<void>((resolve) => {
      settleLaunchBarrier = resolve;
    });
    const terminal: TerminalChannel = {
      allocation,
      inputSource,
      deadlineNativeMs: input.deadlineNativeMs,
      ledger: new TerminalLedger({
        input: allocation.input.streamNumber,
        output: allocation.output.streamNumber,
        inputSource,
        deadlineNativeMs: input.deadlineNativeMs,
      }),
      fence,
      onOutput: input.onOutput,
      onProducerEnd: input.onProducerEnd,
      onInputProgress: input.onInputProgress,
      onExit: input.onExit,
      onDeadline: input.onDeadline,
      onCleanup: input.onCleanup,
      onFailure: input.onFailure,
      onTerminalSnapshot: input.onTerminalSnapshot,
      pendingCallbacks: 0,
      pendingEnd: null,
      arrivalOffset: 0,
      outputEnd: null,
      observedEnd: null,
      observedExit: null,
      observedDeadline: null,
      launchReady: false,
      launchBarrier,
      settleLaunchBarrier,
      initialSnapshot: null,
      initialGeometry: null,
      resizeCommands: new Map(),
      closeCommands: new Map(),
      stdinCloseCommand: null,
    };
    const channel: OperationChannel = {
      referenceBytes: null,
      operationId: input.claim.operationId,
      owner: config.owner,
      config,
      // The generic shape is required by the shared channel type. Terminal
      // paths branch on `terminalMode` before reading these fields.
      streams: {
        workerIncarnation: incarnation,
        stdin: allocation.input,
        stdout: allocation.output,
        stderr: allocation.output,
        outputCredit: {
          stdout: allocation.outputCredit,
          stderr: allocation.outputCredit,
        },
      },
      onOutput: async (_direction, batch) =>
        input.onOutput(allocation.output.streamNumber, batch),
      onProducerEnd: () => undefined,
      onExit: input.onExit,
      onDeadline: input.onDeadline,
      onCleanup: input.onCleanup,
      onFailure: input.onFailure,
      onInputProgress: (facts) =>
        input.onInputProgress({
          acceptedBytes: facts.writtenBytes + facts.discardedBytes,
          writtenBytes: facts.writtenBytes,
          discardedBytes: facts.discardedBytes,
        }),
      stdinCredit: 0,
      stdinOffset: 0,
      stdinWritten: 0,
      stdinDiscarded: 0,
      inputProgress: null,
      outputChain: { stdout: Promise.resolve(), stderr: Promise.resolve() },
      fences: { stdout: fence, stderr: fence },
      cleanup: {
        scope: this.workerCleanupScope,
        complete: false,
        certainty: 'uncertain',
        pending: [],
      },
      terminal: false,
      exitMerged: false,
      spawnAccepted: false,
      eofTimers: { stdout: null, stderr: null },
      pendingCallbacks: 0,
      intakeStopped: false,
      ended: { stdout: false, stderr: false },
      stdinFence: null,
      workerBuffered: new Map(),
      pipeline: null,
      terminalMode: terminal,
    };
    this.operations.set(channel.operationId, channel);
    state.channel = channel;
    const requestId = `spawn-terminal-${this.nextRequest++}`;
    const terminalStdin =
      config.stdin === 'pipe'
        ? { mode: 'pipe' as const }
        : config.stdin === 'closed'
          ? { mode: 'closed' as const }
          : { mode: 'file' as const, path: config.stdin.file };
    state.spawnInFlight = true;
    let response: Record<string, unknown>;
    try {
      response = await this.request(
        requestId,
        {
          v: 1,
          epoch: this.epoch,
          kind: 'spawn-terminal',
          requestId,
          operationId: input.claim.operationId,
          reservationId: reservation.reservationId,
          sessionId: config.owner.sessionId,
          generation: config.owner.generation,
          terminalProtocol: 1,
          executable: config.program,
          ...command,
          cwd: config.cwd,
          env: { ...config.env },
          stdin: terminalStdin,
          terminal: { cols: geometry.cols, rows: geometry.rows },
          deadlineNativeMs: input.deadlineNativeMs,
          limits: this.spawnLimits(config.limits),
        },
        undefined,
        TERMINAL_SPAWN_TIMEOUT_MS,
      );
    } catch (cause) {
      // A lost acknowledgement is not proof that no child exists. Keep the
      // exact channel, reservation and owner reachable for release/cleanup.
      // The request reached the wire; a lost answer is not proof that no
      // child exists. Keep the claim in the owned uncertain-dispatch stage.
      state.stage = 'started';
      this.failTerminal(
        channel,
        isOperationError(cause)
          ? cause
          : error('NATIVE_ERROR', 'launch', String(cause)),
      );
      throw cause;
    } finally {
      state.spawnInFlight = false;
    }
    const normalized = normalizeTerminalExchange(
      response,
      this.workerCleanupScope,
    );
    if (normalized === null) {
      const failure = error(
        'PROTOCOL_VIOLATION',
        'launch',
        'the terminal spawn acknowledgement is not an exact terminal reply',
      );
      this.failTerminal(channel, failure);
      throw failure;
    }
    const validated = validateTerminalSpawnAck(normalized.value, {
      epoch: this.epoch,
      requestId,
      operationId: input.claim.operationId,
      reservationId: reservation.reservationId,
      streams: {
        input: allocation.input.streamNumber,
        output: allocation.output.streamNumber,
      },
      inputSource,
      deadlineNativeMs: input.deadlineNativeMs,
      geometry,
    });
    if (!validated.ok) {
      this.failTerminal(channel, validated.error);
      throw validated.error;
    }
    const snapshot = validated.value.terminal;
    // Retain the completed ACK's original snapshot and initial geometry even if
    // a newer observation raced ahead; do not rewind current geometry.
    terminal.initialSnapshot = snapshot;
    terminal.initialGeometry = snapshot.geometry;
    const applied = this.applyTerminalSnapshot(channel, snapshot);
    if (applied !== null) throw applied;
    if (validated.value.accepted) {
      channel.spawnAccepted = true;
      state.spawnAccepted = true;
      state.stage = 'started';
      if (state.revoked) {
        void this.cancel(input.claim).catch(() => undefined);
        throw state.error ?? error('SESSION_RESET', 'launch', 'claim revoked');
      }
      return;
    }
    // A refused acknowledgement may still own a late child. Keep it reachable.
    if (snapshot.launch.state === 'launched') state.stage = 'started';
    throw (
      validated.value.error ??
      error('NATIVE_ERROR', 'launch', 'the worker refused the terminal launch')
    );
  }

  async resizeTerminal(
    input: TerminalResizeInput,
  ): Promise<TerminalResizeOutcome> {
    this.requireLive(input.claim);
    const channel = this.requireChannel(input.claim);
    const terminal = channel.terminalMode;
    if (terminal === null)
      throw error(
        'CAPABILITY_UNAVAILABLE',
        'launch',
        'this operation is not a terminal channel',
        { capability: 'io.terminal', certainty: 'proved' },
      );
    const geometry = this.terminalGeometry(input.geometry);
    const snapshot = terminal.ledger.snapshot();
    if (
      channel.terminal ||
      snapshot === null ||
      snapshot.launch.state !== 'launched' ||
      snapshot.console.closeRequested ||
      snapshot.console.closeReturned
    )
      throw error(
        'STREAM_CLOSED',
        'write',
        'the terminal cannot be resized after launch refusal or close',
      );
    // A full replay cache refuses new resize work before an effect. Completed
    // commands are never silently evicted.
    if (terminal.resizeCommands.size >= MAX_TERMINAL_COMMANDS)
      throw error(
        'CAPACITY_EXCEEDED',
        'admission',
        'the terminal resize command replay cache is full',
        { dimension: 'terminal-control', retryable: false },
      );
    const requestId = `resize-${this.nextRequest++}`;
    const record: TerminalResizeRecord = { requestId, geometry, result: null };
    terminal.resizeCommands.set(requestId, record);
    const response = await this.request(requestId, {
      v: 1,
      epoch: this.epoch,
      kind: 'terminal-resize',
      requestId,
      operationId: input.claim.operationId,
      reservationId: terminal.allocation.reservationId,
      cols: geometry.cols,
      rows: geometry.rows,
    });
    const normalized = normalizeTerminalExchange(
      response,
      this.workerCleanupScope,
    );
    if (normalized === null)
      throw error(
        'PROTOCOL_VIOLATION',
        'running',
        'the terminal resize acknowledgement is not an exact reply',
      );
    const validated = validateTerminalResizeAck(normalized.value, {
      epoch: this.epoch,
      requestId,
      operationId: input.claim.operationId,
      reservationId: terminal.allocation.reservationId,
      streams: {
        input: terminal.allocation.input.streamNumber,
        output: terminal.allocation.output.streamNumber,
      },
      inputSource: terminal.inputSource,
      deadlineNativeMs: terminal.deadlineNativeMs,
      geometry,
    });
    if (!validated.ok) throw validated.error;
    const applied = this.applyTerminalSnapshot(
      channel,
      validated.value.terminal,
    );
    if (applied !== null) throw applied;
    if (!validated.value.accepted) throw validated.value.error;
    const result: TerminalResizeOutcome = {
      cols: validated.value.cols,
      rows: validated.value.rows,
      applied: validated.value.applied,
    };
    record.result = result;
    return result;
  }

  /**
   * Ask the worker to send its one synthetic interrupt byte to a live terminal.
   * The answer only says whether the request reached the input lane; the
   * snapshot interrupt leaf stays the authoritative observation.
   */
  async interruptTerminal(input: {
    readonly claim: LaunchClaim;
    readonly stream: StreamRef;
  }): Promise<TerminalInterruptOutcome> {
    this.requireLive(input.claim);
    const channel = this.requireChannel(input.claim);
    const terminal = channel.terminalMode;
    if (terminal === null)
      throw error(
        'CAPABILITY_UNAVAILABLE',
        'running',
        'this operation is not a terminal channel',
        { capability: 'io.terminal', certainty: 'proved' },
      );
    const allocation = terminal.allocation;
    const number = input.stream.streamNumber;
    if (
      number !== allocation.input.streamNumber &&
      number !== allocation.output.streamNumber
    )
      throw error(
        'ARGUMENT_INVALID',
        'running',
        'the interrupt selected another operation stream',
      );
    const requestId = `interrupt-${this.nextRequest++}`;
    const waiter = this.waitForCleanupReply(
      this.interruptWaiters,
      requestId,
      'the worker connection closed before the interrupt answer',
    );
    this.controlConnection().write(
      FRAME_TYPE.STATUS,
      'out',
      0,
      0,
      Buffer.from(
        JSON.stringify({
          v: 1,
          epoch: this.epoch,
          kind: 'terminal-interrupt',
          requestId,
          operationId: input.claim.operationId,
        }),
      ),
    );
    const response = await waiter;
    const failure = response['error'];
    if (failure !== undefined && failure !== null) {
      const shaped = failure as Partial<OperationError>;
      throw error(
        shaped.code ?? 'NATIVE_ERROR',
        'running',
        typeof shaped.message === 'string'
          ? shaped.message
          : 'the terminal refused the interrupt',
        {
          retryable: shaped.retryable === true,
          certainty: 'uncertain',
        },
      );
    }
    const observed = response['interrupt'];
    const interrupt: TerminalInterruptOutcome['interrupt'] =
      observed === 'pending' ||
      observed === 'written' ||
      observed === 'not-issued'
        ? observed
        : 'not-requested';
    return { requested: response['requested'] === true, interrupt };
  }

  /**
   * Repeated close is idempotent (PTY-04). While the claim is live the call
   * re-observes the native snapshot, because a repeated close can legitimately
   * advance to the closed state; once the claim or worker is retired the same
   * target replays the last outcome instead of reporting a stale handle, so a
   * caller retrying a close it never saw answered gets the first answer back.
   */
  async closeTerminal(
    input: TerminalCloseInput,
  ): Promise<PipeConnectionCloseResult> {
    const target = [
      input.claim.operationId,
      input.stream.streamNumber,
      input.direction ?? 'whole',
      input.finalOffset ?? 'none',
      input.drainDeadlineNativeMs,
    ].join('|');
    // A close that already completed for this exact target is final: replaying
    // it answers instantly and cannot report a stale handle or a second drain
    // deadline. A retained result that is not yet closed is re-observed,
    // because the same request may legitimately advance it.
    const settled = this.terminalCloseSettled.get(target);
    if (settled !== undefined && settled.ok && settled.value.closed === true)
      return this.replayClose(settled);
    const owned = this.operations.get(input.claim.operationId);
    if (owned !== undefined && owned.cleanup.complete) {
      // Every direction of a proved-clean terminal is closed already. A close
      // for it is the same request that was answered, so it answers the same
      // success instead of a stale handle or a teardown error.
      const snapshot = owned.terminalMode?.ledger.snapshot() ?? null;
      if (snapshot !== null) {
        return this.terminalCloseResult(
          snapshot,
          input.direction ?? null,
          null,
        );
      }
    }
    // A worker whose transport has already died can never answer this close, so
    // the caller learns the stale handle at once instead of waiting out the
    // declared drain deadline for an acknowledgement that cannot arrive.
    if (this.workerProvedGone())
      throw error('NATIVE_HANDLE_STALE', 'running', 'worker connection closed');
    try {
      const value = await this.closeTerminalOnce(input);
      this.retainClose(target, { ok: true, value });
      return value;
    } catch (cause) {
      const failure = cause as OperationError;
      // Any later failure of the same target answers with the outcome the
      // caller already received; only a first attempt can report a failure.
      const retained = this.terminalCloseSettled.get(target);
      if (retained !== undefined) return this.replayClose(retained);
      // Only a settled refusal is a fact worth replaying; a retryable or
      // uncertain failure must stay retryable.
      if (
        failure !== null &&
        typeof failure === 'object' &&
        typeof failure.code === 'string' &&
        typeof failure.phase === 'string' &&
        failure.retryable !== true &&
        failure.certainty !== 'uncertain'
      )
        this.retainClose(target, { ok: false, error: failure });
      throw cause;
    }
  }

  /** True once this backend can prove its worker is gone, never merely idle. */
  private workerProvedGone(): boolean {
    if (this.control === null) return false;
    return this.control.failedNow || this.data?.failedNow === true;
  }

  private retainClose(target: string, outcome: CloseOutcome): void {
    this.terminalCloseSettled.set(target, outcome);
    while (this.terminalCloseSettled.size > CLOSE_OUTCOME_LIMIT) {
      const oldest = this.terminalCloseSettled.keys().next().value;
      if (oldest === undefined) break;
      this.terminalCloseSettled.delete(oldest);
    }
  }

  private replayClose(outcome: CloseOutcome): PipeConnectionCloseResult {
    if (outcome.ok) return structuredClone(outcome.value);
    throw { ...outcome.error };
  }

  private async closeTerminalOnce(
    input: TerminalCloseInput,
  ): Promise<PipeConnectionCloseResult> {
    this.requireLive(input.claim);
    const channel = this.requireChannel(input.claim);
    const terminal = channel.terminalMode;
    if (terminal === null)
      throw error(
        'CAPABILITY_UNAVAILABLE',
        'close',
        'this operation is not a terminal channel',
        { capability: 'io.terminal', certainty: 'proved' },
      );
    const allocation = terminal.allocation;
    const isInput = input.stream.streamNumber === allocation.input.streamNumber;
    const isOutput =
      input.stream.streamNumber === allocation.output.streamNumber;
    if (!isInput && !isOutput)
      throw error(
        'ARGUMENT_INVALID',
        'close',
        'the close selected another operation stream',
      );
    const direction = input.direction ?? null;
    if (direction !== null && (direction === 'in' ? !isInput : !isOutput))
      throw error(
        'ARGUMENT_INVALID',
        'close',
        'the close direction disagrees with its selected stream',
      );
    const finalOffset = input.finalOffset ?? null;
    if (direction !== 'out' && terminal.inputSource === 'pipe') {
      if (finalOffset === null)
        throw error(
          'ARGUMENT_INVALID',
          'close',
          'a pipe-owned terminal input close needs its final fence',
        );
      const remembered = channel.stdinFence;
      if (
        (remembered !== null && remembered.finalOffset !== finalOffset) ||
        (terminal.stdinCloseCommand !== null &&
          terminal.stdinCloseCommand.finalOffset !== finalOffset)
      )
        throw error(
          'STREAM_CLOSED',
          'close',
          'this terminal input already carries a different fence',
        );
    } else if (finalOffset !== null) {
      throw error(
        'ARGUMENT_INVALID',
        'close',
        'only a pipe-owned terminal input close supplies a fence',
      );
    }
    if (direction === 'in' && terminal.inputSource === 'pipe') {
      const outcome = await this.closeTerminalInput(channel, {
        claim: input.claim,
        stream: input.stream,
        finalOffset: finalOffset as number,
        drainDeadlineNativeMs: input.drainDeadlineNativeMs,
      });
      if (outcome.kind === 'rejected') throw outcome.error;
      const snapshot = terminal.ledger.snapshot();
      if (snapshot === null)
        throw error(
          'PROTOCOL_VIOLATION',
          'close',
          'terminal input close has no observed snapshot',
        );
      return this.terminalCloseResult(snapshot, 'in', null);
    }
    const scope = direction ?? 'whole';
    const existing = terminal.closeCommands.get(scope);
    let requestId: string;
    let record: TerminalCloseRecord;
    if (existing !== undefined) {
      if (
        existing.direction !== direction ||
        existing.finalOffset !== finalOffset ||
        existing.drainDeadlineNativeMs !== input.drainDeadlineNativeMs
      )
        throw error(
          'STREAM_CLOSED',
          'close',
          'the terminal close scope already carries another request',
        );
      if (existing.pending !== null) return existing.pending;
      if (existing.result?.closed) return structuredClone(existing.result);
      requestId = existing.requestId;
      record = existing;
    } else {
      requestId = `terminal-close-${this.nextRequest++}`;
      record = {
        requestId,
        direction,
        finalOffset,
        drainDeadlineNativeMs: input.drainDeadlineNativeMs,
        result: null,
        pending: null,
      };
      terminal.closeCommands.set(scope, record);
    }
    const pending = (async () => {
      const response = await this.request(requestId, {
        v: 1,
        epoch: this.epoch,
        kind: 'terminal-close',
        requestId,
        operationId: input.claim.operationId,
        reservationId: allocation.reservationId,
        streamNumber: input.stream.streamNumber,
        direction,
        finalOffset,
        drainDeadlineNativeMs: input.drainDeadlineNativeMs,
      });
      const normalized = normalizeTerminalExchange(
        response,
        this.workerCleanupScope,
      );
      if (normalized === null)
        throw error(
          'PROTOCOL_VIOLATION',
          'close',
          'the terminal close acknowledgement is not an exact reply',
        );
      const validated = validateTerminalCloseAck(normalized.value, {
        epoch: this.epoch,
        requestId,
        operationId: input.claim.operationId,
        reservationId: allocation.reservationId,
        streams: {
          input: allocation.input.streamNumber,
          output: allocation.output.streamNumber,
        },
        inputSource: terminal.inputSource,
        deadlineNativeMs: terminal.deadlineNativeMs,
        streamNumber: input.stream.streamNumber,
        direction,
        finalOffset,
        drainDeadlineNativeMs: input.drainDeadlineNativeMs,
      });
      if (!validated.ok) throw validated.error;
      const applied = this.applyTerminalSnapshot(
        channel,
        validated.value.terminal,
      );
      if (applied !== null) throw applied;
      if (!validated.value.accepted) throw validated.value.error;
      const result = this.terminalCloseResult(
        validated.value.terminal,
        direction,
        requestId,
      );
      record.result = structuredClone(result);
      return result;
    })();
    record.pending = pending;
    try {
      return await pending;
    } finally {
      record.pending = null;
    }
  }

  private terminalCloseResult(
    snapshot: TerminalSnapshot,
    direction: StreamDirection | null,
    requestId: string | null,
  ): PipeConnectionCloseResult {
    const fact =
      requestId === null
        ? undefined
        : snapshot.closes.find((entry) => entry.requestId === requestId);
    const closedDirections = [
      ...(fact?.closedDirections ??
        (direction === 'in' && snapshot.input.closed ? ['in' as const] : [])),
    ];
    const wanted: StreamDirection[] =
      direction === null ? ['in', 'out'] : [direction];
    const consoleDone =
      snapshot.console.creation === 'not-started' ||
      snapshot.console.creation === 'failed' ||
      (snapshot.console.closeRequested && snapshot.console.closeReturned);
    const closed =
      wanted.every((entry) => closedDirections.includes(entry)) &&
      (direction !== null || consoleDone);
    const discarded = [];
    if (wanted.includes('in') && snapshot.input.discarded !== null)
      discarded.push(snapshot.input.discarded);
    if (wanted.includes('out') && snapshot.output.discarded !== null)
      discarded.push(snapshot.output.discarded);
    return {
      closed,
      closedDirections,
      disposition: discarded.length > 0 ? 'discarded' : 'drained',
      discarded,
      pendingCleanup: [...snapshot.cleanup.pending],
    };
  }

  private applyTerminalSnapshot(
    channel: OperationChannel,
    snapshot: TerminalSnapshot,
    escalation?: NativeEscalation,
  ): OperationError | null {
    const terminal = channel.terminalMode;
    if (terminal === null) return null;
    const conflict = this.terminalSnapshotConflict(channel, snapshot);
    if (conflict !== null) return conflict;
    const accepted = terminal.ledger.accept(snapshot);
    if (!accepted.ok) return accepted.error;
    if (accepted.changed) {
      terminal.onTerminalSnapshot(snapshot);
      this.terminalLaunchObserved(channel, snapshot);
      this.deliverTerminalEvents(channel, accepted.events);
    } else {
      this.flushTerminalEnd(channel);
    }
    if (escalation !== undefined) {
      this.observeTerminalCleanup(
        channel,
        terminal.ledger.snapshot()?.cleanup ?? snapshot.cleanup,
        escalation,
      );
      channel.onCleanup(channel.cleanup);
    }
    return null;
  }

  private observeTerminalCleanup(
    channel: OperationChannel,
    cleanup: CleanupFacts,
    escalation: NativeEscalation | null,
  ): void {
    const previous = channel.cleanup.escalation;
    // Incoming native escalation replaces; incoming null keeps the previous
    // native fact. Force comes only from the worker's own escalation.
    const retained = escalation ?? previous;
    channel.cleanup = {
      ...cleanup,
      pending: [...cleanup.pending],
      ...(retained === undefined ? {} : { escalation: retained }),
    };
  }

  private flushTerminalEnd(channel: OperationChannel): void {
    const terminal = channel.terminalMode;
    if (
      terminal === null ||
      terminal.pendingEnd === null ||
      terminal.pendingCallbacks > 0
    )
      return;
    const end = terminal.pendingEnd;
    terminal.pendingEnd = null;
    if (terminal.outputEnd !== null) return;
    terminal.outputEnd = end;
    this.clearEofTimer(channel, 'stdout');
    terminal.onProducerEnd(terminal.allocation.output.streamNumber, end);
  }

  private terminalLaunchObserved(
    channel: OperationChannel,
    snapshot: TerminalSnapshot,
  ): void {
    const terminal = channel.terminalMode as TerminalChannel;
    if (snapshot.exit !== null) terminal.observedExit ??= { ...snapshot.exit };
    if (snapshot.deadline !== null)
      terminal.observedDeadline ??= { ...snapshot.deadline };
    if (snapshot.input.fence !== null)
      channel.stdinFence = {
        finalOffset: snapshot.input.fence.finalOffset,
        applied: snapshot.input.fence.fence === 'applied',
      };
    if (snapshot.launch.state === 'launched') terminal.launchReady = true;
    if (
      terminal.launchReady ||
      snapshot.launch.state === 'failed' ||
      snapshot.launch.state === 'not-launched'
    )
      terminal.settleLaunchBarrier();
  }

  private terminalSnapshotConflict(
    channel: OperationChannel,
    snapshot: TerminalSnapshot,
  ): OperationError | null {
    const terminal = channel.terminalMode as TerminalChannel;
    for (const [observed, retained] of [
      [terminal.observedExit, snapshot.exit],
      [terminal.observedDeadline, snapshot.deadline],
    ]) {
      if (
        observed !== null &&
        retained !== null &&
        !sameTerminalValue(observed, retained)
      )
        return error(
          'PROTOCOL_VIOLATION',
          'running',
          'terminal live fact disagrees with its retained snapshot',
        );
    }
    return this.terminalEndConflict(channel, snapshot.output.end);
  }

  private observeTerminalExit(
    channel: OperationChannel,
    message: Record<string, unknown>,
  ): void {
    const terminal = channel.terminalMode as TerminalChannel;
    const code = message['exitCode'];
    const atNativeMs = exactCount(message['atNativeMs']);
    const signal = message['signal'] ?? null;
    const coreDump = message['coreDump'] ?? null;
    const certainty =
      message['certainty'] ?? (code === null ? 'uncertain' : 'proved');
    if (
      (code !== null &&
        (typeof code !== 'number' || !Number.isSafeInteger(code))) ||
      atNativeMs === null ||
      (signal !== null && typeof signal !== 'string') ||
      (signal !== null &&
        (signal.startsWith('signal:') || signal.includes('+'))) ||
      (coreDump !== null && typeof coreDump !== 'boolean') ||
      (certainty !== 'proved' && certainty !== 'uncertain')
    ) {
      this.failTerminal(
        channel,
        error(
          'PROTOCOL_VIOLATION',
          'running',
          'terminal exit is not an exact fact',
        ),
      );
      return;
    }
    const fact: ProcessExitFact = {
      exitCode: code as number | null,
      signal,
      ...(coreDump === null ? {} : { coreDump }),
      atNativeMs,
      certainty,
    };
    if (
      terminal.observedExit !== null &&
      !sameTerminalValue(terminal.observedExit, fact)
    ) {
      this.failTerminal(
        channel,
        error('PROTOCOL_VIOLATION', 'running', 'terminal live exit changed'),
      );
      return;
    }
    terminal.observedExit = fact;
    // A raw exit cannot choose a host cause ahead of the retained owner
    // decision. The full snapshot/record recovers and publishes both in order.
  }

  private observeTerminalDeadline(
    channel: OperationChannel,
    message: Record<string, unknown>,
  ): void {
    const terminal = channel.terminalMode as TerminalChannel;
    const deadlineNativeMs = exactCount(message['deadlineNativeMs']);
    const atNativeMs = exactCount(message['atNativeMs']);
    if (
      deadlineNativeMs === null ||
      deadlineNativeMs !== terminal.deadlineNativeMs ||
      atNativeMs === null ||
      atNativeMs < deadlineNativeMs
    ) {
      this.failTerminal(
        channel,
        error(
          'PROTOCOL_VIOLATION',
          'running',
          'terminal deadline is not an exact due fact',
        ),
      );
      return;
    }
    const fact = { deadlineNativeMs, atNativeMs };
    if (
      terminal.observedDeadline !== null &&
      !sameTerminalValue(terminal.observedDeadline, fact)
    ) {
      this.failTerminal(
        channel,
        error(
          'PROTOCOL_VIOLATION',
          'running',
          'terminal live deadline changed',
        ),
      );
      return;
    }
    terminal.observedDeadline = fact;
  }

  private terminalEndConflict(
    channel: OperationChannel,
    end: ProducerEndFact | null,
  ): OperationError | null {
    const observed = channel.terminalMode?.observedEnd;
    return observed != null && end !== null && !sameTerminalValue(observed, end)
      ? error(
          'PROTOCOL_VIOLATION',
          'read',
          'terminal output end changed between live and retained facts',
        )
      : null;
  }

  private terminalObservedEnd(
    channel: OperationChannel,
    fact: ProducerEndFact,
  ): void {
    const terminal = channel.terminalMode as TerminalChannel;
    const conflict = this.terminalEndConflict(channel, fact);
    if (conflict !== null) {
      this.failTerminal(channel, conflict);
      return;
    }
    if (terminal.observedEnd !== null) return;
    terminal.observedEnd = { ...fact };
    if (fact.kind === 'eof') this.terminalEofEvents(channel, fact.finalOffset);
    else this.terminalEnd(channel, fact);
  }

  private failTerminal(
    channel: OperationChannel,
    failure: OperationError,
  ): void {
    const terminal = channel.terminalMode;
    if (terminal === null) return;
    terminal.ledger.markFailureDelivered();
    terminal.onFailure(failure);
  }

  async write(input: {
    readonly claim: LaunchClaim;
    readonly stream: StreamRef;
    readonly offset: ExactU64;
    readonly bytes: Uint8Array;
    readonly deadlineNativeMs: number;
  }): Promise<WriteOutcome> {
    const channel = this.requireChannel(input.claim);
    if (
      channel.terminalMode !== null &&
      channel.terminalMode.inputSource !== 'pipe'
    ) {
      return {
        kind: 'rejected',
        acceptedBytes: 0,
        writtenBytes: 0,
        certainty: 'proved',
        error: error(
          'STREAM_CLOSED',
          'write',
          'this terminal input is not a pipe owned by the broker',
        ),
      };
    }
    if (
      input.stream.direction !== 'in' ||
      input.stream.operationId !== channel.operationId ||
      channel.streams.stdin === null ||
      input.stream.streamNumber !== channel.streams.stdin.streamNumber ||
      input.offset !== channel.stdinOffset
    ) {
      return {
        kind: 'rejected',
        acceptedBytes: 0,
        writtenBytes: 0,
        certainty: 'proved',
        error: error(
          'STREAM_OFFSET_MISMATCH',
          'write',
          'write does not continue the stdin prefix',
        ),
      };
    }
    if (input.bytes.byteLength === 0) {
      return {
        kind: 'rejected',
        acceptedBytes: 0,
        writtenBytes: 0,
        certainty: 'proved',
        error: error('ARGUMENT_INVALID', 'write', 'a write must be non-empty'),
      };
    }
    if (channel.referenceBytes !== null) {
      this.requireLive(input.claim);
      const outcome = await channel.referenceBytes.write(
        input.offset,
        input.bytes,
        input.deadlineNativeMs > 0
          ? input.deadlineNativeMs
          : this.nativeNow() + DATA_TIMEOUT_MS,
      );
      if (outcome.kind === 'accepted') channel.stdinOffset = outcome.nextOffset;
      return outcome;
    }
    const deadline = this.nativeNow() + DATA_TIMEOUT_MS;
    let accepted = 0;
    while (accepted < input.bytes.length) {
      if (
        input.deadlineNativeMs > 0 &&
        this.nativeNow() >= input.deadlineNativeMs
      ) {
        return {
          kind: 'rejected',
          acceptedBytes: accepted,
          writtenBytes: channel.stdinWritten,
          certainty: 'proved',
          error: error(
            'DEADLINE_EXPIRED',
            'write',
            'deadline elapsed before the write',
          ),
        };
      }
      if (channel.stdinCredit <= 0) {
        if (this.nativeNow() >= deadline) {
          return {
            kind: 'rejected',
            acceptedBytes: accepted,
            writtenBytes: channel.stdinWritten,
            certainty: 'uncertain',
            error: error(
              'STREAM_CREDIT_TIMEOUT',
              'write',
              'no stdin credit before the deadline',
            ),
          };
        }
        await new Promise((resolve) => setTimeout(resolve, 2));
        continue;
      }
      const take = Math.min(
        channel.stdinCredit,
        input.bytes.length - accepted,
        this.workerByteBound('dataFrameMax', DATA_FRAME_MAX),
      );
      const chunk = Buffer.from(
        input.bytes.subarray(accepted, accepted + take),
      );
      try {
        this.dataConnection().write(
          FRAME_TYPE.DATA,
          'in',
          input.stream.streamNumber,
          channel.stdinOffset,
          chunk,
        );
      } catch (cause) {
        return {
          kind: 'rejected',
          acceptedBytes: accepted,
          writtenBytes: channel.stdinWritten,
          certainty: 'proved',
          error: error('NATIVE_ERROR', 'write', String(cause)),
        };
      }
      channel.stdinCredit -= take;
      channel.stdinOffset += take;
      accepted += take;
    }
    // `accepted` is what the adapter framed and handed to its own socket; it is
    // not proof that the child stdin owns the bytes. Only the worker's written
    // facts are reported here, so a buffered socket write never reads as done.
    return {
      kind: 'accepted',
      acceptedBytes: accepted,
      writtenBytes: channel.stdinWritten,
      nextOffset: channel.stdinOffset,
      continued: false,
    };
  }

  /**
   * Terminal pipe-input close. It shares the channel's one input fence with a
   * general directional/whole close, so the two public routes converge.
   */
  private async closeTerminalInput(
    channel: OperationChannel,
    input: {
      readonly claim: LaunchClaim;
      readonly stream: StreamRef;
      readonly finalOffset: ExactU64;
      readonly drainDeadlineNativeMs: number;
    },
  ): Promise<StdinFenceOutcome> {
    const terminal = channel.terminalMode as TerminalChannel;
    const allocation = terminal.allocation;
    if (
      terminal.inputSource !== 'pipe' ||
      input.stream.streamNumber !== allocation.input.streamNumber ||
      input.stream.direction !== 'in'
    ) {
      return {
        kind: 'rejected',
        acceptedBytes: channel.stdinOffset,
        certainty: 'proved',
        error: error(
          'STREAM_CLOSED',
          'close',
          'closeStdin requires this terminal pipe input',
        ),
      };
    }
    if (input.finalOffset < channel.stdinOffset) {
      return {
        kind: 'rejected',
        acceptedBytes: channel.stdinOffset,
        certainty: 'proved',
        error: error(
          'STREAM_CLOSED',
          'close',
          'final offset is behind the accepted terminal input prefix',
        ),
      };
    }
    const remembered = channel.stdinFence;
    const whole = terminal.closeCommands.get('whole');
    if (
      (remembered !== null && remembered.finalOffset !== input.finalOffset) ||
      (whole !== undefined && whole.finalOffset !== input.finalOffset)
    ) {
      return {
        kind: 'rejected',
        acceptedBytes: channel.stdinOffset,
        certainty: 'proved',
        error: error(
          'STREAM_CLOSED',
          'close',
          'this terminal input already carries a fence at another offset',
        ),
      };
    }
    const retained = terminal.stdinCloseCommand;
    if (
      retained !== null &&
      (retained.finalOffset !== input.finalOffset ||
        retained.drainDeadlineNativeMs !== input.drainDeadlineNativeMs)
    ) {
      return {
        kind: 'rejected',
        acceptedBytes: channel.stdinOffset,
        certainty: 'proved',
        error: error(
          'STREAM_CLOSED',
          'close',
          'this terminal input close already carries another request',
        ),
      };
    }
    const command = retained ?? {
      requestId: `close-${this.nextRequest++}`,
      finalOffset: input.finalOffset,
      drainDeadlineNativeMs: input.drainDeadlineNativeMs,
      accepted: false,
      pending: null,
    };
    terminal.stdinCloseCommand = command;
    if (command.pending !== null) return command.pending;
    const observed = terminal.ledger.snapshot()?.input;
    if (
      command.accepted &&
      observed?.closed &&
      observed.fence?.finalOffset === input.finalOffset &&
      observed.fence.fence === 'applied'
    ) {
      return {
        kind: 'accepted',
        fence: 'applied',
        finalOffset: input.finalOffset,
      };
    }
    const deadline = command.drainDeadlineNativeMs;
    const attempt = (async (): Promise<StdinFenceOutcome> => {
      while (input.finalOffset > channel.stdinOffset) {
        if (this.nativeNow() >= deadline || channel.terminal) {
          return {
            kind: 'rejected',
            acceptedBytes: channel.stdinOffset,
            certainty: 'proved',
            error: error(
              'STREAM_OFFSET_MISMATCH',
              'close',
              'final offset was never framed for this terminal input',
            ),
          };
        }
        await new Promise((resolve) => setTimeout(resolve, 2));
      }
      channel.stdinFence = { finalOffset: input.finalOffset, applied: false };
      const requestId = command.requestId;
      const pending = this.waitFor(requestId, deadline, 'close-ack');
      try {
        this.controlConnection().write(
          FRAME_TYPE.CLOSE,
          'out',
          input.stream.streamNumber,
          input.finalOffset,
          Buffer.from(
            JSON.stringify({
              v: 1,
              epoch: this.epoch,
              kind: 'close',
              requestId,
              operationId: channel.operationId,
              reservationId: allocation.reservationId,
              streamNumber: input.stream.streamNumber,
              direction: 'in',
              finalOffset: input.finalOffset,
              drainDeadlineNativeMs: command.drainDeadlineNativeMs,
            }),
          ),
        );
      } catch {
        const waiter = this.pending.get(requestId);
        if (waiter !== undefined) {
          clearTimeout(waiter.timer);
          this.pending.delete(requestId);
          waiter.reject(
            error(
              'NATIVE_ERROR',
              'close',
              'the terminal input close write failed',
              { certainty: 'uncertain' },
            ),
          );
        }
      }
      let response: Record<string, unknown>;
      try {
        response = await pending;
      } catch {
        return {
          kind: 'rejected',
          acceptedBytes: channel.stdinOffset,
          certainty: 'uncertain',
          error: error(
            'NATIVE_ERROR',
            'close',
            'the terminal input close has no validated acknowledgement',
            { certainty: 'uncertain', retryable: true },
          ),
        };
      }
      const normalized = normalizeTerminalExchange(
        response,
        this.workerCleanupScope,
      );
      if (normalized === null) {
        throw error(
          'PROTOCOL_VIOLATION',
          'close',
          'the terminal close acknowledgement is not an exact reply',
        );
      }
      const validated = validateTerminalStdinCloseAck(normalized.value, {
        epoch: this.epoch,
        requestId,
        operationId: channel.operationId,
        reservationId: allocation.reservationId,
        streams: {
          input: allocation.input.streamNumber,
          output: allocation.output.streamNumber,
        },
        inputSource: terminal.inputSource,
        deadlineNativeMs: terminal.deadlineNativeMs,
        streamNumber: input.stream.streamNumber,
        direction: 'in',
        finalOffset: input.finalOffset,
        drainDeadlineNativeMs: command.drainDeadlineNativeMs,
      });
      if (!validated.ok) {
        throw validated.error;
      }
      const applied = this.applyTerminalSnapshot(
        channel,
        validated.value.terminal,
      );
      if (applied !== null) throw applied;
      const current = terminal.ledger.snapshot() as TerminalSnapshot;
      channel.stdinWritten = current.input.counters.written;
      channel.stdinDiscarded = current.input.counters.discarded;
      channel.stdinFence =
        current.input.fence === null
          ? null
          : {
              finalOffset: current.input.fence.finalOffset,
              applied: current.input.fence.fence === 'applied',
            };
      command.accepted = validated.value.accepted;
      if (!validated.value.accepted)
        return {
          kind: 'rejected',
          acceptedBytes: validated.value.acceptedBytes,
          certainty: validated.value.error.certainty ?? 'uncertain',
          error: validated.value.error,
        };
      return {
        kind: 'accepted',
        fence: validated.value.fence,
        finalOffset: validated.value.finalOffset,
      };
    })();
    command.pending = attempt;
    try {
      return await attempt;
    } finally {
      command.pending = null;
    }
  }

  async closeStdin(input: {
    readonly claim: LaunchClaim;
    readonly stream: StreamRef;
    readonly finalOffset: ExactU64;
    readonly drainDeadlineNativeMs: number;
  }): Promise<StdinFenceOutcome> {
    const channel = this.requireChannel(input.claim);
    if (channel.terminalMode !== null)
      return this.closeTerminalInput(channel, input);
    if (
      channel.streams.stdin === null ||
      input.stream.streamNumber !== channel.streams.stdin.streamNumber ||
      input.stream.direction !== 'in'
    ) {
      return {
        kind: 'rejected',
        acceptedBytes: channel.stdinOffset,
        certainty: 'proved',
        error: error(
          'STREAM_UNBOUND',
          'close',
          'the stream is not this operation stdin',
        ),
      };
    }
    if (channel.referenceBytes !== null) {
      return channel.referenceBytes.closeStdin(
        input.finalOffset,
        input.drainDeadlineNativeMs > 0
          ? input.drainDeadlineNativeMs
          : this.nativeNow() + DATA_TIMEOUT_MS,
      );
    }
    if (input.finalOffset < channel.stdinOffset) {
      return {
        kind: 'rejected',
        acceptedBytes: channel.stdinOffset,
        certainty: 'proved',
        error: error(
          'STREAM_CLOSED',
          'close',
          'final offset is behind the accepted stdin prefix',
        ),
      };
    }
    // One fence per stdin. A retry at the same offset is idempotent: it reports
    // a settled close without a round trip, and otherwise resends the frame in
    // case the first acknowledgement was lost.
    const remembered = channel.stdinFence;
    if (remembered !== null && remembered.finalOffset !== input.finalOffset) {
      return {
        kind: 'rejected',
        acceptedBytes: channel.stdinOffset,
        certainty: 'proved',
        error: error(
          'STREAM_CLOSED',
          'close',
          'this stdin already carries a fence at another offset',
        ),
      };
    }
    if (remembered !== null && remembered.applied) {
      return {
        kind: 'accepted',
        fence: 'applied',
        finalOffset: input.finalOffset,
      };
    }
    // A fence may name an offset a concurrent write is still framing. Wait for
    // it to be reached, then close; the bytes are never assumed.
    const fenceDeadline =
      input.drainDeadlineNativeMs > 0
        ? input.drainDeadlineNativeMs
        : this.nativeNow() + DATA_TIMEOUT_MS;
    while (input.finalOffset > channel.stdinOffset) {
      if (this.nativeNow() >= fenceDeadline || channel.terminal) {
        return {
          kind: 'rejected',
          acceptedBytes: channel.stdinOffset,
          certainty: 'proved',
          error: error(
            'STREAM_OFFSET_MISMATCH',
            'close',
            'final offset was never framed for this stdin',
          ),
        };
      }
      await new Promise((resolve) => setTimeout(resolve, 2));
    }
    // Remember the fence before it is sent: if the ack is lost, the next attempt
    // must recognise the same fence instead of opening a second one.
    channel.stdinFence = { finalOffset: input.finalOffset, applied: false };
    const requestId = `close-${this.nextRequest++}`;
    const pending = this.waitFor(
      requestId,
      input.drainDeadlineNativeMs > 0
        ? input.drainDeadlineNativeMs
        : this.nativeNow() + DATA_TIMEOUT_MS,
      'close-ack',
    );
    this.controlConnection().write(
      FRAME_TYPE.CLOSE,
      'out',
      input.stream.streamNumber,
      input.finalOffset,
      Buffer.from(
        JSON.stringify({
          v: 1,
          epoch: this.epoch,
          kind: 'close',
          requestId,
          operationId: channel.operationId,
          streamNumber: input.stream.streamNumber,
          direction: 'in',
          finalOffset: input.finalOffset,
        }),
      ),
    );
    let response: Record<string, unknown>;
    try {
      response = await pending;
    } catch {
      // The acknowledgement was lost. The fence stays queued and a retry at the
      // same offset resends it; never report applied without the worker's word.
      return {
        kind: 'accepted',
        fence: 'queued',
        finalOffset: channel.stdinOffset,
      };
    }
    const acknowledgedFinal = response['finalOffset'];
    const acknowledgedAccepted = response['acceptedBytes'];
    const acknowledgedWritten = response['writtenBytes'];
    const failedFence = response['fence'] === 'failed';
    if (
      acknowledgedFinal !== input.finalOffset ||
      typeof acknowledgedAccepted !== 'number' ||
      !Number.isSafeInteger(acknowledgedAccepted) ||
      typeof acknowledgedWritten !== 'number' ||
      !Number.isSafeInteger(acknowledgedWritten) ||
      acknowledgedWritten < 0 ||
      acknowledgedWritten > channel.stdinOffset
    ) {
      channel.stdinFence = null;
      throw error(
        'PROTOCOL_VIOLATION',
        'close',
        'the stdin close acknowledgement contradicts the accepted prefix',
      );
    }
    if (failedFence) {
      // A failed fence is validated by the ordered prefixes: written never
      // exceeds what the worker accepted, and the worker can legitimately sit
      // behind the broker's sent cursor when its natural end settled the
      // fence ahead of the last DATA. Equality stays required for an applied
      // fence only.
      if (
        acknowledgedAccepted < 0 ||
        acknowledgedAccepted > channel.stdinOffset ||
        acknowledgedWritten > acknowledgedAccepted
      ) {
        channel.stdinFence = null;
        throw error(
          'PROTOCOL_VIOLATION',
          'close',
          'the failed stdin close acknowledgement contradicts the ordered prefixes',
        );
      }
    } else if (acknowledgedAccepted !== channel.stdinOffset) {
      channel.stdinFence = null;
      throw error(
        'PROTOCOL_VIOLATION',
        'close',
        'the stdin close acknowledgement contradicts the accepted prefix',
      );
    }
    this.applyStdinFacts(channel, { writtenBytes: acknowledgedWritten });
    // A failed fence names its exact discarded suffix: account it in the
    // cumulative input discard the progress surface already carries.
    const discarded = response['discarded'];
    if (Array.isArray(discarded)) {
      for (const range of discarded) {
        if (range === null || typeof range !== 'object') continue;
        const start = exactCount((range as Record<string, unknown>)['start']);
        const end = exactCount((range as Record<string, unknown>)['end']);
        if (start === null || end === null || end < start) continue;
        channel.stdinDiscarded = Math.max(channel.stdinDiscarded, end - start);
      }
      this.reportInputProgress(channel);
    }
    if (failedFence) {
      // A failed fence is not a queued one: the drain can never complete, so
      // the close is answered with its exact provenance, never a success and
      // never a wait that would queue forever. The accepted count is the
      // worker's own: bytes the broker sent but the worker never accepted keep
      // their delivery uncertain, which is exactly what the uncertain
      // certainty carries.
      channel.stdinFence = { finalOffset: input.finalOffset, applied: false };
      return {
        kind: 'rejected',
        acceptedBytes: acknowledgedAccepted,
        certainty: 'uncertain',
        error: error(
          'NATIVE_ERROR',
          'close',
          'the stdin fence failed: accepted bytes past the written prefix were discarded',
        ),
      };
    }
    const applied =
      response['fence'] === 'applied' &&
      channel.stdinWritten >= input.finalOffset;
    channel.stdinFence = { finalOffset: input.finalOffset, applied };
    return {
      kind: 'accepted',
      fence: applied ? 'applied' : 'queued',
      finalOffset: channel.stdinOffset,
    };
  }

  async cancel(claim: LaunchClaim): Promise<void> {
    const channel = this.operations.get(claim.operationId);
    channel?.referenceBytes?.stop();
    if (channel !== undefined) this.naturalExits.delete(channel);
    if (channel === undefined) return;
    // A terminal operation can still own live descendants: only a proved
    // cleanup means there is nothing left for a cancel to stop.
    if (channel.terminal && channel.cleanup.complete) return;
    this.controlConnection().write(
      FRAME_TYPE.CANCEL,
      'out',
      0,
      0,
      Buffer.from(
        JSON.stringify({
          v: 1,
          epoch: this.epoch,
          kind: 'cancel',
          operationId: claim.operationId,
        }),
      ),
    );
    this.cancelGrace.set(claim.operationId, this.nativeNow());
  }

  async extendDeadline(
    claim: LaunchClaim,
    nativeDeadlineMs: number,
  ): Promise<DeadlineOutcome> {
    const pipeline = this.operations.get(claim.operationId)?.pipeline ?? null;
    const stageDeadlines =
      pipeline !== null && this.capabilities().pipelineStageDeadlines === 1;
    if (stageDeadlines && exactPositive(nativeDeadlineMs) === null) {
      throw error(
        'ARGUMENT_INVALID',
        'launch',
        'a deadline extension must be an exact positive native millisecond count',
      );
    }
    // An operation in preparation can be extended before its worker's control
    // connection exists; wait for that start like every launch path does.
    await this.startWorker();
    const requestId = `deadline-${this.nextRequest++}`;
    const response = await this.request(requestId, {
      v: 1,
      epoch: this.epoch,
      kind: 'extend-deadline',
      requestId,
      operationId: claim.operationId,
      deadlineNativeMs: nativeDeadlineMs,
    });
    if (response['kind'] !== 'deadline-ack') {
      throw error(
        'PROTOCOL_VIOLATION',
        'running',
        'deadline acknowledgement has the wrong kind',
      );
    }
    if (
      stageDeadlines &&
      pipeline !== null &&
      !pipeline.launchDecided &&
      response['accepted'] === true &&
      response['effectiveDeadlineNativeMs'] === undefined
    ) {
      // The worker accepted the bound before its launch decision reached the
      // host, so the acknowledgement carries no decision-derived pair. Stage caps
      // are configuration: the host reports the pair the launch will enforce.
      const caps = pipeline.config.stages.map(
        (stage) => stage.deadlineNativeMs,
      );
      let effective = nativeDeadlineMs;
      for (const cap of caps)
        if (cap !== null && cap < effective) effective = cap;
      const limiting = caps.flatMap((cap, index) =>
        cap !== null && cap === effective ? [index] : [],
      );
      pipeline.graphDeadlineNativeMs = nativeDeadlineMs;
      return {
        accepted: true,
        nativeDeadlineMs,
        effectiveDeadlineNativeMs: effective,
        limitingStageIndices: Object.freeze(limiting),
      };
    }
    if (stageDeadlines && pipeline !== null) {
      const validated = validatePipelineDeadlineAck(response, {
        operationId: claim.operationId,
        requestedNativeMs: nativeDeadlineMs,
        stageCount: pipeline.config.stages.length,
        stageCaps: pipeline.config.stages.map(
          (stage) => stage.deadlineNativeMs,
        ),
      });
      if (!validated.ok) throw validated.error;
      if (validated.value.accepted) {
        pipeline.graphDeadlineNativeMs = validated.value.nativeDeadlineMs;
      }
      return validated.value;
    }
    const accepted = response['accepted'] === true;
    const native = response['nativeDeadlineMs'];
    if (accepted && exactPositive(native) === null) {
      throw error(
        'PROTOCOL_VIOLATION',
        'running',
        'deadline acknowledgement is invalid',
      );
    }
    if (accepted && pipeline !== null && typeof native === 'number') {
      pipeline.graphDeadlineNativeMs = native;
    }
    return {
      accepted,
      nativeDeadlineMs: typeof native === 'number' ? native : 0,
    };
  }

  /**
   * Non-blocking observation: return the latest known facts and refresh them in
   * the background. A query blocked by bulk I/O never blocks the caller.
   */
  async cleanup(claim: LaunchClaim): Promise<CleanupFacts> {
    const state = this.claims.get(claim.operationId);
    const channel = this.operations.get(claim.operationId);
    if ((state !== undefined || channel !== undefined) && state !== claim) {
      throw error(
        'OPERATION_NOT_OWNED',
        'cleanup',
        'the claim is not the one this backend registered',
      );
    }
    if (channel === undefined) {
      if (this.unprovedRetirements.has(claim)) {
        return {
          scope: this.workerCleanupScope,
          complete: false,
          certainty: 'uncertain',
          pending: [PROCESS_GROUP_DESCENDANTS],
        };
      }
      if (this.completedClaims.has(claim)) {
        return {
          scope: this.workerCleanupScope,
          complete: true,
          certainty: 'proved',
          pending: [],
        };
      }
      return {
        scope: this.workerCleanupScope,
        complete: false,
        certainty: 'uncertain',
        pending: [claim.operationId],
      };
    }
    void this.queryCleanup(channel).catch(() => undefined);
    const facts = this.withByteCleanup(channel, channel.cleanup);
    return { ...facts, pending: [...facts.pending] };
  }

  private async queryCleanup(channel: OperationChannel): Promise<void> {
    const requestId = `query-${this.nextRequest++}`;
    // A cleanup query is answered by operation. A release acknowledgement
    // carries a request id, so the two answers can never satisfy each other.
    const waiter = this.waitForQuery(channel.operationId);
    this.controlConnection().write(
      FRAME_TYPE.STATUS,
      'out',
      0,
      0,
      Buffer.from(
        JSON.stringify({
          v: 1,
          epoch: this.epoch,
          kind: 'cleanup-query',
          requestId,
          operationId: channel.operationId,
        }),
      ),
    );
    // The shared dispatcher validated and committed the observation before it
    // resolved this waiter, so nothing is applied twice here.
    await waiter;
    channel.onCleanup(channel.cleanup);
  }

  /**
   * One validated consumer-cleanup observation shared by query, release and
   * unsolicited cleanup answers. Everything is staged and checked before the
   * live ledger, cleanup facts, stdin counters or callbacks change.
   */
  private consumeCleanupResponse(
    channel: OperationChannel,
    message: Record<string, unknown>,
  ): OperationError | null {
    if (channel.terminalMode !== null)
      return this.applyTerminalCleanupSnapshot(channel, message);
    const pipeline = channel.pipeline;
    if (pipeline === null || pipeline.completion !== 'consumer') {
      // Strict and byte channels keep their exact legacy behavior.
      channel.cleanup = this.withByteCleanup(
        channel,
        mapCleanupFacts(
          message['cleanup'],
          channel.operationId,
          this.workerCleanupScope,
          message['descendants'],
        ),
      );
      if (channel.referenceBytes === null)
        this.applyStdinFacts(channel, message['stdin']);
      return null;
    }
    return this.applyConsumerCleanupSnapshot(channel, message);
  }

  /**
   * One terminal cleanup answer: normalize both snapshot locations and the five
   * outer leaves on a fresh copy, validate everything, then commit and deliver.
   */
  private applyTerminalCleanupSnapshot(
    channel: OperationChannel,
    message: Record<string, unknown>,
  ): OperationError | null {
    const terminal = channel.terminalMode as TerminalChannel;
    const normalized = normalizeTerminalExchange(
      message,
      this.workerCleanupScope,
    );
    if (normalized === null)
      return error(
        'PROTOCOL_VIOLATION',
        'cleanup',
        'the terminal cleanup answer is not an exact terminal reply',
      );
    const outer = normalized.cleanup;
    if (outer === null)
      return error(
        'PROTOCOL_VIOLATION',
        'cleanup',
        'the terminal cleanup answer lacks its five cleanup leaves',
      );
    if (
      message['found'] === false &&
      (normalized.snapshot !== null || normalized.nestedSnapshot !== null)
    )
      return error(
        'PROTOCOL_VIOLATION',
        'cleanup',
        'a not-found terminal answer carried a snapshot',
      );
    const context = this.terminalContext(channel);
    let snapshot: TerminalSnapshot | null = null;
    let topSnapshot: TerminalSnapshot | null = null;
    if (normalized.snapshot !== null) {
      const parsed = parseTerminalSnapshot(normalized.snapshot, context);
      if (!parsed.ok) return parsed.error;
      topSnapshot = parsed.value;
    }
    if (normalized.nestedSnapshot !== null) {
      const parsed = parseTerminalSnapshot(normalized.nestedSnapshot, context);
      if (!parsed.ok) return parsed.error;
      snapshot = parsed.value;
    }
    if (topSnapshot !== null && snapshot !== null) {
      if (!sameTerminalValue(topSnapshot, snapshot))
        return error(
          'PROTOCOL_VIOLATION',
          'cleanup',
          'the terminal answer carries two different snapshots',
        );
      snapshot = topSnapshot;
    } else {
      snapshot ??= topSnapshot;
    }
    if (snapshot !== null && !sameTerminalCleanup(snapshot.cleanup, outer))
      return error(
        'PROTOCOL_VIOLATION',
        'cleanup',
        'the terminal snapshot cleanup disagrees with the outer cleanup',
      );
    const conflict =
      snapshot === null
        ? null
        : this.terminalSnapshotConflict(channel, snapshot);
    if (conflict !== null) return conflict;
    let changed = false;
    let events: readonly TerminalEvent[] = [];
    if (snapshot !== null) {
      const accepted = terminal.ledger.accept(snapshot);
      if (!accepted.ok) return accepted.error;
      changed = accepted.changed;
      events = accepted.events;
    }
    // Historical records are replay only; keep the latest retained cleanup.
    const currentCleanup = terminal.ledger.snapshot()?.cleanup ?? outer;
    this.observeTerminalCleanup(
      channel,
      currentCleanup,
      parseEscalation(message['escalation']),
    );
    if (snapshot !== null && changed) {
      terminal.onTerminalSnapshot(snapshot);
      this.terminalLaunchObserved(channel, snapshot);
      this.deliverTerminalEvents(channel, events);
    } else if (snapshot !== null) {
      this.flushTerminalEnd(channel);
    }
    if (channel.referenceBytes === null)
      this.applyStdinFacts(channel, message['stdin']);
    return null;
  }

  private deliverTerminalEvents(
    channel: OperationChannel,
    events: readonly TerminalEvent[],
  ): void {
    const terminal = channel.terminalMode as TerminalChannel;
    for (const event of events) {
      switch (event.kind) {
        case 'deadline':
          terminal.onDeadline(event.atNativeMs);
          break;
        case 'failure':
          terminal.onFailure(event.error);
          break;
        case 'exit':
          channel.exitMerged = true;
          terminal.onExit(event.fact);
          break;
        case 'input-progress':
          terminal.onInputProgress({
            acceptedBytes: event.acceptedBytes,
            writtenBytes: event.writtenBytes,
            discardedBytes: event.discardedBytes,
          });
          break;
        case 'end':
          this.terminalObservedEnd(channel, event.fact);
          break;
        default:
          break;
      }
    }
  }

  /** The initial terminal record: one full snapshot plus the outer cleanup. */
  private applyTerminalRecord(
    channel: OperationChannel,
    record: Record<string, unknown>,
  ): OperationError | null {
    const terminal = channel.terminalMode as TerminalChannel;
    const normalized = normalizeTerminalExchange(
      record,
      this.workerCleanupScope,
    );
    if (normalized === null)
      return error(
        'PROTOCOL_VIOLATION',
        'running',
        'the terminal record is not an exact terminal reply',
      );
    if (normalized.snapshot === null || normalized.cleanup === null)
      return error(
        'PROTOCOL_VIOLATION',
        'running',
        'the terminal record lacks its snapshot or cleanup',
      );
    if (normalized.nestedSnapshot !== null)
      return error(
        'PROTOCOL_VIOLATION',
        'running',
        'the terminal record carried a second snapshot location',
      );
    const parsed = parseTerminalSnapshot(
      normalized.snapshot,
      this.terminalContext(channel),
    );
    if (!parsed.ok) return parsed.error;
    const snapshot = parsed.value;
    const cause = record['cause'];
    if (
      cause !== 'exited' &&
      cause !== 'cancelled' &&
      cause !== 'deadline' &&
      cause !== 'failed' &&
      cause !== 'lost'
    )
      return error(
        'PROTOCOL_VIOLATION',
        'running',
        'the terminal record has an invalid cause',
      );
    if (snapshot.decision === null || snapshot.decision.cause !== cause)
      return error(
        'PROTOCOL_VIOLATION',
        'running',
        'the terminal record cause disagrees with its snapshot decision',
      );
    if (
      cause === 'failed' &&
      !sameTerminalValue(normalized.value['error'], snapshot.decision.error)
    )
      return error(
        'PROTOCOL_VIOLATION',
        'running',
        'the terminal record error disagrees with its decision',
      );
    if (!sameTerminalCleanup(snapshot.cleanup, normalized.cleanup))
      return error(
        'PROTOCOL_VIOLATION',
        'running',
        'the terminal record cleanup disagrees with its snapshot',
      );
    const conflict = this.terminalSnapshotConflict(channel, snapshot);
    if (conflict !== null) return conflict;
    const accepted = terminal.ledger.accept(snapshot);
    if (!accepted.ok) return accepted.error;
    channel.terminal = true;
    const currentCleanup =
      terminal.ledger.snapshot()?.cleanup ?? normalized.cleanup;
    this.observeTerminalCleanup(
      channel,
      currentCleanup,
      parseEscalation(record['escalation']),
    );
    if (accepted.changed) {
      terminal.onTerminalSnapshot(snapshot);
      this.terminalLaunchObserved(channel, snapshot);
      this.deliverTerminalEvents(channel, accepted.events);
    }
    channel.onCleanup(channel.cleanup);
    return null;
  }

  private applyConsumerCleanupSnapshot(
    channel: OperationChannel,
    message: Record<string, unknown>,
  ): OperationError | null {
    const pipeline = channel.pipeline;
    if (pipeline === null) return null;
    const context = {
      operationId: channel.operationId,
      stageCount: pipeline.config.stages.length,
    };
    if (!exactConsumerCleanup(message['cleanup']))
      return pipelineProtocolError(
        'PROTOCOL_VIOLATION',
        'the cleanup answer is not an exact fact',
      );
    const cleanup = message['cleanup'];
    const nested =
      isRecordValue(cleanup) && cleanup['consumer'] !== null
        ? cleanup['consumer']
        : undefined;
    const top = message['consumer'];
    if (
      message['found'] === false &&
      (nested !== undefined || (top !== undefined && top !== null))
    )
      return pipelineProtocolError(
        'PROTOCOL_VIOLATION',
        'a not-found cleanup answer carried a consumer snapshot',
      );
    const readCandidate = (
      candidate: unknown,
      label: string,
    ):
      | { readonly ok: true; readonly value: PipelineConsumerSnapshot | null }
      | { readonly ok: false; readonly error: OperationError } => {
      if (candidate === undefined || candidate === null)
        return { ok: true, value: null };
      const normalized = consumerSnapshotWithoutRawErrors(candidate);
      if (normalized === null)
        return {
          ok: false,
          error: pipelineProtocolError(
            'PROTOCOL_VIOLATION',
            `the ${label} consumer snapshot carried an unmappable native error`,
          ),
        };
      const parsed = parsePipelineConsumerSnapshot(normalized, context);
      return parsed.ok
        ? { ok: true, value: parsed.value }
        : { ok: false, error: parsed.error };
    };
    const nestedResult = readCandidate(nested, 'nested');
    if (!nestedResult.ok) return nestedResult.error;
    const topResult = readCandidate(top, 'top-level');
    if (!topResult.ok) return topResult.error;
    const nestedSnapshot = nestedResult.value;
    const topSnapshot = topResult.value;
    if (
      nestedSnapshot !== null &&
      topSnapshot !== null &&
      !sameConsumerSnapshot(nestedSnapshot, topSnapshot)
    )
      return pipelineProtocolError(
        'PROTOCOL_VIOLATION',
        'the cleanup answer carries two different consumer snapshots',
      );
    const observation = nestedSnapshot ?? topSnapshot;

    const temporary = new PipelineConsumerLedger(context);
    const retained = pipeline.consumerLedger;
    if (retained !== null) {
      const seeded = temporary.replay(retained.snapshot());
      if (!seeded.ok) return seeded.error;
    }
    if (observation !== null) {
      const merged = temporary.replay(observation);
      if (!merged.ok) return merged.error;
    }
    const next = temporary.snapshot();
    const built = this.consumerDeliveryPlan(
      pipeline,
      next,
      pipeline.stageExits,
      pipeline.launchComplete,
    );
    if (!built.ok) return built.error;

    pipeline.consumerLedger = temporary;
    channel.cleanup = this.withByteCleanup(
      channel,
      mapCleanupFacts(
        message['cleanup'],
        channel.operationId,
        this.workerCleanupScope,
      ),
    );
    if (channel.referenceBytes === null)
      this.applyStdinFacts(channel, message['stdin']);
    this.deliverEligibleConsumerFacts(channel);
    return null;
  }

  private rejectCleanupWaiter(
    message: Record<string, unknown>,
    failure: OperationError,
  ): void {
    if (typeof message['requestId'] === 'string') {
      const waiter = this.releaseWaiters.get(message['requestId']);
      if (waiter !== undefined) {
        this.releaseWaiters.delete(message['requestId']);
        clearTimeout(waiter.timer);
        waiter.reject(failure);
        return;
      }
    }
    const operationId = String(message['operationId'] ?? '');
    const waiter = this.queryWaiters.get(operationId);
    if (waiter !== undefined) {
      this.queryWaiters.delete(operationId);
      clearTimeout(waiter.timer);
      waiter.reject(failure);
    }
  }

  private withByteCleanup(
    channel: OperationChannel,
    facts: CleanupFacts,
  ): CleanupFacts {
    if (channel.referenceBytes !== null && !channel.referenceBytes.settled)
      return this.withConsumerCleanup(channel, {
        scope: facts.scope,
        complete: false,
        certainty: 'uncertain',
        pending: [...new Set([...facts.pending, channel.operationId])],
        ...(facts.descendants === undefined
          ? {}
          : { descendants: facts.descendants }),
      });
    return this.withConsumerCleanup(channel, facts);
  }

  /**
   * A consumer operation is never reported complete while relay proof, a
   * selective stop revision or a required raw root fact is still unobserved.
   * Independently proved teardown of the exact owned worker is a different
   * proof: it permits release without inventing any consumer fact.
   */
  private withConsumerCleanup(
    channel: OperationChannel,
    facts: CleanupFacts,
    exactTeardown = this.ownerProof !== null,
  ): CleanupFacts {
    const pipeline = channel.pipeline;
    if (
      pipeline === null ||
      pipeline.completion !== 'consumer' ||
      !facts.complete ||
      exactTeardown ||
      !this.consumerProofPending(pipeline)
    )
      return facts;
    return {
      scope: facts.scope,
      complete: false,
      certainty: 'uncertain',
      pending: [...new Set([...facts.pending, channel.operationId])],
      ...(facts.descendants === undefined
        ? {}
        : { descendants: facts.descendants }),
    };
  }

  /**
   * A proved outer teardown answers for the worker scope, which cannot name the
   * operation's own termination leaf. Report the leaves that proof establishes
   * with the termination the operation already recorded, so a proved cleanup
   * never leaves an earlier pending leaf standing beside a completion. The
   * cancellation escalation is a fact of its own: a teardown answer that does
   * not repeat it keeps the one the release answer already stated.
   */
  private provedCleanupLeaves(
    channel: OperationChannel | undefined,
    facts: CleanupFacts,
  ): CleanupFacts {
    const escalation = facts.escalation ?? channel?.cleanup.escalation;
    const withEscalation =
      escalation === undefined ? facts : { ...facts, escalation };
    if (
      !withEscalation.complete ||
      withEscalation.certainty !== 'proved' ||
      withEscalation.predicates !== undefined
    )
      return withEscalation;
    const termination = channel?.cleanup.predicates?.termination;
    if (termination === undefined) return withEscalation;
    return {
      ...withEscalation,
      predicates: {
        termination,
        ownedScope: 'empty',
        pendingIo: 'none',
        finalization: 'complete',
      },
    };
  }

  private consumerProofPending(pipeline: PipelineChannel): boolean {
    const snapshot = pipeline.consumerLedger?.snapshot();
    if (snapshot === undefined || snapshot === null) return true;
    const stageCount = pipeline.config.stages.length;
    if (snapshot.settlements.length < stageCount - 1) return true;
    // Every committed target owes its exact latest stop observation; a stop that
    // never arrived is not the same as a refused or failed one.
    for (const decision of snapshot.retirements)
      for (const target of decision.targets) {
        if (!pipeline.stageExits.has(target.stageIndex)) return true;
        const stop = snapshot.stops.find(
          (candidate) =>
            candidate.decisionSequence === decision.sequence &&
            candidate.stageIndex === target.stageIndex,
        );
        if (stop === undefined || stop.status === 'requested') return true;
      }
    return false;
  }

  async release(claim: LaunchClaim): Promise<CleanupFacts> {
    const state = this.claims.get(claim.operationId);
    if (state === undefined) {
      // Idempotence is bound to the exact claim object that finished; any other
      // object is a foreign claim and is refused, never reported proved.
      if (this.unprovedRetirements.has(claim)) {
        return {
          scope: this.workerCleanupScope,
          complete: false,
          certainty: 'uncertain',
          pending: [PROCESS_GROUP_DESCENDANTS],
        };
      }
      if (this.completedClaims.has(claim)) {
        return {
          scope: this.workerCleanupScope,
          complete: true,
          certainty: 'proved',
          pending: [],
        };
      }
      throw error(
        'OPERATION_NOT_OWNED',
        'cleanup',
        'the claim is not registered by this backend',
      );
    }
    if (state !== claim) {
      throw error(
        'OPERATION_NOT_OWNED',
        'cleanup',
        'the claim is not the one this backend registered',
      );
    }
    const owned = state;
    this.teardownRequested = true;

    // A start already in flight may still create a native owner, so it must be
    // settled before any "no owner" conclusion.
    if (owned.stage === 'claimed' && this.startPromise !== null) {
      try {
        await this.startPromise;
      } catch {
        // A rejected start is not proof that no owner exists: a failed start
        // records its claim token and closeWorker retains it until proved.
      }
    }
    // An outstanding spawn may still create an operation.
    if (owned.spawnInFlight) {
      const drainDeadline = this.nativeNow() + CONTROL_TIMEOUT_MS;
      while (owned.spawnInFlight && this.nativeNow() < drainDeadline) {
        await new Promise((resolve) => setTimeout(resolve, 2));
      }
      if (owned.spawnInFlight) {
        return {
          scope: this.workerCleanupScope,
          complete: false,
          certainty: 'uncertain',
          pending: [claim.operationId],
        };
      }
    }

    if (owned.stage === 'claimed' || owned.stage === 'allocated') {
      // No operation exists natively. A reservation, if any, cannot be
      // discarded by command; one claim per backend means the owned outer
      // teardown is authoritative for both.
      const provisional = this.operations.get(claim.operationId);
      if (provisional !== undefined) {
        if (!(await this.settleOutput(provisional)))
          return {
            scope: this.workerCleanupScope,
            complete: false,
            certainty: 'uncertain',
            pending: [claim.operationId],
          };
        this.operations.delete(claim.operationId);
        owned.channel = null;
      }
      const outcome = await this.closeOwner(claim, owned);
      const gated =
        provisional === undefined
          ? outcome
          : this.withConsumerCleanup(
              provisional,
              outcome,
              outcome.complete && outcome.certainty === 'proved',
            );
      if (gated.complete && gated.certainty === 'proved')
        this.reservations.delete(claim.operationId);
      return this.provedCleanupLeaves(provisional, gated);
    }

    // A live or already-released operation. A retry at stage 'released' still
    // owns borrowed callbacks, so it settles them before closing the owner.
    const channel = this.operations.get(claim.operationId);
    const consumer =
      channel !== undefined &&
      channel.pipeline !== null &&
      channel.pipeline.completion === 'consumer';
    const terminal = channel !== undefined && channel.terminalMode !== null;
    let releaseMissing = false;
    if (owned.stage === 'started' && channel !== undefined)
      await this.awaitProducerEnds(channel);
    let holdBudgetExhausted = false;
    if (owned.stage === 'started' && this.control !== null) {
      // The owned release request is always issued, even while consumer proof
      // is incomplete: the final snapshot travels on its answer, so a missing
      // host observation can never deadlock the native lifecycle.
      const release = await this.requestOperationRelease(claim);
      const { facts, missing } = release;
      holdBudgetExhausted = release.holdBudgetExhausted;
      releaseMissing = missing;
      if (facts.complete && facts.certainty === 'proved') {
        owned.stage = 'released';
      }
      // The terminal consumer committed its validated outer/snapshot cleanup
      // from the same answer; do not replace it with the mapped summary.
      if (channel !== undefined && channel.terminalMode === null) {
        channel.cleanup = this.withByteCleanup(channel, facts);
      }
    } else if (owned.stage === 'started' && !consumer && !terminal) {
      // A byte operation without a transport keeps its legacy release claim.
      // A consumer or terminal channel does not: only a proved answer or exact
      // teardown may reclaim it.
      owned.stage = 'released';
    }
    if (
      channel !== undefined &&
      terminal &&
      this.cancelGrace.has(claim.operationId) &&
      owned.stage !== 'released' &&
      !releaseMissing &&
      this.control !== null &&
      !this.control.failedNow &&
      (channel.cleanup.escalation?.forcedAtNativeMs ?? 0) === 0
    ) {
      // The worker's grace starts when it receives the cancel. Keep the
      // channel open for its force or graceful settle even after host grace.
      // Job settlement is proved Job emptiness, not the console leader exit
      // alone (a live Job child must still reach the worker force). The bounded
      // mute-channel fallback is a Windows Job repair only; process-group keeps
      // the unbounded merged-root-exit hold from 83763764. Force comes only
      // from the worker's own escalation — never a host stamp.
      if (this.workerCleanupScope === 'job') {
        if (!this.cancelGracefullySettled(channel)) {
          const sentAt = this.cancelGrace.get(claim.operationId);
          const boundReached =
            holdBudgetExhausted ||
            (sentAt !== undefined &&
              this.nativeNow() - sentAt >= CONTROL_TIMEOUT_MS);
          if (!boundReached) {
            return {
              ...channel.cleanup,
              complete: false,
              certainty: 'uncertain',
              pending: [claim.operationId],
            };
          }
          // Fallback is due: fall through to exact-owner teardown. Job
          // emptiness proof is cleanup proof, not a force stamp.
        }
      } else if (!channel.exitMerged) {
        return {
          ...channel.cleanup,
          complete: false,
          certainty: 'uncertain',
          pending: [claim.operationId],
        };
      }
    }
    if (channel !== undefined) {
      // Keep the operation channel, its borrowed batches and its callbacks
      // reachable until they settle, then report an explicit interrupted end at
      // the acknowledged offset. When a callback is still blocked, the release
      // is not proved and the exact channel, claim and buffers are retained.
      const settled = await this.settleOutput(channel);
      if (!settled) {
        channel.cleanup = {
          ...channel.cleanup,
          scope: this.workerCleanupScope,
          complete: false,
          certainty: 'uncertain',
          pending: [claim.operationId],
        };
        return { ...channel.cleanup };
      }
    }
    if (
      channel !== undefined &&
      !consumer &&
      !terminal &&
      !(releaseMissing && this.workerCleanupScope !== 'job') &&
      owned.stage !== 'released' &&
      this.control !== null &&
      !this.control.failedNow
    ) {
      // A strict byte or pipeline operation is still owned until its exact
      // release answer proves the native operation gone, but only while that
      // worker connection can carry the retry. Deleting a live channel here
      // would leave only worker teardown as a retry path, while the worker can
      // keep the live operation that made the release incomplete. A failed
      // connection cannot carry another release; exact worker teardown is then
      // the only ownership proof still available.
      channel.cleanup = {
        ...channel.cleanup,
        complete: false,
        certainty: 'uncertain',
        pending: [claim.operationId],
      };
      return { ...channel.cleanup };
    }
    if (
      (consumer || terminal) &&
      channel !== undefined &&
      this.ownerProof === null &&
      (owned.stage !== 'released' ||
        (consumer && channel.pipeline !== null
          ? this.consumerProofPending(channel.pipeline)
          : channel.terminalMode !== null && !channel.cleanup.complete))
    ) {
      // Either a required policy fact is missing or the native operation was
      // never proved gone. Both are settled by an exact proof, never by the
      // claim's stage or by a null worker token: a started channel reached
      // native dispatch, so absence of a token is not absence of an owner.
      // Teardown never fabricates policy success, a raw exit, a final exit or a
      // terminal cause.
      if (this.workerToken === null) {
        return {
          ...channel.cleanup,
          scope: this.workerCleanupScope,
          complete: false,
          certainty: 'uncertain',
          pending: [claim.operationId],
        };
      }
      this.operations.delete(claim.operationId);
      owned.channel = null;
      const outcome = await this.closeOwner(claim, owned);
      const teardownProved = outcome.complete && outcome.certainty === 'proved';
      if (!teardownProved) {
        // Keep the exact channel reachable for the next bounded retry.
        this.operations.set(claim.operationId, channel);
        owned.channel = channel;
        return this.provedCleanupLeaves(channel, {
          scope: this.workerCleanupScope,
          complete: false,
          certainty: 'uncertain',
          pending: [claim.operationId],
        });
      }
      this.cancelGrace.delete(claim.operationId);
      const proved =
        channel.terminalMode !== null
          ? outcome
          : this.withConsumerCleanup(channel, outcome, true);
      if (proved.complete && proved.certainty === 'proved')
        this.reservations.delete(claim.operationId);
      return this.provedCleanupLeaves(channel, proved);
    }
    // A missing Unix operation cannot answer another release. The exact
    // worker teardown still has to prove its owned scope empty.
    this.operations.delete(claim.operationId);
    owned.channel = null;
    const outcome = await this.closeOwner(claim, owned);
    const gated =
      channel === undefined
        ? outcome
        : this.withConsumerCleanup(
            channel,
            outcome,
            outcome.complete && outcome.certainty === 'proved',
          );
    if (gated.complete && gated.certainty === 'proved')
      this.reservations.delete(claim.operationId);
    return this.provedCleanupLeaves(channel, gated);
  }

  /**
   * Stop intake, then wait (bounded) for every queued and executing broker
   * callback to settle. Reports false when a callback is still blocked, so the
   * caller keeps the channel instead of closing a buffer a callback still owns.
   * Only a settled channel reports an interrupted end, at its acknowledged
   * prefix; no tail size is invented.
   */
  /**
   * A byte operation whose process exited keeps its output intake until each
   * direction has its producer end or the worker's terminal record arrives.
   *
   * A nonzero exit latches the terminal at once, so release can reach the
   * worker while its output reader still waits for this broker's acceptance of
   * the last DATA frame. The worker's release stops that reader, so the EOF it
   * was about to send would be lost and the output cut at the acknowledged
   * prefix. The worker queues every producer end ahead of its terminal record
   * on the ordered control connection and bounds its own wait for output (a
   * descendant still holding a pipe yields a record without output
   * completion), so the wait ends on a fact. The bound only guards against a
   * worker that never answers. A cancelled or deadline-terminated process
   * has no clean end to preserve: its release interrupts output at once.
   */
  private async awaitProducerEnds(channel: OperationChannel): Promise<void> {
    if (
      !channel.exitMerged ||
      !this.naturalExits.has(channel) ||
      channel.terminalMode !== null ||
      channel.pipeline !== null ||
      channel.referenceBytes !== null
    )
      return;
    const deadline = this.nativeNow() + CONTROL_TIMEOUT_MS;
    while (
      !(channel.ended.stdout && channel.ended.stderr) &&
      !channel.terminal &&
      this.naturalExits.has(channel) &&
      this.control !== null &&
      this.operations.get(channel.operationId) === channel &&
      this.nativeNow() < deadline
    )
      await new Promise((resolve) => setTimeout(resolve, 2));
  }

  private async settleOutput(channel: OperationChannel): Promise<boolean> {
    if (channel.terminalMode !== null) {
      const terminal = channel.terminalMode;
      channel.intakeStopped = true;
      terminal.settleLaunchBarrier();
      const deadline = this.nativeNow() + OUTPUT_SETTLE_MS;
      while (terminal.pendingCallbacks > 0 && this.nativeNow() < deadline)
        await new Promise((resolve) => setTimeout(resolve, 2));
      if (terminal.pendingCallbacks > 0) return false;
      this.flushTerminalEnd(channel);
      for (const event of interruptedOutput(
        terminal.fence,
        terminal.outputEnd !== null,
      )) {
        if (event.kind === 'failure') terminal.onFailure(event.error);
        else if (event.kind === 'eof')
          this.terminalEnd(channel, {
            kind: 'eof',
            finalOffset: event.finalOffset,
          });
        else
          this.terminalEnd(channel, {
            kind: 'forced-close',
            observedOffset: event.observedOffset,
            cause: event.cause,
          });
      }
      return true;
    }
    if (channel.pipeline !== null) {
      const pipeline = channel.pipeline;
      for (const reader of pipeline.readers.values())
        reader.intakeStopped = true;
      const deadline = this.nativeNow() + OUTPUT_SETTLE_MS;
      const pending = () => {
        let total = 0;
        for (const reader of pipeline.readers.values())
          total += reader.pendingCallbacks;
        return total;
      };
      while (pending() > 0 && this.nativeNow() < deadline) {
        await new Promise((resolve) => setTimeout(resolve, 2));
      }
      if (pending() > 0) return false;
      for (const reader of pipeline.readers.values()) {
        this.dispatchPipelineFence(
          channel,
          reader,
          interruptedOutput(reader.fence, reader.ended),
        );
      }
      return true;
    }
    channel.intakeStopped = true;
    const deadline = this.nativeNow() + OUTPUT_SETTLE_MS;
    if (channel.referenceBytes !== null)
      return channel.referenceBytes.release(deadline);
    while (channel.pendingCallbacks > 0 && this.nativeNow() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 2));
    }
    if (channel.pendingCallbacks > 0) {
      return false;
    }
    for (const direction of ['stdout', 'stderr'] as const) {
      this.dispatchFenceEvents(
        channel,
        direction,
        interruptedOutput(channel.fences[direction], channel.ended[direction]),
      );
    }
    return true;
  }

  /** Ask the worker to release one operation; returns the facts it proved. */
  private async requestOperationRelease(claim: LaunchClaim): Promise<{
    facts: CleanupFacts;
    missing: boolean;
    holdBudgetExhausted: boolean;
  }> {
    const requestId = `release-${this.nextRequest++}`;
    let response: Record<string, unknown> | null = null;
    let unspoken: string | null = requestId;
    const sentAt = this.cancelGrace.get(claim.operationId);
    const channelForBudget = this.operations.get(claim.operationId);
    // Absolute monotonic deadline from cancel send applies only to job-scoped
    // terminal releases (the bounded mute-channel fallback). Other claims —
    // including Windows strict pipelines — keep the ordinary release wait so a
    // late RELEASE is still sent. One remaining-budget sample: never re-read
    // nativeNow to clamp a spent budget into a fresh 1 ms wait.
    const now = this.nativeNow();
    const remaining =
      this.workerCleanupScope === 'job' &&
      channelForBudget != null &&
      channelForBudget.terminalMode != null &&
      sentAt !== undefined
        ? sentAt + CONTROL_TIMEOUT_MS - now
        : null;
    let holdBudgetExhausted = remaining !== null && remaining <= 0;
    if (holdBudgetExhausted) {
      return {
        facts: {
          scope: this.workerCleanupScope,
          complete: false,
          certainty: 'uncertain',
          pending: [claim.operationId],
        },
        missing: false,
        holdBudgetExhausted: true,
      };
    }
    const waitMs =
      remaining === null ? CONTROL_TIMEOUT_MS : Math.max(1, remaining);
    const budgetWait = remaining !== null;
    try {
      const waiter = this.waitForRelease(
        requestId,
        waitMs,
        budgetWait ? 'release wait exceeded the cancel hold budget' : undefined,
      );
      this.controlConnection().write(
        FRAME_TYPE.STATUS,
        'out',
        0,
        0,
        Buffer.from(
          JSON.stringify({
            v: 1,
            epoch: this.epoch,
            kind: 'release',
            requestId,
            operationId: claim.operationId,
          }),
        ),
      );
      response = await waiter;
      unspoken = null;
    } catch (reason) {
      response = null;
      const message =
        reason !== null &&
        typeof reason === 'object' &&
        'message' in reason &&
        typeof (reason as { message: unknown }).message === 'string'
          ? (reason as { message: string }).message
          : '';
      // Only a capped-budget timer expiry exhausts the hold; other failures
      // (request never reached the wire, connection loss) do not.
      if (message === 'release wait exceeded the cancel hold budget') {
        holdBudgetExhausted = true;
      }
    } finally {
      if (unspoken !== null) {
        // The request never reached the wire; do not leave its waiter behind.
        this.cancelCleanupWaiter(this.releaseWaiters, unspoken);
      }
    }
    if (
      response === null ||
      response['found'] === false ||
      (response['operationId'] !== undefined &&
        response['operationId'] !== claim.operationId)
    ) {
      return {
        facts: {
          scope: this.workerCleanupScope,
          complete: false,
          certainty: 'uncertain',
          pending: [claim.operationId],
        },
        missing:
          response?.['found'] === false &&
          response['operationId'] === claim.operationId,
        holdBudgetExhausted,
      };
    }
    const channel = this.operations.get(claim.operationId);
    if (channel !== undefined && channel.referenceBytes === null) {
      // The release stops intake and reports the exact discarded input; that is
      // the same fact the terminal record carries when it wins the race.
      this.applyStdinFacts(channel, response['stdin']);
    }
    const facts = mapCleanupFacts(
      response['cleanup'],
      claim.operationId,
      this.workerCleanupScope,
    );
    const escalation = parseEscalation(response['escalation']);
    return {
      facts: escalation === null ? facts : { ...facts, escalation },
      missing: false,
      holdBudgetExhausted: false,
    };
  }

  /**
   * Close the exact native owner and prove it gone. Only a proved outer
   * snapshot completes the claim, and only the exact claim object is remembered
   * for idempotent repeats.
   */
  private async closeOwner(
    claim: LaunchClaim,
    owned: ClaimState,
  ): Promise<CleanupFacts> {
    const retired = await this.retireWorkerIfIdle();
    const proved =
      retired !== null && retired.complete && retired.certainty === 'proved';
    // An unproved retirement is remembered precisely so a later release cannot
    // mistake its absence for a proof: those descendants were never proved gone.
    const unprovedRetirement =
      this.workerCleanupScope === 'process-group' &&
      this.retiredOwnerIncarnation !== null &&
      !this.retiredOwnerProved;
    // A null retirement with no recorded token and no unproved retirement means
    // this backend owns no native entry at all: a proof by absence.
    const nothingOwned =
      retired === null && this.workerToken === null && !unprovedRetirement;
    if (!proved && !nothingOwned) {
      if (unprovedRetirement) {
        this.unprovedRetirements.add(claim);
        this.claims.delete(claim.operationId);
        this.cancelGrace.delete(claim.operationId);
      }
      if (retired !== null) return retired;
      return {
        scope: this.workerCleanupScope,
        complete: false,
        certainty: 'uncertain',
        pending: unprovedRetirement
          ? [PROCESS_GROUP_DESCENDANTS]
          : [this.workerIncarnation ?? claim.operationId],
      };
    }
    this.completedClaims.add(claim);
    owned.stage = 'closed';
    this.claims.delete(claim.operationId);
    this.cancelGrace.delete(claim.operationId);
    return {
      scope: this.workerCleanupScope,
      complete: true,
      certainty: 'proved',
      pending: [],
    };
  }

  /** True while a cancel's declared grace has not elapsed or been reported. */
  private gracePending(): boolean {
    const now = this.nativeNow();
    // Timestamps are reclaimed when the claim closes, not on host-grace expiry.
    for (const sentAt of this.cancelGrace.values()) {
      if (now - sentAt < CANCEL_GRACE_NATIVE_MS) return true;
    }
    return false;
  }

  /**
   * Graceful cancel settlement for the keep-channel hold. Job scope needs
   * proved Job emptiness; process-group still uses the merged root exit.
   */
  private cancelGracefullySettled(channel: OperationChannel): boolean {
    if (this.workerCleanupScope === 'job') {
      return (
        channel.cleanup.complete &&
        channel.cleanup.certainty === 'proved' &&
        channel.cleanup.predicates?.ownedScope === 'empty'
      );
    }
    return channel.exitMerged;
  }

  private async retireWorkerIfIdle(): Promise<CleanupFacts | null> {
    // Only a live operation or a competing release owns work here. Generic
    // control waiters do not: closing the connections answers them with an
    // error, which is a real outcome, not a lost fact.
    if (
      this.starting ||
      this.operations.size > 0 ||
      this.releaseWaiters.size > 0 ||
      // A request already on the wire owns an answer. Retiring underneath it
      // turns its own outcome into a teardown error, which is what makes a
      // repeated close disagree with the first one.
      this.pending.size > 0 ||
      // A cancel inside its declared grace is still the worker's to run and
      // report: retiring first would kill the tree and leave forcedAt null.
      this.gracePending() ||
      this.endpointBindings.size > 0 ||
      (this.pipeAdapter?.size ?? 0) > 0 ||
      this.pipeAdapter?.opening
    ) {
      return null;
    }
    if (this.closing !== null) {
      return this.closing;
    }
    const token = this.workerToken;
    if (token === null) {
      return null;
    }
    const closing = this.closeWorker(token);
    this.closing = closing;
    try {
      return await closing;
    } finally {
      if (this.closing === closing) {
        this.closing = null;
      }
    }
  }

  private async closeWorker(
    token: string,
    deadlineNativeMs?: number,
  ): Promise<CleanupFacts> {
    this.teardownRequested = true;
    const bootstrap = this.bootstrap;
    const pending = [this.workerIncarnation ?? 'native-worker'];
    if (bootstrap === null) {
      return {
        scope: this.workerCleanupScope,
        complete: false,
        certainty: 'uncertain',
        pending,
      };
    }
    if (this.ownerToken !== token) {
      // The watch must already exist from before start; a token without one is
      // watched now, and a proof that was already pruned stays unknown.
      this.watchOwner(token);
    }
    this.intentionalClose = true;
    this.control?.close();
    this.data?.close();
    this.control = null;
    this.data = null;
    const deadline = Math.min(
      deadlineNativeMs ?? Infinity,
      this.nativeNow() + CONTROL_TIMEOUT_MS,
    );
    let observed: OwnershipSnapshot | null = null;
    try {
      if (this.ownerProof === null) {
        // A settled (proved, unproved or rejected) close is not retained: a
        // Phase::Closing owner needs a later close call to start its
        // reconciliation. Only a still-pending promise is kept.
        if (this.pendingClose === null) {
          try {
            this.pendingClose = bootstrap.close(token);
          } catch {
            this.pendingClose = null;
          }
        }
        const closing = this.pendingClose;
        if (closing !== null) {
          // Native cleanup runs outside libuv and its notification TSFN is
          // intentionally unreferenced while idle. Keep this bounded observer
          // alive until the promise or deadline settles, then remove it. An
          // unref'd timer can otherwise exit Node in the middle of dispose().
          let timer: NodeJS.Timeout | undefined;
          const outcome = await Promise.race([
            closing.then(
              (value) => ({ value, timedOut: false as const }),
              () => ({ value: null, timedOut: false as const }),
            ),
            new Promise<{ value: null; timedOut: true }>((resolve) => {
              timer = setTimeout(
                () => resolve({ value: null, timedOut: true }),
                Math.max(1, deadline - this.nativeNow()),
              );
            }),
          ]).finally(() => clearTimeout(timer));
          if (!outcome.timedOut) {
            this.pendingClose = null;
            observed = outcome.value;
            if (provedOuterCleanup(outcome.value)) {
              this.ownerProof = outcome.value;
            }
          }
        }
        // A null snapshot, a missing pid and zero stats are never proof. The
        // per-token subscription carries the late proved snapshot; polling only
        // confirms one. A reaped process-group worker needs no further poll: its
        // descendants cannot become provable by waiting.
        while (
          this.ownerProof === null &&
          !this.processGroupRetirable(observed) &&
          this.nativeNow() < deadline
        ) {
          const next = bootstrap.snapshot(token);
          if (provedOuterCleanup(next)) {
            this.ownerProof = next;
            break;
          }
          if (next !== null) observed = next;
          if (this.processGroupRetirable(observed)) break;
          await new Promise((resolve) => setTimeout(resolve, 20));
        }
      }
    } catch {
      // Keep the watch and any pending close for the retry.
    } finally {
      this.intentionalClose = false;
    }
    if (this.ownerProof === null) {
      if (this.processGroupRetirable(observed)) {
        // The worker itself is gone but its process group's descendants are not
        // provable. Retire the exact owner so a restart can proceed, and claim
        // nothing: the facts stay uncertain with the unprovable part named.
        this.retiredOwnerProved = false;
        this.retiredOwnerIncarnation = this.workerIncarnation;
        this.clearOwnerWatch();
        this.workerToken = null;
        this.workerIncarnation = null;
        this.epoch = 0;
        this.startPromise = null;
        this.reservations.clear();
        this.pipeAdapter?.workerRetired();
        return {
          scope: this.workerCleanupScope,
          complete: false,
          certainty: 'uncertain',
          pending: [PROCESS_GROUP_DESCENDANTS],
        };
      }
      // Keep the token, epoch, incarnation, subscription and pending close so a
      // later release retries the same exact owner.
      return {
        scope: this.workerCleanupScope,
        complete: false,
        certainty: 'uncertain',
        pending,
      };
    }
    this.retiredOwnerProved = true;
    this.retiredOwnerIncarnation = this.workerIncarnation;
    this.clearOwnerWatch();
    this.workerToken = null;
    this.workerIncarnation = null;
    this.epoch = 0;
    this.startPromise = null;
    this.reservations.clear();
    this.pipeAdapter?.workerRetired();
    return {
      scope: this.workerCleanupScope,
      complete: true,
      certainty: 'proved',
      pending: [],
    };
  }

  /**
   * Whether an unprovable process-group worker may be retired: the scope can
   * never prove its descendants gone, and the worker process itself is reaped.
   */
  private processGroupRetirable(snapshot: OwnershipSnapshot | null): boolean {
    return (
      this.workerCleanupScope === 'process-group' &&
      workerProcessReaped(snapshot)
    );
  }

  /**
   * Watch one exact native token from before start until its proof is consumed.
   * The listener is installed first so a proof produced by start, revoke or the
   * monitor thread is captured even if the entry becomes prunable immediately.
   */
  private watchOwner(token: string): void {
    if (this.ownerToken === token && this.ownerSubscription !== null) {
      return;
    }
    this.clearOwnerWatch();
    this.ownerToken = token;
    const bootstrap = this.bootstrap;
    if (bootstrap === null) {
      return;
    }
    try {
      this.ownerSubscription = bootstrap.subscribe((changed, snapshot) => {
        if (changed === this.ownerToken && provedOuterCleanup(snapshot)) {
          this.ownerProof = snapshot;
        }
      });
    } catch {
      // A listener that cannot be installed must not discard the claim: the
      // token stays recorded and closeWorker still reconciles it (bounded, and
      // without a listener the native side reports its current snapshot).
      this.ownerSubscription = null;
    }
  }

  private clearOwnerWatch(): void {
    this.ownerSubscription?.();
    this.ownerSubscription = null;
    this.ownerToken = null;
    this.ownerProof = null;
    this.pendingClose = null;
  }

  private waitForRelease(
    requestId: string,
    timeoutMs: number = CONTROL_TIMEOUT_MS,
    timeoutMessage?: string,
  ): Promise<Record<string, unknown>> {
    return this.waitForCleanupReply(
      this.releaseWaiters,
      requestId,
      'the worker connection closed before the release answer',
      timeoutMs,
      timeoutMessage,
    );
  }

  private waitForQuery(operationId: string): Promise<Record<string, unknown>> {
    return this.waitForCleanupReply(
      this.queryWaiters,
      operationId,
      'worker did not answer cleanup',
    );
  }

  private waitForCleanupReply(
    waiters: Map<string, PendingCleanup>,
    key: string,
    rejectMessage: string,
    timeoutMs: number = CONTROL_TIMEOUT_MS,
    timeoutMessage: string = rejectMessage,
  ): Promise<Record<string, unknown>> {
    const existing = waiters.get(key);
    if (existing !== undefined) {
      return existing.promise;
    }
    let resolveWaiter: (value: Record<string, unknown>) => void = () =>
      undefined;
    let rejectWaiter: (reason: OperationError) => void = () => undefined;
    const promise = new Promise<Record<string, unknown>>((resolve, reject) => {
      resolveWaiter = resolve;
      rejectWaiter = reject;
    });
    // Rejections are surfaced through the returned promise; do not leave an
    // unhandled rejection when two callers share it.
    promise.catch(() => undefined);
    const timer = setTimeout(() => {
      waiters.delete(key);
      rejectWaiter(error('NATIVE_ERROR', 'cleanup', timeoutMessage));
    }, timeoutMs);
    waiters.set(key, {
      promise,
      resolve: resolveWaiter,
      reject: rejectWaiter,
      timer,
    });
    return promise;
  }

  private cancelCleanupWaiter(
    waiters: Map<string, PendingCleanup>,
    key: string,
  ): void {
    const waiter = waiters.get(key);
    if (waiter === undefined) {
      return;
    }
    waiters.delete(key);
    clearTimeout(waiter.timer);
    waiter.reject(
      error(
        'NATIVE_ERROR',
        'cleanup',
        'the release request never reached the worker',
      ),
    );
  }

  // -------------------------------------------------------------------------
  // Worker startup and frame routing
  // -------------------------------------------------------------------------

  private async startWorker(): Promise<void> {
    if (this.startPromise !== null) {
      if (this.starting || this.workerToken === null || this.control !== null) {
        return this.startPromise;
      }
      // The previous worker was closed while its outer cleanup stayed unproved.
      this.startPromise = null;
    }
    if (this.workerToken === null && this.ownerToken === null) {
      this.retiredOwnerProved = false;
      this.retiredOwnerIncarnation = null;
      this.teardownRequested = false;
    }
    this.starting = true;
    this.startPromise = this.startWorkerInternal()
      .catch((cause: unknown) => {
        this.startPromise = null;
        throw cause;
      })
      .finally(() => {
        this.starting = false;
      });
    return this.startPromise;
  }

  private async startWorkerInternal(): Promise<void> {
    if (!this.ensureBootstrap()) {
      throw error(
        'BACKEND_UNAVAILABLE',
        'launch',
        this.bootstrapFailure ?? 'unavailable',
      );
    }
    if (this.workerToken !== null) {
      // A previous worker has not proved its outer cleanup yet. Never claim a
      // second native owner while the first one is still reachable.
      const retired = await this.retireWorkerIfIdle();
      if (
        retired === null ||
        !retired.complete ||
        retired.certainty !== 'proved'
      ) {
        throw error(
          'BACKEND_UNAVAILABLE',
          'launch',
          'the previous native worker has not proved cleanup',
        );
      }
    }
    const bootstrap = this.bootstrap as OwnershipBootstrap;
    // The addon owns the worker transport. Windows names it and the broker
    // serves it; a Unix addon creates the pair itself and hands the broker two
    // descriptors, so there is no name to fabricate here.
    const target = workerTarget(process.platform);
    const transport =
      this.options.workerTransport ??
      (target === 'windows' ? 'named-pipe' : 'descriptors');
    const nonce = randomBytes(16).toString('hex');
    const pipeNames =
      transport === 'named-pipe'
        ? {
            control: `\\\\.\\pipe\\node-repl-${nonce}-control`,
            data: `\\\\.\\pipe\\node-repl-${nonce}-data`,
          }
        : null;
    this.intentionalClose = false;

    const controlServer = pipeNames === null ? null : net.createServer();
    const dataServer = pipeNames === null ? null : net.createServer();
    let handshakeTimer: NodeJS.Timeout | undefined;
    const handshaking = new Set<net.Socket>();
    // transport.md:118: a restarted worker receives a greater server-held epoch.
    const claimedEpoch = this.incarnationEpoch + 1;
    let helloToken: string | null = null;
    // The accept handlers are registered inside `ready`. A descriptor transport
    // has no server to accept on, so it reaches them through this table once the
    // addon has handed its descriptors over.
    const handshakePaths = new Map<
      'control' | 'data',
      (socket: net.Socket) => void
    >();
    const ready = new Promise<void>((resolve, reject) => {
      const timer = setTimeout(
        () =>
          reject(error('NATIVE_ERROR', 'launch', 'worker IPC connect timeout')),
        CONTACT_TIMEOUT_MS,
      );
      handshakeTimer = timer;
      let hellos = 0;
      // The addon confirms a launch only once both connections have named one
      // worker and the control hello has validated. Until then its own launch
      // deadline remains the authority for an unconfirmed worker.
      let controlHello: string | null = null;
      let dataHelloSeen = false;
      let confirmed = false;
      const confirmIfReady = () => {
        if (pipeNames !== null || confirmed) return;
        if (controlHello === null || !dataHelloSeen) return;
        if (helloToken === null)
          throw new Error('the worker hello arrived before its claim');
        this.confirmWorkerHello(helloToken, controlHello);
        confirmed = true;
      };
      const settle = () => {
        if (hellos === 2) {
          clearTimeout(timer);
          resolve();
        }
      };
      const attach = (name: 'control' | 'data') => (socket: net.Socket) => {
        handshaking.add(socket);
        socket.once('close', () => handshaking.delete(socket));
        const parser = new FrameParser();
        const onData = (chunk: Buffer) => {
          try {
            parser.push(chunk);
            for (
              let frame = parser.next();
              frame !== null;
              frame = parser.next()
            ) {
              if (frame.header.frameType !== FRAME_TYPE.HELLO) {
                throw new Error('first frame must be HELLO');
              }
              const hello = JSON.parse(frame.payload.toString('utf8')) as {
                nonce?: string;
                hostId?: string;
                brokerInstance?: string;
                sessionId?: string;
                generation?: number;
                workerIncarnation?: string;
                incarnationEpoch?: number;
                cleanup?: { scope?: unknown };
              };
              if (hello.nonce !== nonce) {
                throw new Error('connection nonce mismatch');
              }
              if (
                typeof hello.workerIncarnation !== 'string' ||
                hello.workerIncarnation.length === 0
              ) {
                throw new Error('worker incarnation is missing');
              }
              if (
                typeof hello.incarnationEpoch !== 'number' ||
                !Number.isSafeInteger(hello.incarnationEpoch) ||
                hello.incarnationEpoch <= 0
              ) {
                throw new Error('worker incarnation epoch is invalid');
              }
              if (name === 'control') {
                this.validateHello(hello);
              }
              // The two connections may attach in either order, and the data
              // connection carries only the nonce, incarnation and epoch. They
              // must nevertheless name one worker.
              if (
                hello.incarnationEpoch !== claimedEpoch ||
                (this.workerIncarnation !== null &&
                  this.workerIncarnation !== hello.workerIncarnation) ||
                (this.epoch !== 0 && this.epoch !== hello.incarnationEpoch)
              ) {
                throw new Error(
                  'the connections name different worker incarnations',
                );
              }
              this.workerIncarnation = hello.workerIncarnation;
              this.epoch = hello.incarnationEpoch;
              if (name === 'control') {
                controlHello = frame.payload.toString('utf8');
              } else {
                dataHelloSeen = true;
              }
              confirmIfReady();
              socket.off('data', onData);
              const connection = new FramedConnection(
                socket,
                hello.incarnationEpoch,
                name === 'control'
                  ? (incoming) => this.onControlFrame(incoming)
                  : (incoming) => this.onDataFrame(incoming),
                (reason) => this.failAll(reason, name, true),
                parser,
                name === 'data'
                  ? (bytes, writable) =>
                      this.trace({ t: 'chunk', role: 'data', bytes, writable })
                  : undefined,
                name === 'control'
                  ? (this.options.control ?? createDefaultLimits().control)
                  : null,
              );
              if (name === 'control') {
                this.control = connection;
              } else {
                this.data = connection;
              }
              handshaking.delete(socket);
              // Frames that shared the HELLO chunk are already parsed; replay
              // them through the connection instead of dropping them.
              connection.pump();
              hellos += 1;
              settle();
              return;
            }
          } catch (cause) {
            clearTimeout(timer);
            reject(
              isOperationError(cause)
                ? cause
                : error('PROTOCOL_VIOLATION', 'launch', String(cause)),
            );
            socket.destroy();
          }
        };
        socket.on('data', onData);
        socket.on('error', (cause) => {
          clearTimeout(timer);
          reject(error('NATIVE_ERROR', 'launch', cause.message));
        });
      };
      const attachControl = attach('control');
      const attachData = attach('data');
      handshakePaths.set('control', attachControl);
      handshakePaths.set('data', attachData);
      if (controlServer !== null && dataServer !== null) {
        controlServer.on('connection', attachControl);
        dataServer.on('connection', attachData);
      }
    });
    // A listen/claim/start error can precede the await below. Observe any
    // concurrent handshake rejection and cancel its timer in the shared unwind.
    void ready.catch(() => undefined);
    try {
      if (pipeNames !== null && controlServer !== null && dataServer !== null) {
        await new Promise<void>((resolve, reject) => {
          controlServer.listen(pipeNames.control, () => resolve());
          controlServer.once('error', reject);
        });
        await new Promise<void>((resolve, reject) => {
          dataServer.listen(pipeNames.data, () => resolve());
          dataServer.once('error', reject);
        });
      }

      const claim = bootstrap.claim({
        owner: this.options.owner,
        workerIncarnation: `worker-${nonce.slice(0, 8)}`,
        incarnationEpoch: claimedEpoch,
        executable: bootstrap.workerPath,
        args: [
          ...(pipeNames === null
            ? []
            : [
                '--ipc-control',
                pipeNames.control,
                '--ipc-data',
                pipeNames.data,
              ]),
          '--ipc-nonce',
          nonce,
          ...(this.options.workerArgs ?? []),
        ],
        environment: { kind: 'inherited' },
      });
      if (!claim.ok || typeof claim.token !== 'string') {
        throw error(
          'BACKEND_UNAVAILABLE',
          'launch',
          claim.message ?? 'claim refused',
        );
      }
      // The claimed epoch is now spent: the next restart must use a greater one
      // even if this worker fails to reach its handshake.
      this.incarnationEpoch = claimedEpoch;
      // The claim is already a native owner: record it before start or any watch
      // can fail, so a later release reconciles the exact token instead of
      // concluding that no owner exists.
      this.workerToken = claim.token;
      helloToken = claim.token;
      this.watchOwner(claim.token);
      const started = bootstrap.start(claim.token);
      if (!started.ok) {
        throw error(
          'BACKEND_UNAVAILABLE',
          'launch',
          started.message ?? 'worker start refused',
        );
      }
      if (pipeNames === null) {
        const attachControl = handshakePaths.get('control');
        const attachData = handshakePaths.get('data');
        if (attachControl === undefined || attachData === undefined)
          throw error(
            'BACKEND_UNAVAILABLE',
            'launch',
            'the descriptor transport was selected without a handshake path',
          );
        const adopted = this.adoptWorkerDescriptors(started);
        attachControl(adopted.control);
        attachData(adopted.data);
      }
      await ready;
    } catch (failure) {
      this.intentionalClose = true;
      this.control?.close();
      this.data?.close();
      this.control = null;
      this.data = null;
      this.intentionalClose = false;
      // The owner may exist even after a refused or throwing start. The exact
      // token remains recorded until bounded cleanup proves it gone.
      if (this.workerToken !== null) await this.closeWorker(this.workerToken);
      throw failure;
    } finally {
      clearTimeout(handshakeTimer);
      for (const socket of handshaking) socket.destroy();
      controlServer?.close();
      dataServer?.close();
    }
  }

  private validateHello(hello: {
    cleanup?: { scope?: unknown; certainty?: unknown };
    hostId?: string;
    brokerInstance?: string;
    sessionId?: string;
    generation?: number;
    incarnationEpoch?: number;
    protocolVersion?: unknown;
    platform?: unknown;
    capabilities?: unknown;
    limits?: unknown;
    build?: unknown;
  }): void {
    // transport.md:117: a newer minor is accepted because this broker declares
    // no minor-gated feature; only the major selects the contract.
    const version =
      typeof hello.protocolVersion === 'string' ? hello.protocolVersion : null;
    const major = version === null ? null : protocolMajor(version);
    if (major === null) {
      throw new Error('worker hello protocol version is missing or malformed');
    }
    if (major !== SUPPORTED_HELLO_PROTOCOL_MAJOR) {
      throw error(
        'CONTRACT_VERSION_UNSUPPORTED',
        'launch',
        `worker protocol major ${major} is not supported`,
      );
    }
    const owner = this.options.owner;
    if (
      hello.hostId !== owner.hostId ||
      hello.brokerInstance !== owner.brokerInstance ||
      hello.sessionId !== owner.sessionId ||
      hello.generation !== owner.generation ||
      typeof hello.incarnationEpoch !== 'number'
    ) {
      throw new Error('worker hello identity mismatch');
    }
    const cleanup = hello.cleanup;
    if (cleanup !== undefined && typeof cleanup !== 'object')
      throw new Error('worker hello cleanup scope is invalid');
    const declaredScope = cleanup?.scope;
    if (declaredScope !== undefined) {
      if (!isCleanupScope(declaredScope))
        throw new Error('worker hello cleanup scope is invalid');
      this.workerCleanupScope = declaredScope;
    }
    const declaredCertainty = cleanup?.certainty;
    if (declaredCertainty !== undefined) {
      if (
        declaredCertainty !== 'supported' &&
        declaredCertainty !== 'uncertain'
      )
        throw new Error('worker hello cleanup certainty is invalid');
      this.workerCleanupCertainty = declaredCertainty;
    }
    this.recordWorkerPlatform(hello.platform);
    this.recordWorkerBuild(hello.build);
    this.recordWorkerLimits(hello.limits);
    this.recordWorkerCapabilities(hello.capabilities);
  }

  /** The provisioned bundle the hello must describe, or null before bootstrap. */
  private provisionedBundle(): {
    readonly target: string;
    readonly arch: string;
    readonly buildVersion: string;
    readonly targetTriple: string | null;
  } | null {
    const bootstrap = this.bootstrap;
    if (bootstrap === null) return null;
    return {
      target: bootstrap.manifest.target,
      arch: bootstrap.manifest.arch,
      buildVersion: bootstrap.manifest.buildVersion,
      targetTriple: bootstrap.build?.targetTriple ?? null,
    };
  }

  /**
   * transport.md:108: the hello names the host it runs on. A worker built for
   * another target cannot serve this bundle, so that is a version mismatch, not
   * a capability the broker can narrow.
   */
  private recordWorkerPlatform(value: unknown): void {
    if (value === undefined) return;
    if (value === null || typeof value !== 'object')
      throw new Error('worker hello platform is invalid');
    const row = value as Record<string, unknown>;
    const os = row['os'];
    const arch = row['arch'];
    const osBuild = row['osBuild'];
    if (
      (os !== 'windows' && os !== 'macos' && os !== 'linux') ||
      (arch !== 'x64' && arch !== 'arm64') ||
      typeof osBuild !== 'string'
    )
      throw new Error('worker hello platform is invalid');
    const bundle = this.provisionedBundle();
    if (bundle === null) return;
    const expectedOs =
      bundle.target === 'win32'
        ? 'windows'
        : bundle.target === 'darwin'
          ? 'macos'
          : bundle.target === 'linux'
            ? 'linux'
            : null;
    if (os !== expectedOs || arch !== bundle.arch) {
      throw error(
        'BACKEND_VERSION_MISMATCH',
        'launch',
        `the worker hello names ${os}/${arch}, but the provisioned bundle is ${bundle.target}/${bundle.arch}`,
      );
    }
  }

  /**
   * transport.md:112: the build block names the binary that connected. A
   * different version or target triple is not the artifact this installation
   * provisioned, so the worker is refused with exact detail.
   */
  private recordWorkerBuild(value: unknown): void {
    if (value === undefined) return;
    if (value === null || typeof value !== 'object')
      throw new Error('worker hello build is invalid');
    const row = value as Record<string, unknown>;
    const version = row['version'];
    const commit = row['commit'] ?? null;
    const targetTriple = row['targetTriple'];
    if (
      typeof version !== 'string' ||
      (commit !== null && typeof commit !== 'string') ||
      typeof targetTriple !== 'string'
    )
      throw new Error('worker hello build is invalid');
    const bundle = this.provisionedBundle();
    if (bundle === null) return;
    if (version !== bundle.buildVersion) {
      throw error(
        'BACKEND_VERSION_MISMATCH',
        'launch',
        `the worker build version ${version} does not match the provisioned build version ${bundle.buildVersion}`,
      );
    }
    if (bundle.targetTriple !== null && targetTriple !== bundle.targetTriple) {
      throw error(
        'BACKEND_VERSION_MISMATCH',
        'launch',
        `the worker build target ${targetTriple} does not match the provisioned target ${bundle.targetTriple}`,
      );
    }
  }

  /** Every leaf is an exact nonnegative integer; anything else is not a limit. */
  private recordWorkerLimits(value: unknown): void {
    if (value === undefined) return;
    if (value === null || typeof value !== 'object' || Array.isArray(value))
      throw new Error('worker hello limits are invalid');
    const exact = (row: Record<string, unknown>): boolean =>
      Object.values(row).every((leaf) =>
        leaf !== null && typeof leaf === 'object'
          ? !Array.isArray(leaf) && exact(leaf as Record<string, unknown>)
          : typeof leaf === 'number' && Number.isSafeInteger(leaf) && leaf >= 0,
      );
    if (!exact(value as Record<string, unknown>))
      throw new Error('worker hello limits are invalid');
    this.workerLimits = value as Record<string, unknown>;
  }

  /**
   * transport.md:116: the broker reconciles the capability set before routing
   * work. An explicit `false` narrows the provisioned manifest and an omitted key
   * keeps it, so a declared-true capability the manifest lacks cannot refuse the
   * worker: the shipped Linux hello always declares pipelines, and the accepted
   * descriptor suite requires such a hello to keep working. A flag that is not a
   * boolean is not a declaration at all, so it is a malformed hello.
   */
  private recordWorkerCapabilities(value: unknown): void {
    if (value === undefined) return;
    if (value === null || typeof value !== 'object' || Array.isArray(value))
      throw new Error('worker hello capabilities are invalid');
    const record = value as Record<string, unknown>;
    for (const name of [
      'terminal',
      'pipelines',
      'userPipes',
      'oneWayPipes',
    ] as const) {
      const flag = record[name];
      if (flag === undefined || typeof flag === 'boolean') continue;
      throw new Error(
        `worker hello declares ${name} as ${JSON.stringify(flag)}, which is not a boolean`,
      );
    }
    this.workerDeclared = {
      terminal: declaredFlag(record['terminal']),
      pipelines: declaredFlag(record['pipelines']),
      userPipes: declaredFlag(record['userPipes']),
      oneWayPipes: declaredFlag(record['oneWayPipes']),
    };
  }

  /**
   * Adopts the two broker descriptors a Unix addon returned from `start`. Each
   * descriptor is wrapped exactly once and the socket owns it from then on; a
   * descriptor that was never wrapped is closed here, so a failed adoption can
   * neither leak it nor close it twice.
   */
  private adoptWorkerDescriptors(started: OwnershipResult): {
    readonly control: net.Socket;
    readonly data: net.Socket;
  } {
    const controlFd = started.controlFd;
    const dataFd = started.dataFd;
    if (!isBrokerDescriptor(controlFd) || !isBrokerDescriptor(dataFd))
      throw error(
        'NATIVE_ERROR',
        'launch',
        'the worker start returned no broker descriptors',
        { certainty: 'uncertain' },
      );
    if (controlFd === dataFd)
      throw error(
        'NATIVE_ERROR',
        'launch',
        'the worker start returned one descriptor twice',
        { certainty: 'uncertain' },
      );
    const adopted: number[] = [];
    let control: net.Socket | null = null;
    let data: net.Socket | null = null;
    try {
      control = this.adoptDescriptor(controlFd);
      adopted.push(controlFd);
      data = this.adoptDescriptor(dataFd);
      adopted.push(dataFd);
    } catch (cause) {
      control?.destroy();
      data?.destroy();
      if (!adopted.includes(controlFd)) closeDescriptor(controlFd);
      if (!adopted.includes(dataFd)) closeDescriptor(dataFd);
      throw error(
        'NATIVE_ERROR',
        'launch',
        `a broker descriptor could not be adopted: ${
          cause instanceof Error ? cause.message : String(cause)
        }`,
        { certainty: 'uncertain' },
      );
    }
    return { control, data };
  }

  private adoptDescriptor(fd: number): net.Socket {
    const adopt = this.options.adoptWorkerSocket;
    return adopt === undefined
      ? new net.Socket({ fd, readable: true, writable: true })
      : adopt(fd);
  }

  /**
   * Confirms the hello the broker read on the control connection. The addon
   * treats it as the proof that a live worker answered, so it runs once, and
   * only after both connections have named one worker.
   */
  private confirmWorkerHello(token: string, line: string): void {
    const bootstrap = this.bootstrap;
    const confirm = bootstrap?.confirmHello;
    if (bootstrap === null || confirm === undefined)
      throw error(
        'NATIVE_ERROR',
        'launch',
        'the provisioned addon cannot confirm a worker hello',
      );
    const result = confirm.call(bootstrap, token, line);
    if (!result.ok)
      throw workerRejection(result, 'the addon refused the worker hello');
  }

  /**
   * Validate an OPEN frame as a full StreamRef binding: the reserved number, the
   * operation, direction, media, owner, handshake incarnation and stream kind
   * must all agree with the reservation before the adapter acknowledges it.
   */
  private validateOpen(
    open: OpenBinding,
    channel: OperationChannel | null,
  ): OperationError | null {
    const violation = (message: string): OperationError =>
      error('PROTOCOL_VIOLATION', 'launch', message);
    if (typeof open.streamNumber !== 'number') {
      return violation('OPEN names no stream');
    }
    if (channel === null) {
      return violation('OPEN names a stream that was never reserved');
    }
    if (open.operationId !== channel.operationId) {
      return violation('OPEN names a foreign operation');
    }
    if (channel.terminalMode === null && open.media !== 'bytes') {
      return violation('OPEN media is not bytes');
    }
    const owner = open.owner;
    if (
      typeof owner !== 'object' ||
      owner === null ||
      owner.hostId !== channel.owner.hostId ||
      owner.brokerInstance !== channel.owner.brokerInstance ||
      owner.sessionId !== channel.owner.sessionId ||
      owner.generation !== channel.owner.generation
    ) {
      return violation('OPEN owner does not match the reserved owner');
    }
    if (open.workerIncarnation !== this.workerIncarnation) {
      return violation('OPEN incarnation does not match the handshake');
    }
    if (channel.terminalMode !== null) {
      const allocation = channel.terminalMode.allocation;
      if (open.media !== 'terminal')
        return violation('OPEN media is not terminal');
      if (open.endpointId !== null && open.endpointId !== undefined)
        return violation('terminal OPEN carries an endpoint identity');
      if (open.streamNumber === allocation.input.streamNumber) {
        if (open.direction !== 'in' || open.kindName !== 'terminal-input')
          return violation('terminal OPEN input disagrees with its allocation');
        return null;
      }
      if (open.streamNumber === allocation.output.streamNumber) {
        if (open.direction !== 'out' || open.kindName !== 'terminal-output')
          return violation(
            'terminal OPEN output disagrees with its allocation',
          );
        return null;
      }
      return violation('OPEN stream is not part of this allocation');
    }
    if (channel.pipeline !== null) {
      const pipeline = channel.pipeline;
      const stdin = pipeline.streams.exposed.stdin;
      if (stdin !== null && open.streamNumber === stdin.streamNumber) {
        if (open.direction !== 'in' || open.kindName !== 'process-stdin') {
          return violation('OPEN stdin disagrees with the graph reservation');
        }
        return null;
      }
      const reader = pipeline.readers.get(open.streamNumber);
      if (reader === undefined) {
        return violation('OPEN stream is not part of this allocation');
      }
      const kindName =
        reader.direction === 'stdout' ? 'process-stdout' : 'process-stderr';
      if (open.direction !== 'out' || open.kindName !== kindName) {
        return violation('OPEN output disagrees with the graph reservation');
      }
      return null;
    }
    const streams = channel.streams;
    const isStdin =
      streams.stdin !== null &&
      open.streamNumber === streams.stdin.streamNumber;
    const isOutput =
      open.streamNumber === streams.stdout.streamNumber ||
      open.streamNumber === streams.stderr.streamNumber;
    if (!isStdin && !isOutput) {
      return violation('OPEN stream is not part of this allocation');
    }
    if (open.direction !== (isStdin ? 'in' : 'out')) {
      return violation('OPEN direction disagrees with the reservation');
    }
    if (open.kindName !== (isStdin ? 'process-stdin' : 'process-output')) {
      return violation('OPEN stream kind disagrees with the reservation');
    }
    return null;
  }

  private controlConnection(): FramedConnection {
    if (this.control === null) {
      throw error(
        'BACKEND_UNAVAILABLE',
        'launch',
        'control connection is not ready',
      );
    }
    return this.control;
  }

  /** Transport bytes this broker holds for the worker, for diagnostics. */
  transportQueuedBytes(): TransportQueuedBytes {
    let workerBuffered = 0;
    for (const channel of this.operations.values())
      for (const bytes of channel.workerBuffered.values())
        workerBuffered += bytes;
    return {
      inbound:
        (this.data?.readableBuffered ?? 0) +
        (this.control?.readableBuffered ?? 0),
      outboundData: this.data?.writableLength ?? 0,
      outboundControl: this.control?.writableLength ?? 0,
      workerBuffered,
    };
  }

  private dataConnection(): FramedConnection {
    if (this.data === null) {
      throw error(
        'BACKEND_UNAVAILABLE',
        'launch',
        'data connection is not ready',
      );
    }
    return this.data;
  }

  private onControlFrame(frame: Frame): void {
    if (
      frame.header.frameType !== FRAME_TYPE.OPEN &&
      frame.header.frameType !== FRAME_TYPE.STATUS &&
      this.pipeAdapter?.ownsNumber(frame.header.streamNumber)
    ) {
      this.pipeAdapter.onControl(frame);
      return;
    }
    switch (frame.header.frameType) {
      case FRAME_TYPE.OPEN: {
        const open = JSON.parse(frame.payload.toString('utf8')) as OpenBinding;
        this.trace({ t: 'open', stream: open.streamNumber });
        if (open.endpointId !== null && open.endpointId !== undefined) {
          if (this.pipeAdapter?.ownsEndpoint(open.endpointId)) {
            this.pipeAdapter.onOpen(open as Record<string, unknown>);
            return;
          }
          const rejection = this.endpointBindings.onOpen(
            open as Record<string, unknown>,
          );
          if (rejection !== null) this.failAll(rejection);
          return;
        }
        const channel =
          typeof open.streamNumber === 'number'
            ? this.channelForStream(open.streamNumber)
            : null;
        // Full StreamRef binding: a reserved number alone is never enough to
        // claim a stream. A mismatch fails the operation instead of acking.
        const rejection = this.validateOpen(open, channel);
        if (rejection !== null) {
          if (channel !== null) {
            channel.onFailure(rejection);
          } else {
            this.failAll(rejection);
          }
          return;
        }
        this.controlConnection().write(
          FRAME_TYPE.STATUS,
          'out',
          0,
          0,
          Buffer.from(
            JSON.stringify({
              v: 1,
              epoch: this.epoch,
              kind: 'open-ack',
              streamNumber: open.streamNumber,
              accepted: true,
            }),
          ),
        );
        return;
      }
      case FRAME_TYPE.EOF: {
        this.trace({
          t: 'eof',
          stream: frame.header.streamNumber,
          offset: frame.header.byteOffset,
        });
        const channel = this.channelForStream(frame.header.streamNumber);
        if (channel === null) {
          this.trace({
            t: 'eof-drop',
            stream: frame.header.streamNumber,
            reason: 'no-channel',
          });
          return;
        }
        if (channel.referenceBytes !== null)
          throw new FrameError(
            'PROTOCOL_VIOLATION',
            'worker EOF cannot settle Node-owned output',
          );
        if (channel.terminalMode !== null) {
          this.terminalEof(channel, frame);
          return;
        }
        const reader = this.pipelineReader(channel, frame.header.streamNumber);
        if (reader !== null) {
          if (reader.pendingCallbacks > 0) {
            // Never report a producer end before the bytes it covers settle,
            // and keep the observation time for the remaining drain budget.
            reader.pendingEof = frame.header.byteOffset;
            reader.pendingEofObservedAt = this.nativeNow();
            this.trace({
              t: 'eof-deferred',
              stream: frame.header.streamNumber,
              offset: frame.header.byteOffset,
              callbacks: reader.pendingCallbacks,
            });
            return;
          }
          this.dispatchPipelineFence(
            channel,
            reader,
            reader.fence.eof(
              frame.header.byteOffset,
              this.nativeNow(),
              EOF_DRAIN_MS,
            ),
          );
          this.armReaderEof(channel, reader);
          return;
        }
        const direction = this.directionForStream(
          channel,
          frame.header.streamNumber,
        );
        if (direction === null) {
          this.trace({
            t: 'eof-drop',
            stream: frame.header.streamNumber,
            reason: 'no-route',
          });
          return;
        }
        this.dispatchFenceEvents(
          channel,
          direction,
          channel.fences[direction].eof(
            frame.header.byteOffset,
            this.nativeNow(),
            EOF_DRAIN_MS,
          ),
        );
        this.armEofTimer(channel, direction);
        return;
      }
      case FRAME_TYPE.STATUS: {
        this.onStatus(frame.payload);
        return;
      }
      case FRAME_TYPE.TERMINAL_RECORD: {
        const record = JSON.parse(frame.payload.toString('utf8')) as {
          operationId: string;
          cleanup: unknown;
          stdin?: unknown;
          deadline?: unknown;
          consumer?: unknown;
          stages?: unknown;
          stagesComplete?: unknown;
          exitCode?: unknown;
          cause?: unknown;
          terminal?: unknown;
          error?: unknown;
          reservationId?: unknown;
          discarded?: unknown;
          escalation?: unknown;
          descendants?: unknown;
        };
        const channel = this.operations.get(record.operationId);
        this.trace({
          t: 'terminal-record',
          operationId: record.operationId,
          cause: record.cause ?? null,
          stagesComplete: record.stagesComplete ?? null,
          hasConsumer: record.consumer !== undefined,
        });
        if (channel === undefined) {
          this.trace({
            t: 'terminal-record-drop',
            operationId: record.operationId,
            reason: 'no-channel',
          });
          return;
        }
        if (channel.terminalMode !== null) {
          const failure = this.applyTerminalRecord(
            channel,
            record as unknown as Record<string, unknown>,
          );
          if (failure !== null) {
            this.trace({
              t: 'terminal-record-drop',
              operationId: record.operationId,
              reason: 'terminal-record-failed',
              code: failure.code,
            });
            this.failTerminal(channel, failure);
          } else {
            this.trace({
              t: 'terminal-record-applied',
              operationId: record.operationId,
              route: 'terminal',
            });
          }
          return;
        }
        if (channel.pipeline !== null) {
          if (channel.pipeline.completion === 'consumer') {
            const failure = this.applyConsumerTerminalRecord(channel, record);
            if (failure !== null) {
              this.trace({
                t: 'terminal-record-drop',
                operationId: record.operationId,
                reason: 'consumer-record-failed',
                code: failure.code,
                message: failure.message,
              });
              this.failPipeline(channel, failure);
            } else {
              this.trace({
                t: 'terminal-record-applied',
                operationId: record.operationId,
                route: 'consumer',
              });
            }
            return;
          }
          if (record.consumer !== undefined) {
            this.trace({
              t: 'terminal-record-drop',
              operationId: record.operationId,
              reason: 'strict-consumer-facts',
            });
            this.failPipeline(
              channel,
              pipelineProtocolError(
                'PROTOCOL_VIOLATION',
                'a strict pipeline terminal record carried consumer facts',
              ),
            );
            return;
          }
        }
        if (
          channel.pipeline !== null &&
          this.capabilities().pipelineStageDeadlines === 1 &&
          record.deadline !== undefined &&
          record.deadline !== null
        ) {
          const fact = parsePipelineDeadlineFact(
            record.deadline,
            channel.pipeline.config.stages.map(
              (stage) => stage.deadlineNativeMs,
            ),
          );
          if (fact === null) {
            this.failPipeline(
              channel,
              pipelineProtocolError(
                'PROTOCOL_VIOLATION',
                'the terminal record carried an invalid deadline fact',
              ),
            );
            return;
          }
          const changed = this.acceptPipelineDeadline(channel, fact);
          if (changed !== null) {
            this.failPipeline(channel, changed);
            return;
          }
        }
        if (
          channel.terminalMode === null &&
          channel.pipeline === null &&
          channel.referenceBytes === null &&
          Array.isArray(record.discarded)
        ) {
          for (const entry of record.discarded) {
            if (entry === null || typeof entry !== 'object') continue;
            const fact = entry as Record<string, unknown>;
            const from = exactCount(fact['from']);
            if (from === null) continue;
            const direction = this.directionForStream(
              channel,
              exactCount(fact['streamNumber']) ?? -1,
            );
            if (direction === null) continue;
            this.dispatchFenceEvents(
              channel,
              direction,
              channel.fences[direction].declareEnd(
                from,
                'cancel-discard',
                this.nativeNow(),
                EOF_DRAIN_MS,
              ),
            );
          }
        }
        channel.terminal = true;
        channel.cleanup = this.withByteCleanup(
          channel,
          mapCleanupFacts(
            record.cleanup,
            record.operationId,
            this.workerCleanupScope,
            record.descendants,
          ),
        );
        if (channel.referenceBytes === null)
          this.applyStdinFacts(channel, record.stdin);
        const escalation = parseEscalation(record.escalation);
        if (escalation !== null) {
          channel.escalation = escalation;
          channel.cleanup = { ...channel.cleanup, escalation };
          this.cancelGrace.delete(channel.operationId);
        }
        channel.onCleanup(channel.cleanup);
        return;
      }
      case FRAME_TYPE.GAP: {
        const gap = JSON.parse(frame.payload.toString('utf8')) as {
          operationId?: string;
          streamNumber?: number;
          direction?: string;
          from?: number;
          to?: number;
          cause?: string;
        };
        const channel =
          typeof gap.operationId === 'string'
            ? this.operations.get(gap.operationId)
            : undefined;
        if (channel === undefined) {
          return;
        }
        if (gap.direction !== 'in') {
          // A cancelled output direction names the exact prefix it delivered,
          // so its end is fenced behind the held data instead of guessed. A
          // native read failure ends the direction at the same exact prefix,
          // but it is a stream reset, never a cancellation.
          if (gap.direction !== 'out') return;
          const cause =
            gap.cause === 'read-failure'
              ? ('stream-reset' as const)
              : ('cancel-discard' as const);
          if (
            channel.terminalMode !== null ||
            channel.referenceBytes !== null
          ) {
            return;
          }
          const from = exactCount(gap.from);
          if (from === null) return;
          if (channel.pipeline !== null) {
            const reader = this.pipelineReader(
              channel,
              exactCount(gap.streamNumber) ?? -1,
            );
            if (reader === null) return;
            this.dispatchPipelineFence(
              channel,
              reader,
              reader.fence.declareEnd(
                from,
                cause,
                this.nativeNow(),
                EOF_DRAIN_MS,
              ),
            );
            return;
          }
          const direction = this.directionForStream(
            channel,
            exactCount(gap.streamNumber) ?? -1,
          );
          if (direction === null) return;
          this.dispatchFenceEvents(
            channel,
            direction,
            channel.fences[direction].declareEnd(
              from,
              cause,
              this.nativeNow(),
              EOF_DRAIN_MS,
            ),
          );
          return;
        }
        // A terminal channel's exact input discard page arrives in the
        // validated snapshot, so a live GAP frame is not counted twice.
        if (channel.terminalMode !== null) {
          return;
        }
        const from = exactCount(gap.from);
        const to = exactCount(gap.to);
        if (from === null || to === null || to < from) {
          return;
        }
        channel.stdinDiscarded = Math.max(channel.stdinDiscarded, to - from);
        this.reportInputProgress(channel);
        return;
      }
      case FRAME_TYPE.ERROR: {
        const failure = JSON.parse(frame.payload.toString('utf8')) as {
          code?: string;
          message?: string;
          streamNumber?: number;
        };
        if (
          typeof failure.streamNumber === 'number' &&
          this.pipeAdapter?.ownsNumber(failure.streamNumber)
        ) {
          this.pipeAdapter.onControl(frame);
          return;
        }
        this.failAll(
          error('NATIVE_ERROR', 'running', failure.message ?? 'worker error', {
            nativeCode: failure.code,
          }),
        );
        return;
      }
      case FRAME_TYPE.TERMINAL: {
        // The graph's terminal signal is the record; the bare frame is noted
        // so a trace can show whether the worker reached its terminal gate.
        this.trace({ t: 'terminal-frame' });
        return;
      }
      default:
        return;
    }
  }

  /** One pipeline reader's DATA path: exact offset, one callback, one fence. */
  private dispatchPipelineData(
    channel: OperationChannel,
    pipeline: PipelineChannel,
    reader: PipelineReader,
    frame: Frame,
  ): void {
    this.trace({
      t: 'data',
      stream: frame.header.streamNumber,
      offset: frame.header.byteOffset,
      bytes: frame.payload.length,
    });
    if (reader.intakeStopped) {
      this.trace({
        t: 'data-drop',
        stream: frame.header.streamNumber,
        reason: 'intake-stopped',
      });
      return;
    }
    if (reader.ended) {
      // DATA after the delivered producer end is a protocol failure and never
      // advances a callback or a cursor.
      pipeline.onFailure(
        error(
          'PROTOCOL_VIOLATION',
          'read',
          'DATA arrived after the producer end',
        ),
      );
      return;
    }
    if (reader.outstanding) {
      // The frozen worker sends one frame and waits for its ACK. A frame that
      // arrived first is never borrowed or queued, whatever its offset.
      pipeline.onFailure(
        error(
          'PROTOCOL_VIOLATION',
          'read',
          'DATA arrived before the prior frame was acknowledged',
        ),
      );
      return;
    }
    const fence = reader.fence;
    this.trace({
      t: 'data',
      stream: frame.header.streamNumber,
      offset: frame.header.byteOffset,
      bytes: frame.payload.length,
    });
    if (frame.header.byteOffset !== reader.arrival) {
      pipeline.onFailure(
        error(
          'STREAM_OFFSET_MISMATCH',
          'read',
          `expected ${reader.arrival}, got ${frame.header.byteOffset}`,
        ),
      );
      return;
    }
    reader.outstanding = true;
    fence.begin();
    reader.pendingCallbacks += 1;
    reader.chain = reader.chain
      .then(async () => {
        let result: OutputCallbackResult;
        try {
          result = await pipeline.onOutput(frame.header.streamNumber, {
            offset: frame.header.byteOffset,
            bytes: new Uint8Array(frame.payload),
            observation: observeBatch(),
          });
        } catch (cause) {
          result = {
            acceptedBytes: 0,
            error: error(
              'INTERNAL',
              'read',
              cause instanceof Error ? cause.message : String(cause),
            ),
          };
        }
        const accepted = Math.min(
          Math.max(0, result.acceptedBytes),
          frame.payload.length,
        );
        const events = fence.settle(
          accepted,
          frame.payload.length,
          result.error,
          this.nativeNow(),
        );
        // Retire the wire frame at the accepted frontier before the ACK
        // returns: an exact suffix, including a zero-byte resend, is valid.
        reader.arrival = fence.acknowledged;
        reader.outstanding = false;
        try {
          this.controlConnection().write(
            FRAME_TYPE.STATUS,
            'out',
            0,
            0,
            Buffer.from(
              JSON.stringify({
                v: 1,
                epoch: this.epoch,
                kind: 'output-ack',
                streamNumber: frame.header.streamNumber,
                acceptedBytes: accepted,
              }),
            ),
          );
        } catch (cause) {
          pipeline.onFailure(error('NATIVE_ERROR', 'read', String(cause)));
        }
        this.dispatchPipelineFence(channel, reader, events);
        if (fence.settled) this.clearReaderEof(reader);
      })
      .catch((cause: unknown) => {
        pipeline.onFailure(
          error(
            'INTERNAL',
            'read',
            cause instanceof Error ? cause.message : String(cause),
          ),
        );
      })
      .finally(() => {
        reader.pendingCallbacks = Math.max(0, reader.pendingCallbacks - 1);
        this.flushPipelinePendingEof(channel, reader);
      });
  }

  /** Deliver a held producer end only once no borrowed callback remains. */
  private flushPipelinePendingEof(
    channel: OperationChannel,
    reader: PipelineReader,
  ): void {
    if (reader.pendingCallbacks > 0 || reader.pendingEof === null) return;
    if (reader.ended) {
      reader.pendingEof = null;
      reader.pendingEofObservedAt = null;
      return;
    }
    const offset = reader.pendingEof;
    const observedAt = reader.pendingEofObservedAt ?? this.nativeNow();
    reader.pendingEof = null;
    reader.pendingEofObservedAt = null;
    const nowMs = this.nativeNow();
    // Spend only what remains of the original drain window; settlement must
    // never restart a full deadline for a missing-byte gap.
    const remainingMs = Math.max(0, observedAt + EOF_DRAIN_MS - nowMs);
    this.dispatchPipelineFence(
      channel,
      reader,
      reader.fence.eof(offset, nowMs, remainingMs),
    );
    if (!reader.ended && !reader.fence.settled) {
      this.armReaderEof(channel, reader, remainingMs);
    }
  }

  /**
   * Terminal output DATA: reserve the exact offset before the asynchronous
   * callback, acknowledge once, and keep the buffer/credit owned until it
   * settles. EOF delivery waits for that settlement.
   */
  private dispatchTerminalData(channel: OperationChannel, frame: Frame): void {
    const terminal = channel.terminalMode;
    if (terminal === null) return;
    if (frame.header.streamNumber !== terminal.allocation.output.streamNumber) {
      terminal.onFailure(
        error(
          'PROTOCOL_VIOLATION',
          'read',
          'terminal DATA arrived on a non-output stream',
        ),
      );
      return;
    }
    if (channel.intakeStopped) return;
    const fence = terminal.fence;
    if (
      terminal.outputEnd !== null ||
      (terminal.observedEnd !== null &&
        (terminal.observedEnd.kind !== 'eof' ||
          frame.header.byteOffset + frame.payload.length >
            terminal.observedEnd.finalOffset)) ||
      terminal.pendingCallbacks > 0 ||
      frame.header.byteOffset !== terminal.arrivalOffset
    ) {
      terminal.onFailure(
        error(
          'STREAM_OFFSET_MISMATCH',
          'read',
          'terminal DATA is duplicate, out of order, or beyond its observed end',
        ),
      );
      return;
    }
    terminal.arrivalOffset += frame.payload.length;
    fence.begin();
    terminal.pendingCallbacks += 1;
    channel.pendingCallbacks += 1;
    channel.outputChain.stdout = channel.outputChain.stdout
      .then(async () => {
        await terminal.launchBarrier;
        let result: OutputCallbackResult;
        try {
          result =
            !terminal.launchReady || channel.intakeStopped
              ? {
                  acceptedBytes: 0,
                  error: error(
                    'STREAM_CLOSED',
                    'read',
                    'terminal output was stopped before its launch barrier settled',
                  ),
                }
              : await terminal.onOutput(
                  terminal.allocation.output.streamNumber,
                  {
                    offset: frame.header.byteOffset,
                    bytes: new Uint8Array(frame.payload),
                    observation: observeBatch(),
                  },
                );
        } catch (cause) {
          result = {
            acceptedBytes: 0,
            error: error(
              'INTERNAL',
              'read',
              cause instanceof Error ? cause.message : String(cause),
            ),
          };
        }
        const accepted = Math.min(
          Math.max(0, result.acceptedBytes),
          frame.payload.length,
        );
        const events = fence.settle(
          accepted,
          frame.payload.length,
          result.error,
          this.nativeNow(),
        );
        // A partial ACK permits only the exact suffix to be resent next.
        terminal.arrivalOffset = fence.acknowledged;
        try {
          this.controlConnection().write(
            FRAME_TYPE.STATUS,
            'out',
            0,
            0,
            Buffer.from(
              JSON.stringify({
                v: 1,
                epoch: this.epoch,
                kind: 'output-ack',
                streamNumber: frame.header.streamNumber,
                acceptedBytes: accepted,
              }),
            ),
          );
        } catch (cause) {
          terminal.onFailure(error('NATIVE_ERROR', 'read', String(cause)));
        }
        for (const event of events) {
          if (event.kind === 'failure') terminal.onFailure(event.error);
          else if (event.kind === 'eof')
            this.terminalEnd(channel, {
              kind: 'eof',
              finalOffset: event.finalOffset,
            });
          else
            this.terminalEnd(channel, {
              kind: 'forced-close',
              observedOffset: event.observedOffset,
              cause: event.cause,
            });
        }
        if (fence.settled) {
          // The output end itself is retained by the native snapshot; no timer.
        }
      })
      .catch((cause: unknown) => {
        terminal.onFailure(
          error(
            'INTERNAL',
            'read',
            cause instanceof Error ? cause.message : String(cause),
          ),
        );
      })
      .finally(() => {
        terminal.pendingCallbacks = Math.max(0, terminal.pendingCallbacks - 1);
        channel.pendingCallbacks = Math.max(0, channel.pendingCallbacks - 1);
        this.flushTerminalEnd(channel);
      });
  }

  private terminalEnd(channel: OperationChannel, fact: ProducerEndFact): void {
    const terminal = channel.terminalMode;
    if (terminal === null) return;
    if (terminal.outputEnd !== null) return;
    if (terminal.pendingCallbacks > 0) {
      terminal.pendingEnd = fact;
      return;
    }
    terminal.outputEnd = { ...fact };
    this.clearEofTimer(channel, 'stdout');
    terminal.onProducerEnd(terminal.allocation.output.streamNumber, fact);
  }

  private terminalEof(channel: OperationChannel, frame: Frame): void {
    let value: unknown;
    try {
      value = JSON.parse(frame.payload.toString('utf8'));
    } catch {
      this.failTerminal(
        channel,
        error(
          'PROTOCOL_VIOLATION',
          'read',
          'terminal end frame is not valid JSON',
        ),
      );
      return;
    }
    const terminal = channel.terminalMode as TerminalChannel;
    const parsed = validateTerminalEndFrame(value, {
      epoch: this.epoch,
      operationId: channel.operationId,
      streamNumber: terminal.allocation.output.streamNumber,
      header: frame.header,
    });
    if (!parsed.ok) {
      this.failTerminal(channel, parsed.error);
      return;
    }
    this.terminalObservedEnd(channel, parsed.value);
  }

  private terminalEofEvents(channel: OperationChannel, offset: ExactU64): void {
    const terminal = channel.terminalMode;
    if (terminal === null) return;
    const events = terminal.fence.eof(offset, this.nativeNow(), EOF_DRAIN_MS);
    if (!terminal.fence.settled) this.armEofTimer(channel, 'stdout');
    for (const event of events) {
      if (event.kind === 'failure') terminal.onFailure(event.error);
      else if (event.kind === 'eof')
        this.terminalEnd(channel, {
          kind: 'eof',
          finalOffset: event.finalOffset,
        });
      else
        this.terminalEnd(channel, {
          kind: 'forced-close',
          observedOffset: event.observedOffset,
          cause: event.cause,
        });
    }
  }

  private onDataFrame(frame: Frame): void {
    if (
      frame.header.frameType !== FRAME_TYPE.DATA ||
      frame.header.direction !== 'out'
    ) {
      throw new FrameError(
        'PROTOCOL_VIOLATION',
        'unexpected frame on the data connection',
      );
    }
    if (this.pipeAdapter?.ownsNumber(frame.header.streamNumber)) {
      this.pipeAdapter.onData(frame);
      return;
    }
    const channel = this.channelForStream(frame.header.streamNumber);
    if (channel === null) {
      return;
    }
    if (channel.referenceBytes !== null)
      throw new FrameError(
        'PROTOCOL_VIOLATION',
        'worker DATA cannot supply Node-owned output',
      );
    if (channel.terminalMode !== null) {
      this.dispatchTerminalData(channel, frame);
      return;
    }
    const direction = this.directionForStream(
      channel,
      frame.header.streamNumber,
    );
    if (direction === null) {
      return;
    }
    const pipeline = channel.pipeline;
    const reader =
      pipeline === null
        ? null
        : this.pipelineReader(channel, frame.header.streamNumber);
    if (reader !== null && pipeline !== null) {
      this.dispatchPipelineData(channel, pipeline, reader, frame);
      return;
    }
    if (channel.intakeStopped) {
      // A release already stopped intake. The frame is unacknowledged and the
      // interrupted end is reported at the acknowledged prefix, so nothing is
      // claimed for it.
      return;
    }
    const fence = channel.fences[direction];
    this.trace({
      t: 'data',
      stream: frame.header.streamNumber,
      offset: frame.header.byteOffset,
      bytes: frame.payload.length,
    });
    if (frame.header.byteOffset !== fence.acknowledged) {
      channel.onFailure(
        error(
          'STREAM_OFFSET_MISMATCH',
          'read',
          `expected ${fence.acknowledged}, got ${frame.header.byteOffset}`,
        ),
      );
      return;
    }
    fence.begin();
    // The broker owns this operation's bytes until its callback settles; release
    // waits for this count before deleting the channel.
    channel.pendingCallbacks += 1;
    channel.outputChain[direction] = channel.outputChain[direction]
      .then(async () => {
        let result: OutputCallbackResult;
        try {
          result = await channel.onOutput(direction, {
            offset: frame.header.byteOffset,
            bytes: new Uint8Array(frame.payload),
            observation: observeBatch(),
          });
        } catch (cause) {
          result = {
            acceptedBytes: 0,
            error: error(
              'INTERNAL',
              'read',
              cause instanceof Error ? cause.message : String(cause),
            ),
          };
        }
        const accepted = Math.min(
          Math.max(0, result.acceptedBytes),
          frame.payload.length,
        );
        this.trace({
          t: 'ack',
          stream: frame.header.streamNumber,
          accepted,
          payload: frame.payload.length,
          error: result.error?.code ?? null,
          controlWritable: this.control?.writableLength ?? -1,
        });
        try {
          this.controlConnection().write(
            FRAME_TYPE.STATUS,
            'out',
            0,
            0,
            Buffer.from(
              JSON.stringify({
                v: 1,
                epoch: this.epoch,
                kind: 'output-ack',
                streamNumber: frame.header.streamNumber,
                acceptedBytes: accepted,
              }),
            ),
          );
        } catch (cause) {
          channel.onFailure(transportFailure(cause));
        }
        const nowMs = this.nativeNow();
        this.dispatchFenceEvents(
          channel,
          direction,
          fence.settle(accepted, frame.payload.length, result.error, nowMs),
        );
        if (fence.settled) {
          this.clearEofTimer(channel, direction);
        }
      })
      .catch((cause: unknown) => {
        channel.onFailure(
          error(
            'INTERNAL',
            'read',
            cause instanceof Error ? cause.message : String(cause),
          ),
        );
      })
      .finally(() => {
        channel.pendingCallbacks = Math.max(0, channel.pendingCallbacks - 1);
      });
  }

  private armEofTimer(
    channel: OperationChannel,
    direction: 'stdout' | 'stderr',
  ): void {
    if (channel.eofTimers[direction] !== null) {
      return;
    }
    const timer = setTimeout(() => {
      channel.eofTimers[direction] = null;
      this.dispatchFenceEvents(
        channel,
        direction,
        channel.fences[direction].maybeEmitEof(this.nativeNow()),
      );
    }, EOF_DRAIN_MS);
    timer.unref();
    channel.eofTimers[direction] = timer;
  }

  private clearEofTimer(
    channel: OperationChannel,
    direction: 'stdout' | 'stderr',
  ): void {
    const timer = channel.eofTimers[direction];
    if (timer !== null) {
      clearTimeout(timer);
      channel.eofTimers[direction] = null;
    }
  }

  private dispatchFenceEvents(
    channel: OperationChannel,
    direction: 'stdout' | 'stderr',
    events: EofEvent[],
  ): void {
    if (channel.terminalMode !== null) {
      for (const event of events) {
        if (event.kind === 'failure')
          channel.terminalMode.onFailure(event.error);
        else if (event.kind === 'eof')
          this.terminalEnd(channel, {
            kind: 'eof',
            finalOffset: event.finalOffset,
          });
        else
          this.terminalEnd(channel, {
            kind: 'forced-close',
            observedOffset: event.observedOffset,
            cause: event.cause,
          });
      }
      return;
    }
    for (const event of events) {
      if (event.kind === 'failure') {
        channel.onFailure(event.error);
        continue;
      }
      // Exactly one producer end per direction; a late settlement must never
      // emit a second one after an interrupted close already reported it.
      if (channel.ended[direction]) {
        continue;
      }
      channel.ended[direction] = true;
      this.clearEofTimer(channel, direction);
      if (event.kind === 'eof') {
        channel.onProducerEnd(direction, {
          kind: 'eof',
          finalOffset: event.finalOffset,
        });
      } else {
        channel.onProducerEnd(direction, {
          kind: 'forced-close',
          observedOffset: event.observedOffset,
          cause: event.cause,
        });
      }
    }
  }

  /**
   * Report only native input facts, and never a lower pair than one already
   * reported. Nothing is emitted before the worker states a fact.
   */
  private reportInputProgress(channel: OperationChannel): void {
    const callback = channel.onInputProgress;
    if (callback === undefined) {
      return;
    }
    const writtenBytes = channel.stdinWritten;
    const discardedBytes = channel.stdinDiscarded;
    const previous = channel.inputProgress;
    if (
      previous !== null &&
      previous.writtenBytes === writtenBytes &&
      previous.discardedBytes === discardedBytes
    ) {
      return;
    }
    if (
      previous !== null &&
      (writtenBytes < previous.writtenBytes ||
        discardedBytes < previous.discardedBytes)
    ) {
      return;
    }
    channel.inputProgress = { writtenBytes, discardedBytes };
    try {
      callback({ writtenBytes, discardedBytes });
    } catch {
      // A progress consumer never changes the operation's facts.
    }
  }

  /** Apply one worker stdin fact object, then report what it proves. */
  private applyStdinFacts(channel: OperationChannel, facts: unknown): void {
    if (typeof facts !== 'object' || facts === null) {
      return;
    }
    const accepted = exactCount(
      (facts as Record<string, unknown>)['acceptedBytes'],
    );
    const written = exactCount(
      (facts as Record<string, unknown>)['writtenBytes'],
    );
    const discarded = exactCount(
      (facts as Record<string, unknown>)['discardedBytes'],
    );
    if (written !== null) {
      channel.stdinWritten = Math.max(channel.stdinWritten, written);
    }
    if (discarded !== null) {
      channel.stdinDiscarded = Math.max(channel.stdinDiscarded, discarded);
    } else if (accepted !== null && channel.stdinWritten <= accepted) {
      // The worker stated the accepted prefix without a discard count; the
      // unwritten suffix is the discarded range it still owns.
      channel.stdinDiscarded = Math.max(
        channel.stdinDiscarded,
        accepted - channel.stdinWritten,
      );
    }
    this.reportInputProgress(channel);
  }

  /**
   * Records the two native stage facts the worker measured. Returns true when
   * the status was fully consumed (`native-first-byte`), false when it must
   * continue to its normal handler (`spawn-ack` and every other kind).
   *
   * Both intervals are computed inside one worker process. The host never
   * subtracts its own clock from a native stamp.
   */
  private observeNativeTiming(
    kind: string,
    message: Record<string, unknown>,
  ): boolean {
    if (kind === 'native-first-byte') {
      const sink = this.options.diagnostics;
      const spawn = exactCount(message['spawnReturnedAtNativeMs']);
      const first = exactCount(message['firstByteAtNativeMs']);
      if (sink !== undefined && spawn !== null && first !== null) {
        // The interval starts at the spawn return and ends at the first byte
        // the worker could deliver, so a host that delays opening the stream
        // widens it. `openedAtNativeMs` in the fact keeps that visible.
        this.recordNativeTiming(sink, 'first-byte', first - spawn);
      }
      return true;
    }
    if (kind !== 'spawn-ack') {
      return false;
    }
    const sink = this.options.diagnostics;
    const native = message['nativeTiming'];
    if (sink === undefined || typeof native !== 'object' || native === null) {
      return false;
    }
    const dispatch = (native as Record<string, unknown>)['dispatch'];
    if (typeof dispatch !== 'object' || dispatch === null) {
      return false;
    }
    const facts = dispatch as Record<string, unknown>;
    // The stage is defined until the process exists, so a failed creation has
    // no sample to contribute. Its outcome stays on the wire for diagnosis.
    if (facts['outcome'] !== 'success') {
      return false;
    }
    const received = exactCount(facts['receivedAtNativeMs']);
    const returned = exactCount(facts['spawnReturnedAtNativeMs']);
    if (received !== null && returned !== null) {
      this.recordNativeTiming(sink, 'native-dispatch', returned - received);
    }
    return false;
  }

  private recordNativeTiming(
    sink: NativeTimingSink,
    stage: 'native-dispatch' | 'first-byte',
    durationMs: number,
  ): void {
    if (!Number.isFinite(durationMs) || durationMs < 0) {
      return;
    }
    const owner = this.options.owner;
    try {
      sink.timing(stage, durationMs, {
        sessionId: owner.sessionId,
        generation: owner.generation,
      });
    } catch {
      /* Observation must never affect an operation. */
    }
  }

  private onStatus(payload: Buffer): void {
    const message = JSON.parse(payload.toString('utf8')) as Record<
      string,
      unknown
    > & {
      kind?: string;
      requestId?: string;
    };
    const kind = String(message.kind ?? '');
    if (this.observeNativeTiming(kind, message)) {
      return;
    }
    if (
      message['transport'] === 'native-pipe' ||
      (typeof message['streamNumber'] === 'number' &&
        this.pipeAdapter?.ownsNumber(message['streamNumber']))
    ) {
      this.pipeAdapter?.onStatus(message);
      if (
        typeof message.requestId === 'string' &&
        [
          'pipe-listen-ack',
          'pipe-connect-ack',
          'pipe-accept-ack',
          'pipe-connection-close-ack',
          'pipe-listener-close-ack',
          'pipe-cancel-ack',
        ].includes(kind)
      )
        this.settle(message.requestId, message);
      return;
    }
    this.trace({
      t: 'status',
      kind,
      requestId: message.requestId ?? null,
      operationId: message['operationId'] ?? null,
      stream: message['streamNumber'] ?? null,
      cleanup: message['cleanup'] ?? null,
      accepted: message['acceptedBytes'] ?? null,
      bytes: message['bytes'] ?? null,
    });
    if (typeof message.requestId === 'string') {
      if (
        kind === 'reserve-ack' ||
        kind === 'stdio-attach-ack' ||
        kind === 'endpoint-open-ack' ||
        kind === 'endpoint-release-ack' ||
        kind === 'spawn-ack' ||
        kind === 'spawn-terminal-ack' ||
        kind === 'terminal-resize-ack' ||
        kind === 'terminal-close-ack' ||
        kind === 'spawn-pipeline-ack' ||
        kind === 'deadline-ack' ||
        kind === 'close-ack'
      ) {
        this.settle(message.requestId, message);
        return;
      }
    }
    if (kind === 'terminal-interrupt-ack') {
      const requestId = String(message['requestId'] ?? '');
      const waiter = this.interruptWaiters.get(requestId);
      if (waiter !== undefined) {
        this.interruptWaiters.delete(requestId);
        clearTimeout(waiter.timer);
        waiter.resolve(message);
      }
      return;
    }
    if (kind === 'cleanup') {
      const operationId = String(message['operationId'] ?? '');
      const channel = this.operations.get(operationId);
      if (channel !== undefined) {
        const failure = this.consumeCleanupResponse(channel, message);
        if (failure !== null) {
          if (channel.terminalMode !== null)
            this.failTerminal(channel, failure);
          else this.failPipeline(channel, failure);
          this.rejectCleanupWaiter(message, failure);
          return;
        }
      }
      if (typeof message.requestId === 'string') {
        // A release answer carries its request id; it never answers a cleanup
        // query, which has no request id of its own.
        const waiter = this.releaseWaiters.get(message.requestId);
        if (waiter !== undefined) {
          this.releaseWaiters.delete(message.requestId);
          clearTimeout(waiter.timer);
          waiter.resolve(message);
        }
        return;
      }
      const waiter = this.queryWaiters.get(operationId);
      if (waiter !== undefined) {
        this.queryWaiters.delete(operationId);
        clearTimeout(waiter.timer);
        waiter.resolve(message);
      }
      return;
    }
    if (kind === 'worker-stats') {
      // The worker holds output bytes the broker cannot see. It reports them on
      // change; a malformed report is ignored rather than failing the channel,
      // because diagnostics must never decide an operation.
      const operationId = String(message['operationId'] ?? '');
      const number = Number(message['streamNumber']);
      const bytes = Number(message['bufferedBytes']);
      const channel = this.operations.get(operationId);
      if (
        channel !== undefined &&
        Number.isSafeInteger(number) &&
        Number.isSafeInteger(bytes) &&
        bytes >= 0
      )
        channel.workerBuffered.set(number, bytes);
      return;
    }
    if (kind === 'input-progress' || kind === 'stdin-written') {
      const number = Number(message['streamNumber']);
      const written = message['writtenBytes'] ?? message['to'];
      if (
        typeof written !== 'number' ||
        !Number.isSafeInteger(written) ||
        written < 0
      ) {
        return;
      }
      for (const channel of this.operations.values()) {
        if (
          channel.referenceBytes === null &&
          this.stdinStreamNumber(channel) === number
        ) {
          this.applyStdinFacts(channel, message);
          if (channel.terminalMode !== null)
            channel.terminalMode.ledger.markProgress(
              exactCount(message['acceptedBytes']) ?? channel.stdinOffset,
              channel.stdinWritten,
              channel.stdinDiscarded,
            );
        }
      }
      return;
    }
    if (kind === 'credit') {
      const number = Number(message['streamNumber']);
      const bytes = message['bytes'];
      if (
        typeof bytes !== 'number' ||
        !Number.isSafeInteger(bytes) ||
        bytes < 0
      ) {
        return;
      }
      for (const channel of this.operations.values()) {
        if (
          channel.referenceBytes === null &&
          this.stdinStreamNumber(channel) === number
        ) {
          channel.stdinCredit += bytes;
        }
      }
      return;
    }
    if (kind === 'terminal-state') {
      const operationId = String(message['operationId'] ?? '');
      const channel = this.operations.get(operationId);
      if (channel === undefined || channel.terminalMode === null) return;
      const reservationId = exactCount(message['reservationId']);
      if (
        reservationId === null ||
        reservationId !== channel.terminalMode.allocation.reservationId
      ) {
        this.failTerminal(
          channel,
          error(
            'PROTOCOL_VIOLATION',
            'running',
            'the terminal state names another reservation',
          ),
        );
        return;
      }
      const normalized = normalizeTerminalExchange(
        message,
        this.workerCleanupScope,
      );
      if (normalized === null || normalized.snapshot === null) {
        this.failTerminal(
          channel,
          error(
            'PROTOCOL_VIOLATION',
            'running',
            'the terminal state is not an exact terminal snapshot',
          ),
        );
        return;
      }
      const parsed = parseTerminalSnapshot(
        normalized.snapshot,
        this.terminalContext(channel),
      );
      if (!parsed.ok) {
        this.failTerminal(channel, parsed.error);
        return;
      }
      const failure = this.applyTerminalSnapshot(
        channel,
        parsed.value,
        parseEscalation(message['escalation']) ?? undefined,
      );
      if (failure !== null) this.failTerminal(channel, failure);
      return;
    }
    if (kind === 'stage-exit') {
      const operationId = String(message['operationId'] ?? '');
      this.trace({
        t: 'stage-final',
        operationId,
        stage: message['stageIndex'] ?? null,
        exitCode: message['exitCode'] ?? null,
        signal: message['signal'] ?? null,
      });
      const channel = this.operations.get(operationId);
      if (channel === undefined || channel.pipeline === null) {
        this.trace({
          t: 'stage-final-drop',
          operationId,
          stage: message['stageIndex'] ?? null,
          reason: channel === undefined ? 'no-channel' : 'no-pipeline',
        });
        return;
      }
      const stageCount = channel.pipeline.config.stages.length;
      const parsed = parsePipelineStageExit(
        message,
        stageCount,
        this.capabilities().pipelineStageDeadlines === 1,
      );
      if (!parsed.ok) {
        this.trace({
          t: 'stage-final-drop',
          operationId,
          stage: message['stageIndex'] ?? null,
          reason: 'invalid',
          code: parsed.error.code,
        });
        this.failPipeline(channel, parsed.error);
        return;
      }
      const previous = channel.pipeline.stageExits.get(parsed.value.stageIndex);
      if (previous !== undefined) {
        if (!sameStageExit(previous, parsed.value)) {
          this.trace({
            t: 'stage-final-drop',
            operationId,
            stage: parsed.value.stageIndex,
            reason: 'changed',
          });
          this.failPipeline(
            channel,
            pipelineProtocolError(
              'PROTOCOL_VIOLATION',
              'stage-exit changed a previously reported fact',
            ),
          );
        } else {
          this.trace({
            t: 'stage-final-drop',
            operationId,
            stage: parsed.value.stageIndex,
            reason: 'replay',
          });
        }
        return;
      }
      channel.pipeline.stageExits.set(parsed.value.stageIndex, parsed.value);
      if (channel.pipeline.launchDecided) {
        // A live target whose decision is still owed stays retained; the
        // dependency pass delivers the decision first. Ordinary and consumer
        // exits deliver immediately.
        if (
          !this.blockedLiveTargetExits(channel.pipeline).has(
            parsed.value.stageIndex,
          )
        )
          this.deliverStageExit(channel, parsed.value);
        else
          this.trace({
            t: 'stage-final-retained',
            operationId,
            stage: parsed.value.stageIndex,
            reason: 'blocked-live-target',
          });
        this.deliverEligibleConsumerFacts(channel);
      } else {
        this.trace({
          t: 'stage-final-deferred',
          operationId,
          stage: parsed.value.stageIndex,
          reason: 'launch-undecided',
        });
        // Hold timely facts until the launch decision is known; never lose one.
        this.enqueuePendingEvent(channel, {
          k: 'stage-exit',
          fact: parsed.value,
        });
      }
      return;
    }
    if (PIPELINE_CONSUMER_KINDS.has(kind)) {
      const operationId = String(message['operationId'] ?? '');
      this.trace({
        t: 'consumer-fact',
        operationId,
        kind,
        edge: message['edgeIndex'] ?? null,
        sequence: message['sequence'] ?? null,
        stage: message['stageIndex'] ?? null,
        revision: message['revision'] ?? null,
        status: message['status'] ?? null,
      });
      const channel = this.operations.get(operationId);
      if (channel === undefined || channel.pipeline === null) {
        this.trace({
          t: 'consumer-fact-drop',
          operationId,
          kind,
          reason: channel === undefined ? 'no-channel' : 'no-pipeline',
        });
        return;
      }
      if (channel.pipeline.completion !== 'consumer') {
        this.trace({
          t: 'consumer-fact-drop',
          operationId,
          kind,
          reason: 'strict-operation',
        });
        this.failPipeline(
          channel,
          pipelineProtocolError(
            'PROTOCOL_VIOLATION',
            'consumer facts arrived for a strict operation',
          ),
        );
        return;
      }
      const payload = this.consumerPayload(message);
      if (payload === null) {
        this.trace({
          t: 'consumer-fact-drop',
          operationId,
          kind,
          reason: 'unmappable-error',
        });
        this.failPipeline(
          channel,
          pipelineProtocolError(
            'PROTOCOL_VIOLATION',
            'the consumer fact carried an unmappable native error',
          ),
        );
        return;
      }
      const parsed = parsePipelineConsumerFact(payload, {
        operationId,
        stageCount: channel.pipeline.config.stages.length,
      });
      if (!parsed.ok) {
        this.trace({
          t: 'consumer-fact-drop',
          operationId,
          kind,
          reason: 'invalid',
          code: parsed.error.code,
        });
        this.failPipeline(channel, parsed.error);
        return;
      }
      const ledger = channel.pipeline.consumerLedger;
      if (ledger === null) {
        this.trace({
          t: 'consumer-fact-drop',
          operationId,
          kind,
          reason: 'no-ledger',
        });
        return;
      }
      const accepted = ledger.accept(parsed.value);
      if (!accepted.ok) {
        this.trace({
          t: 'consumer-fact-drop',
          operationId,
          kind,
          reason: 'ledger-refused',
          code: accepted.error.code,
        });
        this.failPipeline(channel, accepted.error);
        return;
      }
      // Identical facts and stale stop revisions are idempotent observations.
      // A repeated decision or stop is still a chance to reconsider a retained
      // dependency that an earlier arrival could not deliver.
      if (!accepted.value.changed) {
        this.trace({
          t: 'consumer-fact-drop',
          operationId,
          kind,
          reason: 'replay',
        });
        if (
          channel.pipeline.launchDecided &&
          (parsed.value.kind === 'retirement' ||
            parsed.value.kind === 'retirement-stop')
        )
          this.deliverEligibleConsumerFacts(channel);
        return;
      }
      if (!channel.pipeline.launchDecided) {
        this.trace({
          t: 'consumer-fact-deferred',
          operationId,
          kind,
          reason: 'launch-undecided',
        });
        this.enqueuePendingEvent(channel, {
          k: 'consumer',
          fact: parsed.value,
        });
        return;
      }
      if (
        parsed.value.kind === 'retirement' ||
        parsed.value.kind === 'retirement-stop'
      ) {
        // The dependency pass withholds these while full launch proof or the
        // actual consumer raw exit is still missing.
        this.deliverEligibleConsumerFacts(channel);
        return;
      }
      this.deliverConsumerFact(channel, parsed.value);
      return;
    }
    if (kind === 'deadline') {
      const operationId = String(message['operationId'] ?? '');
      const channel = this.operations.get(operationId);
      if (channel === undefined) return;
      if (channel.terminalMode !== null) {
        this.observeTerminalDeadline(channel, message);
        return;
      }
      if (channel.pipeline === null) {
        channel.onDeadline(Number(message['atNativeMs'] ?? 0));
        return;
      }
      const stageDeadlines = this.capabilities().pipelineStageDeadlines === 1;
      let fact: PipelineDeadlineFact | null;
      if (stageDeadlines) {
        fact = parsePipelineDeadlineFact(
          message,
          channel.pipeline.config.stages.map((stage) => stage.deadlineNativeMs),
        );
      } else {
        // A legacy graph deadline carries only the observation time; the
        // acknowledged graph bound is the scheduled fact for that decision.
        const atNativeMs = exactCount(message['atNativeMs']);
        fact =
          atNativeMs === null
            ? null
            : Object.freeze({
                source: 'graph' as const,
                stageIndices: Object.freeze([]),
                deadlineNativeMs: channel.pipeline.graphDeadlineNativeMs,
                atNativeMs,
              });
      }
      if (fact === null) {
        this.failPipeline(
          channel,
          pipelineProtocolError(
            'PROTOCOL_VIOLATION',
            'the pipeline deadline status is invalid',
          ),
        );
        return;
      }
      const changed = this.acceptPipelineDeadline(channel, fact);
      if (changed !== null) this.failPipeline(channel, changed);
      return;
    }
    if (kind === 'exit') {
      const operationId = String(message['operationId'] ?? '');
      const channel = this.operations.get(operationId);
      if (channel === undefined) return;
      if (channel.terminalMode !== null) {
        this.observeTerminalExit(channel, message);
        return;
      }
      if (channel.exitMerged) {
        return;
      }
      if (channel.pipeline !== null) {
        // A final exit that arrives before the spawn decision is held, not
        // lost, and never validated against an empty launch set.
        if (channel.pipeline.deferredExit === null) {
          channel.pipeline.deferredExit = message;
        }
        this.resolvePipelineExit(channel);
        return;
      }
      channel.exitMerged = true;
      if (message['terminated'] !== true) this.naturalExits.add(channel);
      const exitCode = message['exitCode'] ?? null;
      const signal = message['signal'] ?? null;
      const coreDump = message['coreDump'] ?? null;
      if (
        // The pre-migration Unix frame nested its fact under `exited` or
        // `signaled`, which the old handler read as a clean zero exit. Refuse
        // that shape rather than report a process that never said how it died.
        'exited' in message ||
        'signaled' in message ||
        (exitCode !== null &&
          (typeof exitCode !== 'number' || !Number.isSafeInteger(exitCode))) ||
        (signal !== null &&
          (typeof signal !== 'string' ||
            signal.startsWith('signal:') ||
            signal.includes('+'))) ||
        (coreDump !== null && typeof coreDump !== 'boolean') ||
        (signal !== null && coreDump === null)
      ) {
        channel.onFailure(
          error('PROTOCOL_VIOLATION', 'running', 'the exit frame is not exact'),
        );
        return;
      }
      channel.onExit({
        exitCode: exitCode as number | null,
        signal,
        ...(coreDump === null ? {} : { coreDump }),
        atNativeMs: Number(message['atNativeMs'] ?? 0),
        certainty: 'proved',
      });
      return;
    }
  }

  private stdinStreamNumber(channel: OperationChannel): number | null {
    return channel.pipeline === null
      ? (channel.streams.stdin?.streamNumber ?? null)
      : (channel.pipeline.streams.exposed.stdin?.streamNumber ?? null);
  }

  private pipelineReader(
    channel: OperationChannel,
    streamNumber: number,
  ): PipelineReader | null {
    return channel.pipeline?.readers.get(streamNumber) ?? null;
  }

  /** Report one pipeline protocol failure at most once; never fabricate ends. */
  private failPipeline(
    channel: OperationChannel,
    reason: OperationError,
  ): void {
    const pipeline = channel.pipeline;
    if (pipeline === null || pipeline.failureReported) return;
    pipeline.failureReported = true;
    for (const reader of pipeline.readers.values()) reader.intakeStopped = true;
    pipeline.onFailure(reason);
  }

  /**
   * Validate one consumer terminal record completely in staged state, then
   * commit facts, callbacks and cleanup proof only when the whole record holds.
   */
  private applyConsumerTerminalRecord(
    channel: OperationChannel,
    record: Record<string, unknown>,
  ): OperationError | null {
    const pipeline = channel.pipeline;
    if (pipeline === null) return null;
    const stageCount = pipeline.config.stages.length;
    const context = { operationId: channel.operationId, stageCount };
    const fail = (text: string) =>
      pipelineProtocolError('PROTOCOL_VIOLATION', text);
    const stageDeadlines = this.capabilities().pipelineStageDeadlines === 1;

    if (!exactConsumerCleanup(record['cleanup']))
      return fail('the consumer terminal cleanup is not an exact fact');
    if (record['consumer'] === undefined || record['consumer'] === null)
      return fail('a consumer terminal record needs a consumer snapshot');
    const normalized = consumerSnapshotWithoutRawErrors(record['consumer']);
    if (normalized === null)
      return fail('the consumer snapshot carried an unmappable native error');
    const snapshot = parsePipelineConsumerSnapshot(normalized, context);
    if (!snapshot.ok) return snapshot.error;

    const temporary = new PipelineConsumerLedger(context);
    const retained = pipeline.consumerLedger;
    if (retained !== null) {
      const seeded = temporary.replay(retained.snapshot());
      if (!seeded.ok) return seeded.error;
    }
    const merged = temporary.replay(snapshot.value);
    if (!merged.ok) return merged.error;
    const next = temporary.snapshot();

    let stagedDeadline: PipelineDeadlineFact | null = null;
    if (
      stageDeadlines &&
      record['deadline'] !== undefined &&
      record['deadline'] !== null
    ) {
      const fact = parsePipelineDeadlineFact(
        record['deadline'],
        pipeline.config.stages.map((stage) => stage.deadlineNativeMs),
      );
      if (fact === null)
        return fail('the terminal record carried an invalid deadline fact');
      if (pipeline.deadlineFact !== null) {
        if (!samePipelineDeadlineFact(pipeline.deadlineFact, fact))
          return fail('a repeated deadline decision changed');
      } else {
        stagedDeadline = fact;
      }
    }

    const rawRows = record['stages'];
    if (!Array.isArray(rawRows) || rawRows.length !== stageCount)
      return fail('the terminal record has no exact stage row set');
    const stagedExits = new Map(pipeline.stageExits);
    const launched = new Set(pipeline.launched);
    for (let index = 0; index < rawRows.length; index += 1) {
      const row = rawRows[index];
      if (
        typeof row !== 'object' ||
        row === null ||
        Array.isArray(row) ||
        (row as Record<string, unknown>)['index'] !== index
      )
        return fail('terminal stage rows are not contiguous');
      const fields = row as Record<string, unknown>;
      const isLaunched = fields['launched'];
      const terminated = fields['terminated'];
      const timedOut = fields['timedOut'];
      const certainty = fields['certainty'];
      // A managed POSIX stop is a proved signal death, never a faked exit.
      const signal = fields['signal'];
      if (
        typeof isLaunched !== 'boolean' ||
        typeof terminated !== 'boolean' ||
        typeof timedOut !== 'boolean' ||
        (signal !== null && typeof signal !== 'string')
      )
        return fail('a terminal stage row is not an exact fact');
      if (certainty !== 'proved' && certainty !== 'uncertain')
        return fail('a terminal stage row has an invalid certainty');
      const existing = stagedExits.get(index);
      const knownLaunch = pipeline.launchFacts?.find(
        (fact) => fact.stageIndex === index,
      );
      if (knownLaunch !== undefined) {
        if (isLaunched && knownLaunch.state !== 'launched')
          return fail('a terminal stage row contradicts the launch decision');
        if (!isLaunched && knownLaunch.state === 'launched')
          return fail('a terminal stage row drops a launched stage');
      }
      if (!isLaunched && pipeline.launched.has(index))
        return fail('a terminal stage row drops a recovered launch fact');
      if (!isLaunched) {
        if (existing !== undefined)
          return fail('a terminal stage row contradicts a landed exit');
        continue;
      }
      launched.add(index);
      const exitCode = fields['exitCode'];
      const atNativeMs = fields['atNativeMs'];
      if ((exitCode === null && signal === null) || atNativeMs === null) {
        if (record['stagesComplete'] === true)
          return fail('a complete terminal record has an unobserved exit');
        continue;
      }
      const parsed = parsePipelineStageExit(
        {
          stageIndex: index,
          exitCode,
          signal,
          coreDump: fields['coreDump'],
          atNativeMs,
          certainty,
          terminated,
          timedOut,
        },
        stageCount,
        stageDeadlines,
      );
      if (!parsed.ok) return parsed.error;
      if (existing !== undefined) {
        if (!sameStageExit(existing, parsed.value))
          return fail('a terminal stage row changed a retained exit');
        continue;
      }
      stagedExits.set(index, parsed.value);
    }

    const rowsComplete = rawRows.every(
      (row) => (row as Record<string, unknown>)['launched'] === true,
    );
    if (pipeline.launchComplete && !rowsComplete)
      return fail('the terminal record cannot unprove a complete launch');
    const launchComplete = pipeline.launchComplete || rowsComplete;

    let stagedFinal: NonNullable<PipelineChannel['finalExit']> | null = null;
    if (record['stagesComplete'] === true) {
      const finalRow = rawRows[stageCount - 1] as Record<string, unknown>;
      const validated = validatePipelineFinalExit(
        {
          stagesComplete: true,
          exitCode: finalRow['exitCode'] ?? null,
          signal: finalRow['signal'] ?? null,
          atNativeMs: finalRow['atNativeMs'],
        },
        stageCount,
        launched,
        stagedExits,
      );
      if (!validated.ok) return validated.error;
      if (pipeline.finalExit !== null) {
        const known = pipeline.finalExit;
        if (
          known.exitCode !== validated.value.exitCode ||
          known.signal !== validated.value.signal ||
          known.atNativeMs !== validated.value.atNativeMs
        )
          return fail('the terminal record changed the delivered final exit');
      } else {
        stagedFinal = validated.value;
      }
    } else if (pipeline.finalExit !== null) {
      return fail('the terminal record cannot unprove a delivered final exit');
    }

    const cleanupFacts = mapCleanupFacts(
      record['cleanup'],
      channel.operationId,
      this.workerCleanupScope,
      record['descendants'],
    );

    // Reconstruct delivery from every validated retained-but-undelivered fact,
    // not only newly recovered rows. A decision precedes the live-target exit it
    // explains, while ordinary exits and edge proofs stay ahead of it. The plan
    // is built and bounded before any state changes, so a rejected record
    // commits nothing.
    const built = this.consumerDeliveryPlan(
      pipeline,
      next,
      stagedExits,
      launchComplete,
    );
    if (!built.ok) return built.error;
    const plan = built.plan;

    pipeline.consumerLedger = temporary;
    if (stagedDeadline !== null) {
      pipeline.deadlineFact = stagedDeadline;
      pipeline.onDeadline(stagedDeadline);
    }
    for (const index of launched) pipeline.launched.add(index);
    pipeline.launchComplete = launchComplete;
    for (const [index, fact] of stagedExits)
      pipeline.stageExits.set(index, fact);
    if (pipeline.launchFacts === null && rowsComplete) {
      // A dropped spawn answer still has proved launch rows; publish them before
      // any recovered retirement callback, never rewriting a known decision.
      const facts: PipelineStageLaunchFact[] = rawRows.map((_row, index) => ({
        stageIndex: index,
        state: 'launched',
        error: null,
      }));
      pipeline.launchFacts = facts;
      if (pipeline.onStageLaunch !== undefined)
        for (const fact of facts) pipeline.onStageLaunch(fact);
    }
    const cleanup = this.withByteCleanup(channel, cleanupFacts);

    if (pipeline.launchDecided) {
      for (const event of plan) {
        if (event.k === 'stage-exit')
          this.deliverStageExit(channel, event.fact);
        else this.deliverConsumerFact(channel, event.fact);
      }
    } else {
      pipeline.pendingEvents.splice(0, pipeline.pendingEvents.length, ...plan);
    }
    if (stagedFinal !== null) {
      pipeline.deferredExit = null;
      this.deliverFinalExit(channel, stagedFinal);
    }
    channel.terminal = true;
    channel.cleanup = cleanup;
    if (channel.referenceBytes === null)
      this.applyStdinFacts(channel, record['stdin']);
    channel.onCleanup(channel.cleanup);
    return null;
  }

  /**
   * Map one raw relay error before parsing the fact; an unmappable error is
   * itself a protocol failure rather than a fabricated structured error.
   */
  private consumerPayload(
    message: Record<string, unknown>,
  ): Record<string, unknown> | null {
    const raw = message['error'];
    if (raw === undefined || raw === null) return message;
    const mapped = mapConsumerError(
      raw,
      'The native relay reported a failure.',
    );
    return mapped === null ? null : { ...message, error: mapped };
  }

  /**
   * Publish one deadline decision at most once. Identical repetitions are
   * idempotent; a changed fact is a protocol failure and never a second event.
   */
  private acceptPipelineDeadline(
    channel: OperationChannel,
    fact: PipelineDeadlineFact,
  ): OperationError | null {
    const pipeline = channel.pipeline;
    if (pipeline === null) return null;
    const previous = pipeline.deadlineFact;
    if (previous !== null) {
      return samePipelineDeadlineFact(previous, fact)
        ? null
        : pipelineProtocolError(
            'PROTOCOL_VIOLATION',
            'the deadline decision changed after publication',
          );
    }
    pipeline.deadlineFact = fact;
    pipeline.onDeadline(fact);
    return null;
  }

  private armReaderEof(
    channel: OperationChannel,
    reader: PipelineReader,
    delayMs: number = EOF_DRAIN_MS,
  ): void {
    if (reader.eofTimer !== null) return;
    const timer = setTimeout(() => {
      reader.eofTimer = null;
      this.dispatchPipelineFence(
        channel,
        reader,
        reader.fence.maybeEmitEof(this.nativeNow()),
      );
    }, delayMs);
    timer.unref();
    reader.eofTimer = timer;
  }

  private clearReaderEof(reader: PipelineReader): void {
    if (reader.eofTimer !== null) {
      clearTimeout(reader.eofTimer);
      reader.eofTimer = null;
    }
  }

  private dispatchPipelineFence(
    channel: OperationChannel,
    reader: PipelineReader,
    events: EofEvent[],
  ): void {
    const pipeline = channel.pipeline;
    if (pipeline === null) return;
    for (const event of events) {
      if (event.kind === 'failure') {
        pipeline.onFailure(event.error);
        continue;
      }
      if (reader.ended) {
        this.trace({
          t: 'eof-drop',
          stream: reader.streamNumber,
          reason: 'ended',
        });
        continue;
      }
      reader.ended = true;
      this.clearReaderEof(reader);
      if (event.kind === 'eof') {
        pipeline.onProducerEnd(reader.streamNumber, {
          kind: 'eof',
          finalOffset: event.finalOffset,
        });
      } else {
        pipeline.onProducerEnd(reader.streamNumber, {
          kind: 'forced-close',
          observedOffset: event.observedOffset,
          cause: event.cause,
        });
      }
      this.trace({
        t: 'eof-applied',
        stream: reader.streamNumber,
        kind: event.kind,
        offset: event.kind === 'eof' ? event.finalOffset : event.observedOffset,
      });
    }
  }

  private channelForStream(streamNumber: number): OperationChannel | null {
    for (const channel of this.operations.values()) {
      const streams = channel.streams;
      if (channel.terminalMode !== null) {
        const allocation = channel.terminalMode.allocation;
        if (
          allocation.input.streamNumber === streamNumber ||
          allocation.output.streamNumber === streamNumber
        )
          return channel;
        continue;
      }
      if (channel.pipeline !== null) {
        if (
          channel.pipeline.readers.has(streamNumber) ||
          channel.pipeline.streams.exposed.stdin?.streamNumber === streamNumber
        ) {
          return channel;
        }
        continue;
      }
      if (
        streams.stdout.streamNumber === streamNumber ||
        streams.stderr.streamNumber === streamNumber ||
        streams.stdin?.streamNumber === streamNumber
      ) {
        return channel;
      }
    }
    return null;
  }

  private directionForStream(
    channel: OperationChannel,
    streamNumber: number,
  ): 'stdout' | 'stderr' | null {
    if (channel.terminalMode !== null) {
      return channel.terminalMode.allocation.output.streamNumber ===
        streamNumber
        ? 'stdout'
        : null;
    }
    if (channel.pipeline !== null) {
      return channel.pipeline.readers.get(streamNumber)?.direction ?? null;
    }
    if (channel.streams.stdout.streamNumber === streamNumber) {
      return 'stdout';
    }
    if (channel.streams.stderr.streamNumber === streamNumber) {
      return 'stderr';
    }
    return null;
  }

  private request(
    requestId: string,
    payload: Record<string, unknown>,
    deadlineNativeMs?: number,
    capMs = this.options.controlTimeoutMs ?? CONTROL_TIMEOUT_MS,
  ): Promise<Record<string, unknown>> {
    return new Promise((resolve, reject) => {
      const kind =
        typeof payload['kind'] === 'string' ? payload['kind'] : 'control';
      let settled = false;
      let sent = false;
      const settleOk = (value: Record<string, unknown>): void => {
        if (settled) return;
        settled = true;
        const pending = this.pending.get(requestId);
        if (pending !== undefined) {
          clearTimeout(pending.timer);
          this.pending.delete(requestId);
        }
        resolve(value);
      };
      const settleErr = (reason: OperationError): void => {
        if (settled) return;
        settled = true;
        const pending = this.pending.get(requestId);
        if (pending !== undefined) {
          clearTimeout(pending.timer);
          this.pending.delete(requestId);
        }
        reject(reason);
      };
      const settleBound = (): void => {
        if (bound === 'control-cap') {
          settleErr(silentControlCapError(kind));
          return;
        }
        settleErr(
          sent ? silentControlDeadlineError() : silentControlNotSentError(),
        );
      };
      const now0 = this.nativeNow();
      if (deadlineNativeMs !== undefined && deadlineNativeMs <= now0) {
        settleErr(silentControlNotSentError());
        return;
      }
      const { wakeAt, bound } = planControlWait({
        now: now0,
        deadlineNativeMs,
        capMs,
      });
      const arm = (): void => {
        if (settled) return;
        const now = this.nativeNow();
        if (now >= wakeAt) {
          settleBound();
          return;
        }
        const timer = setTimeout(
          () => {
            if (settled) return;
            if (this.nativeNow() < wakeAt) {
              // Early wake: keep the request pending and re-arm for the remainder.
              arm();
              return;
            }
            settleBound();
          },
          Math.max(1, wakeAt - now),
        );
        const existing = this.pending.get(requestId);
        if (existing !== undefined) {
          clearTimeout(existing.timer);
          existing.timer = timer;
        } else {
          this.pending.set(requestId, {
            resolve: settleOk,
            reject: settleErr,
            timer,
          });
        }
      };
      arm();
      if (settled) return;
      try {
        this.controlConnection().write(
          FRAME_TYPE.STATUS,
          'out',
          0,
          0,
          Buffer.from(JSON.stringify(payload)),
        );
        sent = true;
      } catch (cause) {
        const pending = this.pending.get(requestId);
        if (pending !== undefined) {
          clearTimeout(pending.timer);
          this.pending.delete(requestId);
        }
        settled = true;
        reject(
          isOperationError(cause)
            ? cause
            : error('NATIVE_ERROR', 'launch', String(cause)),
        );
      }
    });
  }

  private waitFor(
    requestId: string,
    deadline: number,
    kind: string,
  ): Promise<Record<string, unknown>> {
    return new Promise((resolve, reject) => {
      const timer = setTimeout(
        () => {
          this.pending.delete(requestId);
          reject(
            error('NATIVE_ERROR', 'running', `worker did not answer ${kind}`),
          );
        },
        Math.max(1, deadline - this.nativeNow()),
      );
      this.pending.set(requestId, { resolve, reject, timer });
    });
  }

  private settle(requestId: string, message: Record<string, unknown>): void {
    const pending = this.pending.get(requestId);
    if (pending === undefined) {
      return;
    }
    clearTimeout(pending.timer);
    this.pending.delete(requestId);
    pending.resolve(message);
  }

  private failAll(
    reason: OperationError,
    role: 'control' | 'data' = 'control',
    sourceClosed = false,
  ): void {
    this.pipeAdapter?.workerFailed(reason);
    this.trace({
      t: 'failAll',
      role,
      code: reason.code,
      message: reason.message,
    });
    for (const pending of this.pending.values()) {
      clearTimeout(pending.timer);
      pending.reject(reason);
    }
    this.pending.clear();
    for (const waiter of this.releaseWaiters.values()) {
      clearTimeout(waiter.timer);
      waiter.reject(reason);
    }
    this.releaseWaiters.clear();
    for (const waiter of this.queryWaiters.values()) {
      clearTimeout(waiter.timer);
      waiter.resolve({ cleanup: null });
    }
    this.queryWaiters.clear();
    if (sourceClosed && role === 'control') {
      for (const { pipeline } of this.operations.values()) {
        if (pipeline?.onConsumerControlLost === undefined) continue;
        // A spawn acknowledgement may still be releasing already parsed facts.
        if (pipeline.launchDecided) pipeline.onConsumerControlLost(reason);
        else pipeline.pendingConsumerControlLoss = reason;
      }
    }
    if (this.intentionalClose) {
      return;
    }
    for (const channel of this.operations.values()) {
      if (channel.referenceBytes !== null) channel.referenceBytes.stop();
      if (role === 'data' && channel.referenceBytes === null) {
        if (channel.terminalMode !== null) {
          this.dispatchFenceEvents(
            channel,
            'stdout',
            channel.terminalMode.fence.noteDataClosed(this.nativeNow()),
          );
        } else if (channel.pipeline !== null) {
          for (const reader of channel.pipeline.readers.values()) {
            this.dispatchPipelineFence(
              channel,
              reader,
              reader.fence.noteDataClosed(this.nativeNow()),
            );
          }
        } else {
          for (const direction of ['stdout', 'stderr'] as const) {
            this.dispatchFenceEvents(
              channel,
              direction,
              channel.fences[direction].noteDataClosed(this.nativeNow()),
            );
          }
        }
      }
      // Byte/pipeline channels always surface transport loss. An accepted
      // terminal record with proved cleanup does not. An accepted but still
      // unproved record cannot finish once the worker is gone — deliver the
      // generic failure only on control loss (or equivalent worker loss). A
      // data-only close keeps the fence path above so a healthy control lane
      // can still prove cleanup.
      if (!channel.terminal) {
        channel.onFailure(reason);
      } else if (
        !(channel.cleanup.complete && channel.cleanup.certainty === 'proved') &&
        role === 'control'
      ) {
        channel.onFailure(reason);
      }
    }
  }

  private requireLive(claim: LaunchClaim): void {
    const state = claim as ClaimState;
    if (state.revoked || claim.revoked) {
      throw state.error ?? error('SESSION_RESET', 'launch', 'claim revoked');
    }
  }

  private requireChannel(claim: LaunchClaim): OperationChannel {
    const channel = this.operations.get(claim.operationId);
    if (channel === undefined) {
      throw error('OPERATION_UNKNOWN', 'write', 'operation is not running');
    }
    return channel;
  }
}

/**
 * One transport write or read failure, classified. A reset, a broken pipe or a
 * refused write to a dead worker is the connection going away, which is the
 * same fact the close handler states; anything else stays a transport error.
 */
function transportFailure(cause: unknown): OperationError {
  const code = (cause as { code?: unknown }).code;
  if (
    code === 'NATIVE_HANDLE_STALE' ||
    code === 'ECONNRESET' ||
    code === 'EPIPE' ||
    code === 'ECONNABORTED' ||
    code === 'ERR_STREAM_DESTROYED'
  )
    return error('NATIVE_HANDLE_STALE', 'running', 'worker connection closed');
  return error(
    'NATIVE_ERROR',
    'running',
    cause instanceof Error ? cause.message : String(cause),
  );
}

function abortReason(signal: AbortSignal): OperationError {
  const reason = signal.reason;
  if (
    typeof reason === 'object' &&
    reason !== null &&
    'code' in reason &&
    'phase' in reason &&
    'message' in reason
  ) {
    return { ...(reason as OperationError), certainty: 'proved' };
  }
  return error('SESSION_RESET', 'admission', 'the owning lease was revoked');
}

export function createNativeProcessBackend(
  options: NativeBackendOptions,
): NativeProcessBackend {
  return new NativeProcessBackend(options);
}

/** Exposed for the reviewer: the backend's frame capabilities, not a launch. */
export function nativeBackendSnapshot(bootstrap: OwnershipBootstrap | null): {
  build: OwnershipBootstrap['build'] | null;
  snapshot: OwnershipSnapshot | null;
} {
  return { build: bootstrap?.build ?? null, snapshot: null };
}
