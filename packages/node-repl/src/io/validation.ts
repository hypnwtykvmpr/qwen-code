/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Bounded, pure structural validation for the managed-I/O contract shapes.
 *
 * Caller obligations:
 * - Supply the effective bounds in `StructuralLimits`. They are configured
 *   values, not defaults or universal maxima, and an over-bound container is
 *   rejected before its elements are inspected.
 * - Perform admission, request-ID age, deduplication, ownership, generation,
 *   worker-incarnation, and lifecycle decisions in the broker. Nothing here
 *   reads a clock, mutates input, grants replay authority, or orders those
 *   decisions.
 * - Treat a successful result as a structural statement only. It does not
 *   prove that a referenced operation, session, or artifact exists.
 *
 * These functions only inspect shape, type, and declared value sets. They never
 * interpret textual content, inspect people, or decide whether work may run.
 */

import { CAPABILITY_NAMES, ERROR_CODES } from './types.js';
import type {
  ArtifactOrigin,
  ArtifactReceipt,
  BoundedOutput,
  ByteCounters,
  ExactU64,
  GapPage,
  OperationError,
  Owner,
  RenderMode,
  ResponseMetadata,
  ResponseSessionContext,
  RetryTimestamp,
  SessionState,
  StreamDirection,
  StreamSelector,
  StreamTarget,
  TimingCoverage,
} from './types.js';

export const EXACT_U64_MAX = 9_007_199_254_740_991;

/** The declared error for an input beyond the exact unsigned 64-bit range. */
export const EXACT_U64_OVERFLOW = 'STREAM_OFFSET_OVERFLOW' as const;

const ERROR_CODE_SET: ReadonlySet<string> = new Set(ERROR_CODES);

const CAPABILITY_NAME_SET: ReadonlySet<string> = new Set(CAPABILITY_NAMES);

const SESSION_STATES: ReadonlySet<string> = new Set([
  'open',
  'expired',
  'closed',
]);

const STREAM_DIRECTIONS: ReadonlySet<string> = new Set(['in', 'out']);

const OUTPUT_DISPOSITIONS: ReadonlySet<string> = new Set([
  'complete',
  'preview-truncated',
  'discarded',
  'partial',
]);

const RENDER_MODES: ReadonlySet<string> = new Set(['raw', 'lines']);

const TIMING_STATES: ReadonlySet<string> = new Set([
  'complete',
  'partial',
  'unavailable',
]);

const TIMING_REASONS: ReadonlySet<string> = new Set([
  'disabled',
  'not-captured',
  'missing-sidecar',
  'budget-exhausted',
  'retention',
  'binary',
  'terminal',
  'native-copy',
]);

const CLEANUP_SCOPES: ReadonlySet<string> = new Set([
  'job',
  'cgroup',
  'process-group',
]);

const ERROR_PHASES: ReadonlySet<string> = new Set([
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

const ISO8601_PATTERN =
  /^\d{4}-\d{2}-\d{2}[Tt]\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?(?:[Zz]|[+-]\d{2}:\d{2})$/;

const RFC3339_UTC_PATTERN =
  /^\d{4}-\d{2}-\d{2}[Tt]\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?[Zz]$/;

/**
 * Effective container bounds supplied by the calling broker. They are not
 * defaults or product maxima; the broker passes the values it actually
 * enforces for the current request or installation configuration.
 */
export interface StructuralLimits {
  readonly maxPreviewStreams: number;
  readonly maxGapRanges: number;
  readonly maxAlternatives: number;
}

type JsonObject = Record<string, unknown>;

type PartialOutput = NonNullable<OperationError['partialOutput']>;
type OperationCleanup = NonNullable<OperationError['cleanup']>;
type ArtifactDigest = NonNullable<ArtifactReceipt['digest']>;

export function isPlainObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function asShape<T>(value: unknown): Partial<T> {
  return value as unknown as Partial<T>;
}

function hasOwn(value: JsonObject, key: string): boolean {
  return Object.prototype.hasOwnProperty.call(value, key);
}

function isNonEmptyString(value: unknown): value is string {
  return typeof value === 'string' && value.length > 0;
}

function isOpaque(value: unknown): value is string {
  return typeof value === 'string';
}

export function isExactInteger(
  value: unknown,
  min = 0,
  max = EXACT_U64_MAX,
): value is number {
  return (
    typeof value === 'number' &&
    Number.isSafeInteger(value) &&
    value >= min &&
    value <= max
  );
}

export function isExactU64(value: unknown): value is ExactU64 {
  return isExactInteger(value, 0, EXACT_U64_MAX);
}

/**
 * Accepts an exact integer number or a non-negative decimal string, as allowed
 * for input offsets and counts. Out-of-range values are refused, never rounded.
 */
export function parseExactU64Input(value: unknown): ExactU64 | null {
  if (typeof value === 'number') {
    return isExactU64(value) ? value : null;
  }
  if (typeof value !== 'string' || !/^[0-9]+$/.test(value)) {
    return null;
  }
  const parsed = Number(value);
  return isExactU64(parsed) ? parsed : null;
}

/**
 * True when the value is a well-formed non-negative integer beyond the exact
 * unsigned 64-bit input range, as distinct from a malformed value.
 */
export function isExactU64Overflow(value: unknown): boolean {
  if (typeof value === 'number')
    return Number.isFinite(value) && value > EXACT_U64_MAX;
  if (typeof value !== 'string' || !/^[0-9]+$/.test(value)) return false;
  return Number(value) > EXACT_U64_MAX;
}

/**
 * Accepted request identity forms:
 * - a canonical UUIDv7 text form, whose embedded 48-bit millisecond timestamp
 *   is returned;
 * - `r1.<retryTimestamp>.<random>`, where the timestamp is a canonical
 *   non-negative safe integer and `random` is exactly 32 lowercase hex
 *   characters.
 *
 * This is syntax parsing only. It never reads a clock and never compares the
 * parsed timestamp with retained state; admission owns those decisions.
 */
export const REQUEST_ID_MAX_LENGTH = 52;

const UUID_V7_PATTERN =
  /^([0-9a-f]{8})-([0-9a-f]{4})-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;

const RETRY_ENVELOPE_PATTERN = /^r1\.(0|[1-9][0-9]*)\.([0-9a-f]{32})$/;

export function parseRequestIdTimestamp(value: unknown): RetryTimestamp | null {
  if (typeof value !== 'string' || value.length > REQUEST_ID_MAX_LENGTH) {
    return null;
  }

  const uuid = UUID_V7_PATTERN.exec(value);
  if (uuid !== null) {
    return parseInt(`${uuid[1]}${uuid[2]}`, 16);
  }

  const envelope = RETRY_ENVELOPE_PATTERN.exec(value);
  if (envelope === null) {
    return null;
  }
  const timestamp = Number(envelope[1]);
  return isExactU64(timestamp) ? timestamp : null;
}

export function isRequestId(value: unknown): value is string {
  return parseRequestIdTimestamp(value) !== null;
}
export function isIso8601(value: unknown): value is string {
  return (
    typeof value === 'string' &&
    ISO8601_PATTERN.test(value) &&
    Number.isFinite(Date.parse(value))
  );
}

export function isRfc3339Utc(value: unknown): value is string {
  return (
    typeof value === 'string' &&
    RFC3339_UTC_PATTERN.test(value) &&
    Number.isFinite(Date.parse(value))
  );
}

export function isSessionState(value: unknown): value is SessionState {
  return typeof value === 'string' && SESSION_STATES.has(value);
}

export function isStreamDirection(value: unknown): value is StreamDirection {
  return typeof value === 'string' && STREAM_DIRECTIONS.has(value);
}

export function isRenderMode(value: unknown): value is RenderMode {
  return typeof value === 'string' && RENDER_MODES.has(value);
}

export function isOwner(value: unknown): value is Owner {
  if (!isPlainObject(value)) {
    return false;
  }
  const candidate = asShape<Owner>(value);
  return (
    isNonEmptyString(candidate.hostId) &&
    isNonEmptyString(candidate.brokerInstance) &&
    isNonEmptyString(candidate.sessionId) &&
    isExactInteger(candidate.generation, 1)
  );
}

export function isResponseSessionContext(
  value: unknown,
): value is ResponseSessionContext {
  if (!isPlainObject(value)) {
    return false;
  }
  const candidate = asShape<ResponseSessionContext>(value);
  if (!isOwner(candidate.owner) || !isSessionState(candidate.state)) {
    return false;
  }
  if (candidate.state === 'closed') {
    return candidate.expiresAt === null;
  }
  return isIso8601(candidate.expiresAt);
}

export function isResponseMetadata(value: unknown): value is ResponseMetadata {
  if (!isPlainObject(value)) {
    return false;
  }
  const candidate = asShape<ResponseMetadata>(value);
  return (
    isRfc3339Utc(candidate.serverTime) &&
    typeof candidate.utcOffsetMinutes === 'number' &&
    Number.isSafeInteger(candidate.utcOffsetMinutes) &&
    typeof candidate.visibleText === 'string' &&
    (candidate.session === null || isResponseSessionContext(candidate.session))
  );
}

export function isByteCounters(value: unknown): value is ByteCounters {
  if (!isPlainObject(value)) {
    return false;
  }
  const candidate = asShape<ByteCounters>(value);
  return (
    isExactU64(candidate.accepted) &&
    isExactU64(candidate.written) &&
    (candidate.peerRead === null || isExactU64(candidate.peerRead)) &&
    (candidate.queued === undefined || isExactU64(candidate.queued)) &&
    isExactU64(candidate.retained) &&
    isExactU64(candidate.discarded)
  );
}

function isGapRecord(value: unknown): boolean {
  if (!isPlainObject(value)) {
    return false;
  }
  const candidate = asShape<GapPage['ranges'][number]>(value);
  return (
    isExactU64(candidate.streamNumber) &&
    isStreamDirection(candidate.direction) &&
    isExactU64(candidate.start) &&
    isExactU64(candidate.end) &&
    (candidate.cause === 'lossy-preview' ||
      candidate.cause === 'cancel-discard' ||
      candidate.cause === 'stream-reset')
  );
}

export function isGapPage(
  value: unknown,
  limits: Pick<StructuralLimits, 'maxGapRanges'>,
): value is GapPage {
  if (!isPlainObject(value)) {
    return false;
  }
  const candidate = asShape<GapPage>(value);
  if (!isExactU64(candidate.streamNumber)) {
    return false;
  }
  if (!isStreamDirection(candidate.direction)) {
    return false;
  }
  if (
    !Array.isArray(candidate.ranges) ||
    candidate.ranges.length > limits.maxGapRanges
  ) {
    return false;
  }
  if (!candidate.ranges.every(isGapRecord)) {
    return false;
  }
  return (
    (candidate.nextCursor === null || isOpaque(candidate.nextCursor)) &&
    typeof candidate.truncated === 'boolean' &&
    isExactU64(candidate.retainedRanges)
  );
}

export function isArtifactOrigin(value: unknown): value is ArtifactOrigin {
  if (!isPlainObject(value)) {
    return false;
  }
  const candidate = asShape<ArtifactOrigin>(value);
  if (
    !isRequestId(candidate.requestId) ||
    !isOwner(candidate.owner) ||
    !(
      candidate.workerIncarnation === null ||
      isOpaque(candidate.workerIncarnation)
    ) ||
    !isExactU64(candidate.streamNumber) ||
    candidate.direction !== 'out'
  ) {
    return false;
  }

  if (candidate.kind === 'operation') {
    return (
      isNonEmptyString(candidate.operationId) &&
      (candidate.name === 'stdout' ||
        candidate.name === 'stderr' ||
        candidate.name === 'terminal') &&
      !hasOwn(value, 'endpointId') &&
      !hasOwn(value, 'endpointKind')
    );
  }

  if (candidate.kind === 'endpoint') {
    return (
      isNonEmptyString(candidate.endpointId) &&
      (candidate.endpointKind === 'file-source' ||
        candidate.endpointKind === 'pipe-connection') &&
      !hasOwn(value, 'operationId') &&
      !hasOwn(value, 'name')
    );
  }

  return false;
}

export function isArtifactReceipt(value: unknown): value is ArtifactReceipt {
  if (!isPlainObject(value)) {
    return false;
  }
  const candidate = asShape<ArtifactReceipt>(value);
  if (!isArtifactOrigin(candidate.origin)) {
    return false;
  }
  if (
    !isOpaque(candidate.receiptId) ||
    !isOpaque(candidate.artifactId) ||
    !isOpaque(candidate.hostId) ||
    !isOpaque(candidate.installationId)
  ) {
    return false;
  }
  if (candidate.origin.owner.hostId !== candidate.hostId) {
    return false;
  }
  if (
    !isPlainObject(candidate.byteRange) ||
    candidate.byteRange.start !== 0 ||
    !isExactU64(candidate.byteRange.end)
  ) {
    return false;
  }
  if (
    candidate.state !== 'complete' &&
    candidate.state !== 'partial' &&
    candidate.state !== 'uncertain' &&
    candidate.state !== 'released' &&
    candidate.state !== 'expired'
  ) {
    return false;
  }
  const digestValid =
    candidate.digest === null ||
    (isPlainObject(candidate.digest) &&
      asShape<ArtifactDigest>(candidate.digest).algorithm === 'sha-256' &&
      isOpaque(asShape<ArtifactDigest>(candidate.digest).hex));
  return (
    digestValid &&
    isOpaque(candidate.mediaType) &&
    isOpaque(candidate.localPath) &&
    (candidate.pinnedUntil === null || isIso8601(candidate.pinnedUntil)) &&
    (candidate.expiresAt === null || isIso8601(candidate.expiresAt)) &&
    (candidate.retentionDeadline === null ||
      isExactU64(candidate.retentionDeadline)) &&
    (candidate.retentionDeadline === null) === (candidate.expiresAt === null) &&
    (candidate.releasedAt === null || isIso8601(candidate.releasedAt))
  );
}

export function isTimingCoverage(value: unknown): value is TimingCoverage {
  if (!isPlainObject(value)) {
    return false;
  }
  const candidate = asShape<TimingCoverage>(value);
  return (
    typeof candidate.state === 'string' &&
    TIMING_STATES.has(candidate.state) &&
    (candidate.reason === null ||
      (typeof candidate.reason === 'string' &&
        TIMING_REASONS.has(candidate.reason))) &&
    (candidate.indexedThrough === null ||
      isExactU64(candidate.indexedThrough)) &&
    isExactU64(candidate.retainedRecords) &&
    isExactU64(candidate.retainedBytes) &&
    isExactU64(candidate.residentBytes)
  );
}

function isPreviewStream(value: unknown, limits: StructuralLimits): boolean {
  if (!isPlainObject(value)) {
    return false;
  }
  const candidate = asShape<BoundedOutput['streams'][number]>(value);
  if (
    candidate.name !== 'stdout' &&
    candidate.name !== 'stderr' &&
    candidate.name !== 'terminal'
  ) {
    return false;
  }
  if (!isExactU64(candidate.cursor) || typeof candidate.text !== 'string') {
    return false;
  }
  if (candidate.encoding !== 'utf8' && candidate.encoding !== 'base64') {
    return false;
  }
  if (typeof candidate.truncated !== 'boolean') {
    return false;
  }
  if (
    typeof candidate.disposition !== 'string' ||
    !OUTPUT_DISPOSITIONS.has(candidate.disposition)
  ) {
    return false;
  }
  if (candidate.gaps !== null && !isGapPage(candidate.gaps, limits)) {
    return false;
  }
  if (
    typeof candidate.render !== 'string' ||
    !RENDER_MODES.has(candidate.render)
  ) {
    return false;
  }
  if (candidate.render === 'raw') {
    if (candidate.renderedText !== null) {
      return false;
    }
  } else if (
    typeof candidate.renderedText !== 'string' ||
    candidate.text !== ''
  ) {
    return false;
  }
  if (!isTimingCoverage(candidate.timingCoverage)) {
    return false;
  }
  return !hasOwn(value, 'artifact') || isArtifactReceipt(candidate.artifact);
}

export function isBoundedOutput(
  value: unknown,
  limits: StructuralLimits,
): value is BoundedOutput {
  if (!isPlainObject(value)) {
    return false;
  }
  const candidate = asShape<BoundedOutput>(value);
  if (!Array.isArray(candidate.streams)) {
    return false;
  }
  if (candidate.streams.length > limits.maxPreviewStreams) {
    return false;
  }
  if (!candidate.streams.every((stream) => isPreviewStream(stream, limits))) {
    return false;
  }
  if (!isPlainObject(candidate.budget)) {
    return false;
  }
  const budget = asShape<BoundedOutput['budget']>(candidate.budget);
  return (
    isExactU64(budget.bytes) &&
    typeof budget.estimatedTokens === 'number' &&
    Number.isFinite(budget.estimatedTokens) &&
    budget.estimatedTokens >= 0
  );
}

export function isStreamSelector(value: unknown): value is StreamSelector {
  if (!isPlainObject(value)) {
    return false;
  }
  const candidate = asShape<StreamSelector>(value);
  if (
    !isExactU64(candidate.streamNumber) ||
    !isStreamDirection(candidate.direction)
  ) {
    return false;
  }
  const hasOperation = hasOwn(value, 'operation');
  const hasEndpoint = hasOwn(value, 'endpointId');
  if (hasOperation === hasEndpoint) {
    return false;
  }
  return hasOperation
    ? isNonEmptyString(value['operation'])
    : isNonEmptyString(value['endpointId']);
}

export function isStreamTarget(value: unknown): value is StreamTarget {
  if (!isPlainObject(value)) {
    return false;
  }
  const candidate = asShape<StreamTarget>(value);
  if (candidate.kind === 'stream') {
    return isStreamSelector(candidate.selector) && !hasOwn(value, 'endpointId');
  }
  if (candidate.kind === 'endpoint') {
    return isNonEmptyString(candidate.endpointId) && !hasOwn(value, 'selector');
  }
  return false;
}

export function isOperationError(
  value: unknown,
  limits: Pick<StructuralLimits, 'maxAlternatives'>,
): value is OperationError {
  if (!isPlainObject(value)) {
    return false;
  }
  const candidate = asShape<OperationError>(value);
  if (
    typeof candidate.code !== 'string' ||
    !ERROR_CODE_SET.has(candidate.code) ||
    typeof candidate.phase !== 'string' ||
    !ERROR_PHASES.has(candidate.phase) ||
    typeof candidate.message !== 'string' ||
    typeof candidate.retryable !== 'boolean'
  ) {
    return false;
  }

  if (hasOwn(value, 'retryAfterMs') && !isExactU64(candidate.retryAfterMs)) {
    return false;
  }
  if (hasOwn(value, 'dimension') && !isOpaque(candidate.dimension)) {
    return false;
  }
  if (hasOwn(value, 'scope') && !isOpaque(candidate.scope)) {
    return false;
  }
  if (hasOwn(value, 'hostId') && !isOpaque(candidate.hostId)) {
    return false;
  }
  if (hasOwn(value, 'requestId') && !isRequestId(candidate.requestId)) {
    return false;
  }
  if (hasOwn(value, 'operationId') && !isOpaque(candidate.operationId)) {
    return false;
  }
  if (hasOwn(value, 'streamNumber') && !isExactU64(candidate.streamNumber)) {
    return false;
  }
  if (hasOwn(value, 'endpointId') && !isOpaque(candidate.endpointId)) {
    return false;
  }
  if (hasOwn(value, 'drainId') && !isOpaque(candidate.drainId)) {
    return false;
  }
  if (hasOwn(value, 'capability')) {
    if (
      typeof candidate.capability !== 'string' ||
      !CAPABILITY_NAME_SET.has(candidate.capability)
    ) {
      return false;
    }
  }
  if (hasOwn(value, 'alternatives')) {
    if (
      !Array.isArray(candidate.alternatives) ||
      candidate.alternatives.length > limits.maxAlternatives ||
      !candidate.alternatives.every(isOpaque)
    ) {
      return false;
    }
  }
  if (
    hasOwn(value, 'nativeCode') &&
    typeof candidate.nativeCode !== 'string' &&
    typeof candidate.nativeCode !== 'number'
  ) {
    return false;
  }
  if (
    hasOwn(value, 'certainty') &&
    candidate.certainty !== 'proved' &&
    candidate.certainty !== 'uncertain'
  ) {
    return false;
  }
  if (hasOwn(value, 'partialOutput')) {
    if (!isPlainObject(candidate.partialOutput)) {
      return false;
    }
    const partial = asShape<PartialOutput>(candidate.partialOutput);
    if (
      !isExactU64(partial.retainedBytes) ||
      (hasOwn(candidate.partialOutput, 'artifact') &&
        !isArtifactReceipt(partial.artifact))
    ) {
      return false;
    }
  }
  if (hasOwn(value, 'cleanup')) {
    if (!isPlainObject(candidate.cleanup)) {
      return false;
    }
    const cleanup = asShape<OperationCleanup>(candidate.cleanup);
    if (
      !(
        cleanup.scope === null ||
        (typeof cleanup.scope === 'string' && CLEANUP_SCOPES.has(cleanup.scope))
      ) ||
      typeof cleanup.complete !== 'boolean'
    ) {
      return false;
    }
  }
  if (hasOwn(value, 'nextStep') && !isOpaque(candidate.nextStep)) {
    return false;
  }

  return true;
}

/**
 * Honest shallow envelope seam. `operation`, `status`, and `result` remain
 * unknown: a true result does not claim a fully validated `ToolResult<T>`.
 * The caller must validate nested members against current broker state before
 * use; this module validates only the wrapper, metadata, and error shape.
 */
export interface ToolResultEnvelopeShape {
  readonly ok: boolean;
  readonly response: ResponseMetadata;
  readonly result?: unknown;
  readonly error?: OperationError;
  readonly operation?: unknown;
  readonly status?: unknown;
}

export function isToolResultEnvelope(
  value: unknown,
  limits: StructuralLimits,
): value is ToolResultEnvelopeShape {
  if (!isPlainObject(value)) {
    return false;
  }
  const candidate = asShape<ToolResultEnvelopeShape>(value);
  if (typeof candidate.ok !== 'boolean') {
    return false;
  }
  if (!isResponseMetadata(candidate.response)) {
    return false;
  }

  if (candidate.ok) {
    return hasOwn(value, 'result') && !hasOwn(value, 'error');
  }

  return isOperationError(value['error'], limits) && !hasOwn(value, 'result');
}
