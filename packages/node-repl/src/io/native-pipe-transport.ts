/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Native pipe transport adapter.
 *
 * The worker owns every OS handle and stream number; this module only mints
 * transport command ids, validates the wire, routes exact offsets and keeps
 * bounded Node-side state. It never creates a socket or a pipe.
 *
 * Byte direction vocabulary follows the wire: `out` is worker-readable (DATA
 * arrives here), `in` is worker-writable (DATA leaves here).
 */

import { randomBytes } from 'node:crypto';

import type { Frame } from './frame-codec.js';
import { FRAME_TYPE } from './frame-codec.js';
import type { NativePipeEvents, NativePipePort } from './native-pipe-port.js';
import type {
  NativeDiagnosticObservation,
  NativeEndpointDiagnosticProvider,
  NativeEndpointScope,
} from './native-diagnostics.js';
import type {
  PipeAcceptInput,
  PipeCloseObservation,
  PipeConnectionHandle,
  PipeListenerHandle,
  PipeOpenInput,
  PipeTransportBackend,
  ResolvedPipeEndpoint,
} from './pipe-contract.js';
import type { OpenableEndpoint } from './pipe-contract.js';
import type {
  CleanupFacts,
  NativeClockCapability,
  ReadableBounds,
  WriteOutcome,
} from './process-contract.js';
import type {
  ByteCounters,
  ConsumerMode,
  ErrorCode,
  ExactU64,
  OperationError,
  Owner,
  RequestId,
  StreamDirection,
} from './types.js';

export const NATIVE_PIPE_INITIAL_CREDIT = 65_536;
export const NATIVE_PIPE_MAX_OUT_CREDIT = 262_144;
export const NATIVE_PIPE_MAX_IN_CREDIT = 262_144;
export const NATIVE_PIPE_READ_CHUNK = 65_536;
export const NATIVE_PIPE_MAX_ENTRIES = 256;
export const NATIVE_PIPE_MAX_COMMANDS = 1_024;

/** Accepted-but-undelivered out bytes plus the one outstanding worker frame. */
export const NATIVE_PIPE_OUT_QUEUE_MAX =
  NATIVE_PIPE_MAX_OUT_CREDIT + NATIVE_PIPE_READ_CHUNK;

/**
 * Capture reservation, charged before capture preparation:
 * 262,144 retained Node queue + 65,536 outstanding worker frame +
 * 65,536 data-connection parse/copy copy = 393,216. One batch is 64 KiB.
 * The worker's 4 MiB data-writer queue is shared and global, not per stream;
 * per-stream it can retain at most one unsent frame, which is charged here.
 */
export const NATIVE_PIPE_OUTPUT_BOUNDS: ReadableBounds = {
  producerBufferedBytes: 393_216,
  maxBatchBytes: NATIVE_PIPE_READ_CHUNK,
};

const MAX_ID_BYTES = 256;
const MAX_PEER_BYTES = 512;
const MAX_COMPLETED = 1_024;
const WAIT_SLICE_MS = 50;
const LATE_CLOSE_BUDGET_MS = 250;
/** Below the worker's 10s output-ack timeout: retry, then fail explicitly. */
const OUTPUT_ACK_RETRY_MS = 2_000;
const NATIVE_PIPE_TRANSPORT = 'native-pipe';

export interface NativePipeTransportOptions {
  /** Capabilities are advertised only when the host verified the adapter. */
  readonly enabled: boolean;
  /**
   * True only when the adopted worker declared `userPipes: false` in its hello.
   * The provisioning manifest describes what was shipped; a worker that denies
   * the feature never serves it.
   */
  readonly workerDenied?: () => boolean;
  /**
   * True only when the adopted worker declared `oneWayPipes: true` in its
   * hello. Neither the shipped adapter nor the manifest advertises the
   * one-way form on their own.
   */
  readonly oneWayDeclared?: () => boolean;
  /**
   * True only when an adopted HELLO was read and it did not declare
   * `oneWayPipes: true`. The provisioning manifest owns the positive answer;
   * this is the one fact allowed to narrow it.
   */
  readonly oneWayNarrowed?: () => boolean;
}

type ObjectValue = Record<string, unknown>;
type CommandKind =
  | 'pipe-listen'
  | 'pipe-accept'
  | 'pipe-connect'
  | 'pipe-connection-close'
  | 'pipe-listener-close'
  | 'pipe-cancel';
type EntryKind = 'listener' | 'connection';
type EntryState = 'opening' | 'ready' | 'closing' | 'closed' | 'failed';
type CloseKey = StreamDirection | 'whole';

interface CommandRecord {
  readonly id: string;
  readonly entryKey: string;
  readonly kind: CommandKind;
  readonly direction?: StreamDirection;
  /** The port observer settled; this says nothing about a native effect. */
  observerSettled: boolean;
  /** A native acknowledgement was actually observed for this command. */
  outcome: 'pending' | 'observed';
}

interface CloseParse {
  failure: OperationError | null;
  nativeComplete: boolean;
  pending: string[];
  closedDirections: StreamDirection[];
  disposition: 'drained' | 'discarded';
  discarded: Array<{
    direction: StreamDirection;
    start: ExactU64;
    end: ExactU64;
  }>;
  finalOffsetOut: ExactU64 | null;
}

interface DiscardRange {
  readonly start: ExactU64;
  readonly end: ExactU64;
}

function mergeRanges(ranges: readonly DiscardRange[]): DiscardRange[] {
  const merged: DiscardRange[] = [];
  for (const range of [...ranges].sort(
    (left, right) => left.start - right.start || left.end - right.end,
  )) {
    if (range.end === range.start) continue;
    const previous = merged.at(-1);
    if (previous !== undefined && range.start <= previous.end)
      merged[merged.length - 1] = {
        start: previous.start,
        end: Math.max(previous.end, range.end),
      };
    else merged.push({ ...range });
  }
  return merged;
}

interface StreamState {
  readonly endpointId: string;
  readonly owner: Owner;
  readonly workerIncarnation: string;
  readonly directions: Set<StreamDirection>;
  /** One for a one-way endpoint, two for duplex. */
  readonly expectedDirections: 1 | 2;
  streamNumber: number;
  opened: boolean;
  // out: worker -> adapter
  outBase: ExactU64;
  outEnd: ExactU64;
  outEof: ExactU64 | null;
  outBuffer: Buffer;
  /** An arrived frame that has not been consumed yet. */
  outAck: { start: ExactU64; length: number } | null;
  /** An acknowledgement whose control enqueue failed; retried, never dropped. */
  ackRetry: number | null;
  ackFailedSince: number | null;
  outDiscardRanges: DiscardRange[];
  outReadInFlight: boolean;
  // in: adapter -> worker
  inAccepted: ExactU64;
  inWritten: ExactU64;
  inCredit: number;
  inDiscards: DiscardRange[];
  // lifecycle
  closedDirections: Set<StreamDirection>;
  fullClosed: boolean;
  failure: OperationError | null;
  waiters: Set<() => void>;
}

interface ListenerState {
  readonly resolved: ResolvedPipeEndpoint;
  readonly consumerMode: ConsumerMode;
  readonly maxConnections: number;
}

interface Entry {
  readonly kind: EntryKind;
  readonly endpointId: string;
  readonly userRequestId: RequestId;
  readonly owner: Owner;
  readonly listenerId: string | null;
  readonly endpoint: OpenableEndpoint | null;
  /** The single direction a one-way endpoint opens, or null for duplex. */
  readonly oneWay: StreamDirection | null;
  readonly command: CommandKind;
  readonly consumerMode: ConsumerMode;
  readonly maxConnections: number;
  readonly argsKey: string;
  readonly deadline: number;
  readonly commandId: string;
  readonly signal: AbortSignal;
  state: EntryState;
  error: OperationError | null;
  readonly ready: Promise<void>;
  readonly settleReady: () => void;
  readonly failReady: (error: OperationError) => void;
  stream: StreamState | null;
  listener: ListenerState | null;
  incarnation: string | null;
  peer: string | null;
  lastClose: PipeCloseObservation | null;
  readonly closeInFlight: Map<CloseKey, Promise<PipeCloseObservation>>;
  lateListenerClose: CleanupFacts | null;
  abortHandler: (() => void) | null;
}

function failure(
  code: ErrorCode,
  phase: OperationError['phase'],
  message: string,
  extra: Partial<OperationError> = {},
): OperationError {
  return { code, phase, message, retryable: false, ...extra };
}

function object(value: unknown): value is ObjectValue {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function boundedId(value: unknown): value is string {
  return (
    typeof value === 'string' &&
    value.length > 0 &&
    Buffer.byteLength(value) <= MAX_ID_BYTES &&
    !value.includes('\0')
  );
}

function exact(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0;
}

function positiveExact(value: unknown): value is number {
  return exact(value) && value > 0;
}

function sameOwner(left: Owner, right: unknown): boolean {
  return (
    object(right) &&
    left.hostId === right['hostId'] &&
    left.brokerInstance === right['brokerInstance'] &&
    left.sessionId === right['sessionId'] &&
    left.generation === right['generation']
  );
}

/** Backend proof that request() rejected before writing any control frame. */
function isControlNotSentCause(cause: unknown): boolean {
  return (
    object(cause) &&
    cause['code'] === 'DEADLINE_EXPIRED' &&
    cause['nativeCode'] === 'control-not-sent' &&
    cause['certainty'] === 'proved'
  );
}

function identityKey(owner: Owner, requestId: RequestId): string {
  return [
    owner.hostId,
    owner.brokerInstance,
    owner.sessionId,
    owner.generation,
    requestId,
  ].join(String.fromCharCode(0));
}

function cleanupFacts(value: unknown): CleanupFacts | null {
  if (!object(value)) return null;
  if (typeof value['complete'] !== 'boolean') return null;
  if (value['certainty'] !== 'proved' && value['certainty'] !== 'uncertain')
    return null;
  const pending = value['pending'];
  if (
    !Array.isArray(pending) ||
    pending.some((item) => typeof item !== 'string')
  ) {
    return null;
  }
  return {
    scope: null,
    complete: value['complete'],
    certainty: value['certainty'],
    pending: [...(pending as string[])],
  };
}

function observedCleanup(facts: CleanupFacts): boolean {
  return (
    facts.complete && facts.certainty === 'proved' && facts.pending.length === 0
  );
}

function endpointKey(endpoint: OpenableEndpoint): string {
  switch (endpoint.kind) {
    case 'local':
      return 'local:' + endpoint.name;
    case 'windows-pipe':
      return 'windows-pipe:' + endpoint.path;
    case 'unix-socket':
      return 'unix-socket:' + endpoint.path;
    case 'fifo':
      return 'fifo:' + endpoint.path + '|' + endpoint.direction;
    default:
      return 'unsupported';
  }
}

const BACKSLASH = String.fromCharCode(92);
const NUL = String.fromCharCode(0);
const WINDOWS_PIPE_PREFIX =
  BACKSLASH + BACKSLASH + '.' + BACKSLASH + 'pipe' + BACKSLASH;
/** Documented Windows limit: the whole \\.\pipe\<name> string in UTF-16. */
const WINDOWS_PIPE_NAME_MAX = 256;
const UNIX_SOCKET_TRANSPORT_MAX = 4_096;

/** Windows name rule mirrors the native producer; whole string in UTF-16. */
function validWindowsPipePath(value: unknown): OperationError | null {
  if (typeof value !== 'string' || value.length === 0) {
    return failure(
      'ARGUMENT_INVALID',
      'admission',
      'The pipe path must be a non-empty string.',
    );
  }
  if (value.includes(NUL)) {
    return failure(
      'ARGUMENT_NUL',
      'admission',
      'The pipe path contains an embedded NUL.',
    );
  }
  if (!value.startsWith(WINDOWS_PIPE_PREFIX)) {
    return failure(
      'ARGUMENT_INVALID',
      'admission',
      'The pipe path is not a local pipe name.',
    );
  }
  const units = value.length;
  if (units > WINDOWS_PIPE_NAME_MAX || units <= WINDOWS_PIPE_PREFIX.length) {
    return failure(
      'ENDPOINT_PATH_LIMIT',
      'admission',
      'The pipe name exceeds its documented UTF-16 bound.',
    );
  }
  const tail = value.slice(WINDOWS_PIPE_PREFIX.length);
  if (tail.includes(BACKSLASH)) {
    return failure(
      'ARGUMENT_INVALID',
      'admission',
      'The pipe name contains a second path separator.',
    );
  }
  // The tail must stay inside the pipe namespace: a forward slash is a
  // separator the object manager can fold, and a dot segment is traversal
  // material the moment any separator form survives.
  if (tail.includes('/')) {
    return failure(
      'ARGUMENT_INVALID',
      'admission',
      'The pipe name contains a forward slash.',
    );
  }
  if (tail === '.' || tail === '..' || tail.includes('..')) {
    return failure(
      'ARGUMENT_INVALID',
      'admission',
      'The pipe name contains a dot segment.',
    );
  }
  return null;
}

function validUnixSocketPath(value: unknown): OperationError | null {
  if (typeof value !== 'string' || value.length === 0) {
    return failure(
      'ARGUMENT_INVALID',
      'admission',
      'The socket path must be a non-empty string.',
    );
  }
  if (value.includes(NUL)) {
    return failure(
      'ARGUMENT_NUL',
      'admission',
      'The socket path contains an embedded NUL.',
    );
  }
  // No Unix worker exists in this bundle; a supporting producer applies the
  // platform sun_path bound. This is a transport bound, not a Unix claim.
  if (Buffer.byteLength(value) > UNIX_SOCKET_TRANSPORT_MAX) {
    return failure(
      'ENDPOINT_PATH_LIMIT',
      'admission',
      'The socket path exceeds the transport bound.',
    );
  }
  return null;
}

/** A resolved one-way form must still carry a usable direction and path. */
function oneWayResolvedError(value: ObjectValue): OperationError | null {
  const direction = value['direction'];
  if (direction !== 'read' && direction !== 'write') {
    return failure(
      'ARGUMENT_INVALID',
      'admission',
      'The resolved one-way endpoint has no direction.',
    );
  }
  const path = value['path'];
  if (typeof path !== 'string' || path.length === 0 || path.includes(NUL)) {
    return failure(
      'ARGUMENT_INVALID',
      'admission',
      'The resolved one-way endpoint has no usable path.',
    );
  }
  return null;
}

function endpointError(value: unknown): OperationError | null {
  if (!object(value)) {
    return failure(
      'ARGUMENT_INVALID',
      'admission',
      'The pipe endpoint form is not an object.',
    );
  }
  const kind = value['kind'];
  if (kind === 'local') {
    return boundedId(value['name'])
      ? null
      : failure(
          'ARGUMENT_INVALID',
          'admission',
          'The local pipe label must be a bounded identity.',
        );
  }
  if (kind === 'windows-pipe') return validWindowsPipePath(value['path']);
  if (kind === 'unix-socket') return validUnixSocketPath(value['path']);
  if (kind === 'fifo') {
    const direction = value['direction'];
    if (direction !== 'read' && direction !== 'write') {
      return failure(
        'ARGUMENT_INVALID',
        'admission',
        'The one-way endpoint direction must be read or write.',
      );
    }
    const path = value['path'];
    if (typeof path !== 'string' || path.length === 0) {
      return failure(
        'ARGUMENT_INVALID',
        'admission',
        'The one-way endpoint path must be a non-empty string.',
      );
    }
    if (path.includes(NUL)) {
      return failure(
        'ARGUMENT_NUL',
        'admission',
        'The one-way endpoint path contains an embedded NUL.',
      );
    }
    // The path form this host serves is the worker refusal, never a
    // reinterpretation here (transport.md:230).
    return null;
  }
  return failure(
    'ENDPOINT_UNSUPPORTED',
    'admission',
    'The pipe endpoint form is not duplex.',
  );
}

function replyError(reply: ObjectValue): OperationError {
  const detail = reply['error'];
  if (
    object(detail) &&
    typeof detail['code'] === 'string' &&
    typeof detail['message'] === 'string'
  ) {
    return {
      code: detail['code'] as ErrorCode,
      phase:
        typeof detail['phase'] === 'string'
          ? (detail['phase'] as OperationError['phase'])
          : 'admission',
      message: detail['message'],
      retryable: detail['retryable'] === true,
      certainty:
        detail['certainty'] === 'proved' || detail['certainty'] === 'uncertain'
          ? detail['certainty']
          : undefined,
    };
  }
  return failure(
    'PROTOCOL_VIOLATION',
    'admission',
    'The pipe refusal has no recognized error.',
  );
}

function discardValue(value: unknown): DiscardRange | null {
  if (!object(value)) return null;
  const start = value['start'];
  const end = value['end'];
  if (!exact(start) || !exact(end) || end < start) return null;
  return { start, end };
}

export class NativePipeTransport
  implements PipeTransportBackend, NativeEndpointDiagnosticProvider
{
  /** Event surface for the shared connection router. */
  readonly events: NativePipeEvents;

  private readonly entries = new Map<string, Entry>();
  private readonly byUserRequest = new Map<string, Entry>();
  private readonly byNumber = new Map<number, Entry>();
  /** Listener requests key listenerId (ls.*), never the endpoint key (ep.*). */
  private readonly listenersById = new Map<string, Entry>();
  private readonly completed = new Map<
    string,
    { key: string; error: OperationError }
  >();
  /** Proved or definitely refused endpoints, so absence never hides a dispatch. */
  private readonly resolved = new Map<
    string,
    { identity: string; kind: EntryKind }
  >();
  private readonly commands = new Map<string, CommandRecord>();
  private lost: OperationError | null = null;
  private retired = false;
  private sequence = 0;

  constructor(
    private readonly port: NativePipePort,
    private readonly options: NativePipeTransportOptions,
  ) {
    this.events = {
      size: 0,
      opening: false,
      ownsEndpoint: (endpointId) => this.entries.has(endpointId),
      ownsNumber: (streamNumber) => this.byNumber.has(streamNumber),
      onOpen: (payload) => this.onOpen(payload),
      onData: (frame) => this.onData(frame),
      onControl: (frame) => this.onControl(frame),
      onStatus: (payload) => this.onStatus(payload),
      workerFailed: (reason) => this.workerFailed(reason),
      workerRetired: () => this.workerRetired(),
    } as NativePipeEvents;
    Object.defineProperty(this.events, 'size', {
      get: () => this.entries.size,
    });
    Object.defineProperty(this.events, 'opening', {
      get: () => this.opening,
    });
  }

  /** Live and unresolved owners, never tombstones. */
  get size(): number {
    return this.entries.size;
  }

  diagnosticNativeEndpoint(input: {
    readonly endpointId: string;
    readonly scope: NativeEndpointScope;
  }): NativeDiagnosticObservation<{ readonly proved: boolean }> {
    const entry = this.entries.get(input.endpointId);
    const resolved = this.resolved.get(input.endpointId);
    const kind = entry?.kind ?? resolved?.kind;
    if (
      kind === undefined ||
      input.scope === 'identity' ||
      (kind === 'listener' && input.scope !== 'whole')
    ) {
      return { available: false, reason: 'proof-unavailable' };
    }
    if (entry === undefined)
      return { available: true, value: { proved: true } };
    const proved =
      input.scope === 'whole'
        ? entry.stream?.fullClosed === true
        : entry.stream?.closedDirections.has(input.scope) === true;
    return { available: true, value: { proved } };
  }

  get opening(): boolean {
    for (const entry of this.entries.values()) {
      if (entry.state === 'opening') return true;
    }
    return false;
  }

  ownsEndpoint(endpointId: unknown): boolean {
    return typeof endpointId === 'string' && this.entries.has(endpointId);
  }

  ownsNumber(streamNumber: unknown): boolean {
    return typeof streamNumber === 'number' && this.byNumber.has(streamNumber);
  }

  capabilities(): {
    readonly listen: boolean;
    readonly connect: boolean;
    readonly halfClose: false;
    readonly bytePath: 'native';
    readonly oneWay: boolean;
    readonly oneWayNarrowed: boolean;
    readonly detail: string | null;
  } {
    const denied = this.options.workerDenied?.() === true;
    const enabled =
      this.options.enabled && !this.retired && this.lost === null && !denied;
    // Read from the accepted hello: an adapter alone never advertises it.
    const oneWay = enabled && this.options.oneWayDeclared?.() === true;
    return {
      listen: enabled,
      connect: enabled,
      halfClose: false,
      bytePath: 'native',
      oneWay,
      oneWayNarrowed: this.options.oneWayNarrowed?.() === true,
      detail: enabled
        ? null
        : denied
          ? 'the worker hello declares userPipes unsupported'
          : 'the verified native pipe transport is unavailable',
    };
  }

  clock(): { readonly capability: NativeClockCapability; nowMs(): number } {
    return {
      capability: { kind: 'monotonic', suspendAware: true },
      nowMs: () => this.port.now(),
    };
  }

  // ---- lifecycle ---------------------------------------------------------

  async listen(
    input: PipeOpenInput & {
      readonly listenerId: string;
      readonly maxConnections: number;
    },
  ): Promise<PipeListenerHandle | PipeConnectionHandle> {
    this.assertEnabled();
    const invalid = this.validateOpen(input);
    if (invalid !== null) throw invalid;
    if (!positiveExact(input.maxConnections) || input.maxConnections > 1_024) {
      throw failure(
        'ARGUMENT_INVALID',
        'admission',
        'maxConnections must be a bounded exact count.',
      );
    }
    if (!boundedId(input.listenerId)) {
      throw failure(
        'ARGUMENT_INVALID',
        'admission',
        'listenerId must be a bounded identity.',
      );
    }
    const entry = this.select({
      kind: 'listener',
      endpointId: input.endpointId,
      userRequestId: input.requestId,
      owner: input.owner,
      listenerId: input.listenerId,
      endpoint: input.endpoint,
      consumerMode: input.consumerMode,
      maxConnections: input.maxConnections,
      argsKey: [
        'pipe-listen',
        endpointKey(input.endpoint),
        input.consumerMode,
        String(input.maxConnections),
      ].join('|'),
      deadline: input.deadlineNativeMs,
      signal: input.signal,
    });
    await this.ready(entry);
    // transport.md:229: a one-way endpoint answers with its single connection.
    return entry.oneWay === null
      ? this.listenerHandle(entry)
      : this.connectionHandle(entry);
  }

  async accept(input: PipeAcceptInput): Promise<PipeConnectionHandle> {
    this.assertEnabled();
    const invalid = this.validateOpen(input);
    if (invalid !== null) throw invalid;
    if (!boundedId(input.listenerId)) {
      throw failure(
        'ARGUMENT_INVALID',
        'admission',
        'listenerId must be a bounded identity.',
      );
    }
    const listener = this.listenersById.get(input.listenerId);
    if (
      listener === undefined ||
      listener.kind !== 'listener' ||
      !this.sameEntryOwner(listener, input.owner)
    ) {
      throw failure(
        'ENDPOINT_MISSING',
        'admission',
        'no such listener belongs to this transport.',
      );
    }
    if (listener.state !== 'ready') {
      throw failure(
        'ENDPOINT_CLOSED',
        'admission',
        'the listener is not accepting.',
      );
    }
    const entry = this.select({
      kind: 'connection',
      endpointId: input.endpointId,
      userRequestId: input.requestId,
      owner: input.owner,
      listenerId: input.listenerId,
      endpoint: listener.endpoint,
      consumerMode: input.consumerMode,
      maxConnections: 0,
      argsKey: ['pipe-accept', input.listenerId, input.consumerMode].join('|'),
      deadline: input.deadlineNativeMs,
      signal: input.signal,
    });
    await this.ready(entry);
    return this.connectionHandle(entry);
  }

  async connect(input: PipeOpenInput): Promise<PipeConnectionHandle> {
    this.assertEnabled();
    const invalid = this.validateOpen(input);
    if (invalid !== null) throw invalid;
    const entry = this.select({
      kind: 'connection',
      endpointId: input.endpointId,
      userRequestId: input.requestId,
      owner: input.owner,
      listenerId: null,
      endpoint: input.endpoint,
      consumerMode: input.consumerMode,
      maxConnections: 0,
      argsKey: [
        'pipe-connect',
        endpointKey(input.endpoint),
        input.consumerMode,
      ].join('|'),
      deadline: input.deadlineNativeMs,
      signal: input.signal,
    });
    await this.ready(entry);
    return this.connectionHandle(entry);
  }

  async cleanupOpen(input: {
    readonly owner: Owner;
    readonly requestId: RequestId;
    readonly endpointId: string;
    readonly deadlineNativeMs: number;
  }): Promise<CleanupFacts> {
    const entry = this.entries.get(input.endpointId);
    const identity = identityKey(input.owner, input.requestId);
    if (entry === undefined) {
      if (this.retired) {
        return {
          scope: null,
          complete: true,
          certainty: 'proved',
          pending: [],
        };
      }
      const record = this.resolved.get(input.endpointId);
      if (record === undefined || record.identity === identity) {
        // No live or retained result for this agent: it never dispatched here.
        return {
          scope: null,
          complete: true,
          certainty: 'proved',
          pending: [],
        };
      }
      return this.pendingCleanup('identity:' + input.endpointId);
    }
    if (
      entry.userRequestId !== input.requestId ||
      !this.sameEntryOwner(entry, input.owner)
    ) {
      // An existing owner with another identity is not absence.
      return this.pendingCleanup('identity:' + input.endpointId);
    }
    if (this.retired) {
      // Exact worker retirement proves this owned resource no longer exists.
      this.dropEntry(entry);
      return { scope: null, complete: true, certainty: 'proved', pending: [] };
    }
    const deadline = input.deadlineNativeMs;
    if (entry.stream !== null) {
      return this.cleanupFromClose(
        entry,
        await this.closeEntry(entry, undefined, deadline),
      );
    }
    if (this.port.now() >= deadline) {
      return this.pendingCleanup('native:' + entry.endpointId);
    }
    const cancelId = this.mint('pipe-cancel');
    try {
      const cancel = await this.port.request(
        {
          kind: 'pipe-cancel',
          transport: NATIVE_PIPE_TRANSPORT,
          requestId: cancelId,
          targetRequestId: entry.commandId,
          endpointId: entry.endpointId,
        },
        deadline,
      );
      if (object(cancel) && cancel['cancelled'] === true) {
        // The worker proved the target cancelled; its native effect is resolved.
        const target = this.commands.get(entry.commandId);
        if (target !== undefined) target.outcome = 'observed';
      }
    } catch {
      // A refused or timed-out cancel is not absence proof; fall through.
    }
    await this.waitForEntryChange(
      entry,
      Math.min(deadline, this.port.now() + LATE_CLOSE_BUDGET_MS),
    );
    if (entry.stream !== null) {
      return this.cleanupFromClose(
        entry,
        await this.closeEntry(entry, undefined, deadline),
      );
    }
    if (entry.state === 'opening' || entry.state === 'ready') {
      return this.pendingCleanup('native:' + entry.endpointId);
    }
    if (
      this.entries.size !== 1 ||
      this.byUserRequest.get(entry.userRequestId) !== entry
    ) {
      return this.pendingCleanup('native:' + entry.endpointId);
    }
    for (const command of this.commands.values()) {
      if (command.id !== cancelId && command.outcome === 'pending') {
        return this.pendingCleanup('native:' + entry.endpointId);
      }
    }
    try {
      const facts = await this.port.retireWhenSoleOwner(
        entry.endpointId,
        deadline,
      );
      if (observedCleanup(facts)) this.dropEntry(entry);
      return facts;
    } catch (error) {
      entry.error ??= this.asError(error, 'cleanup');
      return this.pendingCleanup('native:' + entry.endpointId);
    }
  }

  // ---- validation and entry selection ------------------------------------

  private validateOpen(
    input: PipeOpenInput | PipeAcceptInput,
  ): OperationError | null {
    if (!sameOwner(this.port.owner, input.owner)) {
      return failure(
        'SESSION_WRONG_BROKER',
        'admission',
        'The pipe owner does not match this worker.',
      );
    }
    if (!boundedId(input.endpointId) || !boundedId(input.requestId)) {
      return failure(
        'ARGUMENT_INVALID',
        'admission',
        'endpointId and requestId must be bounded.',
      );
    }
    if (input.consumerMode !== 'live' && input.consumerMode !== 'retained') {
      return failure(
        'ARGUMENT_INVALID',
        'admission',
        'consumerMode must be live or retained.',
      );
    }
    if ('endpoint' in input) {
      const invalidEndpoint = endpointError(input.endpoint);
      if (invalidEndpoint !== null) return invalidEndpoint;
    }
    if (
      !exact(input.deadlineNativeMs) ||
      this.port.now() >= input.deadlineNativeMs
    ) {
      return failure(
        'DEADLINE_EXPIRED',
        'admission',
        'The pipe command deadline already elapsed.',
      );
    }
    if (input.signal.aborted) {
      return failure(
        'SESSION_RESET',
        'admission',
        'The pipe lease was revoked.',
      );
    }
    return null;
  }

  private select(input: {
    kind: EntryKind;
    endpointId: string;
    userRequestId: RequestId;
    owner: Owner;
    listenerId: string | null;
    endpoint: OpenableEndpoint | null;
    consumerMode: ConsumerMode;
    command?: CommandKind;
    maxConnections: number;
    argsKey: string;
    deadline: number;
    signal: AbortSignal;
  }): Entry {
    const existing = this.byUserRequest.get(input.userRequestId);
    if (existing !== undefined) {
      if (
        existing.endpointId !== input.endpointId ||
        existing.argsKey !== input.argsKey ||
        existing.kind !== input.kind
      ) {
        throw failure(
          'REQUEST_CONFLICT',
          'admission',
          'The pipe request already names different arguments.',
        );
      }
      return existing;
    }
    const done = this.completed.get(input.userRequestId);
    if (done !== undefined) {
      if (done.key !== input.endpointId + '|' + input.argsKey) {
        throw failure(
          'REQUEST_CONFLICT',
          'admission',
          'The completed pipe request named different arguments.',
        );
      }
      throw done.error;
    }
    if (this.entries.has(input.endpointId)) {
      throw failure(
        'REQUEST_CONFLICT',
        'admission',
        'The pipe endpoint already belongs to another request.',
      );
    }
    if (input.kind === 'listener' && input.listenerId !== null) {
      const named = this.listenersById.get(input.listenerId);
      if (named !== undefined && named.endpointId !== input.endpointId) {
        throw failure(
          'REQUEST_CONFLICT',
          'admission',
          'The listener identity already belongs to another endpoint.',
        );
      }
    }
    if (this.entries.size >= NATIVE_PIPE_MAX_ENTRIES) {
      throw failure(
        'CAPACITY_EXCEEDED',
        'admission',
        'The pipe transport entry capacity is occupied.',
      );
    }
    const oneWay: StreamDirection | null =
      input.endpoint !== null && input.endpoint.kind === 'fifo'
        ? input.endpoint.direction === 'read'
          ? 'out'
          : 'in'
        : null;
    const command: CommandKind =
      input.command ??
      (input.kind === 'listener'
        ? 'pipe-listen'
        : input.listenerId === null
          ? 'pipe-connect'
          : 'pipe-accept');
    let settleReady: () => void = () => undefined;
    let failReady: (error: OperationError) => void = () => undefined;
    const ready = new Promise<void>((resolve, reject) => {
      settleReady = resolve;
      failReady = reject;
    });
    void ready.catch(() => undefined);
    const entry: Entry = {
      kind: input.kind,
      endpointId: input.endpointId,
      userRequestId: input.userRequestId,
      owner: { ...input.owner },
      listenerId: input.listenerId,
      endpoint: input.endpoint === null ? null : { ...input.endpoint },
      oneWay,
      command,
      consumerMode: input.consumerMode,
      maxConnections: input.maxConnections,
      argsKey: input.argsKey,
      deadline: input.deadline,
      commandId: this.mint(command),
      signal: input.signal,
      state: 'opening',
      error: null,
      ready,
      settleReady,
      failReady,
      stream: null,
      listener: null,
      incarnation: null,
      peer: null,
      lastClose: null,
      closeInFlight: new Map(),
      lateListenerClose: null,
      abortHandler: null,
    };
    entry.abortHandler = () => {
      if (entry.state === 'opening') {
        void this.abortOpen(entry);
      }
    };
    input.signal.addEventListener('abort', entry.abortHandler, { once: true });
    this.resolved.delete(input.endpointId);
    this.entries.set(input.endpointId, entry);
    this.byUserRequest.set(input.userRequestId, entry);
    if (entry.kind === 'listener' && entry.listenerId !== null) {
      this.listenersById.set(entry.listenerId, entry);
    }
    void this.open(entry).catch((error: unknown) =>
      this.failEntry(entry, error),
    );
    return entry;
  }

  private async ready(entry: Entry): Promise<void> {
    if (this.entries.get(entry.endpointId) !== entry) {
      throw failure(
        'ENDPOINT_CLOSED',
        'admission',
        'The pipe endpoint is closed.',
      );
    }
    await entry.ready;
    if (this.entries.get(entry.endpointId) !== entry) {
      throw failure(
        'ENDPOINT_CLOSED',
        'admission',
        'The pipe endpoint is closed.',
      );
    }
  }

  private openPayload(entry: Entry): ObjectValue {
    if (entry.kind === 'listener') {
      return {
        kind: 'pipe-listen',
        requestId: entry.commandId,
        endpointId: entry.endpointId,
        listenerId: entry.listenerId,
        endpoint: entry.endpoint,
        consumerMode: entry.consumerMode,
        maxConnections: entry.maxConnections,
        deadlineNativeMs: entry.deadline,
      };
    }
    if (entry.listenerId === null) {
      return {
        kind: 'pipe-connect',
        requestId: entry.commandId,
        endpointId: entry.endpointId,
        endpoint: entry.endpoint,
        consumerMode: entry.consumerMode,
        deadlineNativeMs: entry.deadline,
      };
    }
    return {
      kind: 'pipe-accept',
      requestId: entry.commandId,
      endpointId: entry.endpointId,
      listenerId: entry.listenerId,
      consumerMode: entry.consumerMode,
      deadlineNativeMs: entry.deadline,
    };
  }

  private async open(entry: Entry): Promise<void> {
    await this.port.start();
    if (entry.signal.aborted) {
      throw failure(
        'SESSION_RESET',
        'admission',
        'The pipe lease was revoked during startup.',
      );
    }
    this.checkLive(entry.deadline);
    let reply: ObjectValue;
    try {
      reply = await this.execute(
        entry,
        entry.command,
        this.openPayload(entry),
        entry.deadline,
      );
    } catch (cause) {
      // Pre-send deadline: nothing reached the worker; reclaim like a definite refusal.
      if (isControlNotSentCause(cause)) {
        this.definiteRefusal(entry, this.asError(cause, 'admission'));
        return;
      }
      throw cause;
    }
    // Retirement or loss can land between the native acknowledgement and this
    // continuation. A stale handle is never published.
    if (this.retired) {
      this.refuseStaleOpen(
        entry,
        failure(
          'OPERATION_TERMINAL',
          'admission',
          'The worker retired before the open was published.',
        ),
      );
      return;
    }
    if (this.lost !== null) {
      this.failEntry(entry, this.lost);
      return;
    }
    if (reply['accepted'] !== true) {
      this.definiteRefusal(
        entry,
        this.atDeadline(replyError(reply), entry.deadline) as OperationError,
      );
      throw entry.error;
    }
    this.adoptOpenReply(entry, reply);
    if (entry.oneWay !== null) this.adoptOneWayReply(entry, reply);
    if (entry.kind === 'listener' && entry.oneWay === null) {
      entry.listener = this.adoptListenerReply(entry, reply);
      entry.incarnation = this.port.incarnation();
      if (entry.incarnation === null) {
        throw failure(
          'PROTOCOL_VIOLATION',
          'admission',
          'The listener acknowledgement has no incarnation.',
        );
      }
      this.publishOpen(entry);
      return;
    }
    const state = entry.stream;
    const streamNumber = reply['streamNumber'];
    if (
      state === null ||
      !positiveExact(streamNumber) ||
      state.streamNumber !== streamNumber ||
      !state.opened ||
      state.directions.size !== state.expectedDirections
    ) {
      throw failure(
        'PROTOCOL_VIOLATION',
        'admission',
        'The connection acknowledgement disagrees with its OPEN binding.',
      );
    }
    entry.peer = this.peerValue(reply['peer']);
    entry.incarnation = state.workerIncarnation;
    this.publishOpen(entry);
  }

  /**
   * A completed native open is still owned custody: an abort or an elapsed
   * deadline must not publish a handle, but it also must not infer absence.
   */
  private publishOpen(entry: Entry): void {
    if (entry.signal.aborted) {
      entry.state = 'failed';
      entry.error ??= failure(
        'SESSION_RESET',
        'admission',
        'The pipe lease was revoked before publication.',
      );
      entry.failReady(entry.error);
      this.wakeEntry(entry);
      return;
    }
    if (this.port.now() >= entry.deadline) {
      entry.state = 'failed';
      entry.error ??= failure(
        'DEADLINE_EXPIRED',
        'admission',
        'The open completed after its deadline.',
      );
      entry.failReady(entry.error);
      this.wakeEntry(entry);
      return;
    }
    entry.state = 'ready';
    this.releaseAbort(entry);
    entry.settleReady();
  }

  /** Exact retirement proves the stale native handle no longer exists. */
  private refuseStaleOpen(entry: Entry, error: OperationError): void {
    entry.state = 'failed';
    entry.error = error;
    entry.failReady(error);
    this.dropEntry(entry);
  }

  private adoptOpenReply(entry: Entry, reply: ObjectValue): void {
    if (
      reply['requestId'] !== entry.commandId ||
      reply['endpointId'] !== entry.endpointId
    ) {
      throw failure(
        'PROTOCOL_VIOLATION',
        'admission',
        'The pipe acknowledgement identity does not match.',
      );
    }
    if (reply['transport'] !== 'native-pipe') {
      throw failure(
        'PROTOCOL_VIOLATION',
        'admission',
        'The pipe acknowledgement lacks its transport tag.',
      );
    }
    if (entry.kind === 'listener' && reply['listenerId'] !== entry.listenerId) {
      throw failure(
        'PROTOCOL_VIOLATION',
        'admission',
        'The listener acknowledgement changed its identity.',
      );
    }
  }

  private adoptListenerReply(entry: Entry, reply: ObjectValue): ListenerState {
    const resolved = reply['resolved'];
    if (!object(resolved)) {
      throw failure(
        'PROTOCOL_VIOLATION',
        'admission',
        'The listener acknowledgement has no resolved endpoint.',
      );
    }
    const resolvedError =
      resolved['kind'] === 'windows-pipe'
        ? validWindowsPipePath(resolved['path'])
        : resolved['kind'] === 'unix-socket'
          ? validUnixSocketPath(resolved['path'])
          : resolved['kind'] === 'fifo'
            ? oneWayResolvedError(resolved)
            : failure(
                'PROTOCOL_VIOLATION',
                'admission',
                'The listener resolved to an unsupported endpoint kind.',
              );
    if (resolvedError !== null) {
      throw failure(
        'PROTOCOL_VIOLATION',
        'admission',
        'The listener acknowledgement resolved an invalid endpoint.',
      );
    }
    // api.md:422: the one-way form carries its own direction.
    const carried: ResolvedPipeEndpoint =
      resolved['kind'] === 'fifo'
        ? {
            kind: 'fifo',
            path: resolved['path'] as string,
            direction: resolved['direction'] as 'read' | 'write',
          }
        : ({
            kind: resolved['kind'],
            path: resolved['path'],
          } as ResolvedPipeEndpoint);
    return {
      resolved: carried,
      consumerMode: entry.consumerMode,
      maxConnections: entry.maxConnections,
    };
  }

  /**
   * A one-way open answers with exactly the direction its endpoint named:
   * the request form, the top-level direction and the resolved form agree.
   */
  private adoptOneWayReply(entry: Entry, reply: ObjectValue): void {
    const resolved = reply['resolved'];
    const requested =
      entry.endpoint !== null && entry.endpoint.kind === 'fifo'
        ? entry.endpoint.direction
        : null;
    if (
      requested === null ||
      reply['direction'] !== requested ||
      !object(resolved) ||
      resolved['kind'] !== 'fifo' ||
      resolved['direction'] !== requested
    ) {
      throw failure(
        'PROTOCOL_VIOLATION',
        'admission',
        'The one-way acknowledgement disagrees with its endpoint.',
      );
    }
  }

  private peerValue(value: unknown): string | null {
    if (typeof value !== 'string' || Buffer.byteLength(value) > MAX_PEER_BYTES)
      return null;
    return value.startsWith('pid:') || value.startsWith('path:') ? value : null;
  }

  private definiteRefusal(entry: Entry, error: OperationError): void {
    entry.state = 'failed';
    entry.error = error;
    entry.failReady(error);
    this.completed.set(entry.userRequestId, {
      key: entry.endpointId + '|' + entry.argsKey,
      error,
    });
    while (this.completed.size > MAX_COMPLETED) {
      const oldest = this.completed.keys().next();
      if (oldest.done === true) break;
      this.completed.delete(oldest.value);
    }
    this.dropEntry(entry);
  }

  private failEntry(entry: Entry, error: unknown): void {
    if (entry.state === 'closed') return;
    // Timeout or protocol failure is unresolved ownership: keep the entry.
    entry.state = 'failed';
    entry.error = entry.error ?? this.asError(error, 'admission');
    entry.failReady(entry.error);
    this.wakeEntry(entry);
  }

  private async abortOpen(entry: Entry): Promise<void> {
    const cancelId = this.mint('pipe-cancel');
    try {
      const cancel = await this.port.request(
        {
          kind: 'pipe-cancel',
          transport: NATIVE_PIPE_TRANSPORT,
          requestId: cancelId,
          targetRequestId: entry.commandId,
          endpointId: entry.endpointId,
        },
        this.port.now() + LATE_CLOSE_BUDGET_MS,
      );
      if (object(cancel) && cancel['cancelled'] === true) {
        const target = this.commands.get(entry.commandId);
        if (target !== undefined) target.outcome = 'observed';
      }
    } catch {
      // Retained for cleanupOpen; revocation is not cleanup proof.
    }
    if (entry.state === 'opening') {
      this.failEntry(
        entry,
        failure('SESSION_RESET', 'admission', 'The pipe lease was revoked.'),
      );
    }
  }

  private asError(
    error: unknown,
    phase: OperationError['phase'],
  ): OperationError {
    if (object(error) && typeof error['code'] === 'string') {
      const out: OperationError = {
        code: error['code'] as ErrorCode,
        phase:
          typeof error['phase'] === 'string'
            ? (error['phase'] as OperationError['phase'])
            : phase,
        message:
          typeof error['message'] === 'string'
            ? error['message']
            : 'The pipe command failed.',
        retryable: error['retryable'] === true,
        certainty:
          error['certainty'] === 'proved' || error['certainty'] === 'uncertain'
            ? error['certainty']
            : undefined,
      };
      const nativeCode = error['nativeCode'];
      if (
        (typeof nativeCode === 'string' && nativeCode.length > 0) ||
        (typeof nativeCode === 'number' && Number.isSafeInteger(nativeCode))
      ) {
        out.nativeCode = nativeCode;
      }
      return out;
    }
    return failure('BACKEND_UNAVAILABLE', phase, String(error));
  }

  // ---- handles -----------------------------------------------------------

  private listenerHandle(entry: Entry): PipeListenerHandle {
    const listener = entry.listener;
    const incarnation = entry.incarnation;
    if (listener === null || incarnation === null) {
      throw (
        entry.error ??
        failure('INTERNAL', 'admission', 'The listener is not ready.')
      );
    }
    return {
      endpointId: entry.endpointId,
      listenerId: entry.listenerId ?? '',
      workerIncarnation: incarnation,
      resolved: listener.resolved,
      consumerMode: listener.consumerMode,
      maxConnections: listener.maxConnections,
      close: (input) => this.closeListener(entry, input.deadlineNativeMs),
    };
  }

  private connectionHandle(entry: Entry): PipeConnectionHandle {
    const state = entry.stream;
    if (state === null) {
      throw (
        entry.error ??
        failure('INTERNAL', 'admission', 'The connection is not open.')
      );
    }
    return {
      endpointId: entry.endpointId,
      listenerId: entry.listenerId,
      peer: entry.peer,
      workerIncarnation: state.workerIncarnation,
      streamNumber: state.streamNumber,
      halfClose: 'unsupported',
      outputBounds: { ...NATIVE_PIPE_OUTPUT_BOUNDS },
      counters: (direction) => this.counters(entry, direction),
      offset: (direction) => this.offsetOf(entry, direction),
      read: (input) => this.read(entry, input),
      write: (input) => this.write(entry, input),
      settleIo: (input) => this.settle(entry, input),
      close: (input) =>
        this.closeEntry(entry, input.direction, input.deadlineNativeMs),
    };
  }

  private counters(entry: Entry, direction: StreamDirection): ByteCounters {
    const state = this.streamState(entry);
    if (direction === 'out') {
      return {
        accepted: state.outEnd,
        written: state.outBase,
        peerRead: null,
        retained: state.outBuffer.length,
        discarded: state.outDiscardRanges.reduce(
          (sum, range) => sum + (range.end - range.start),
          0,
        ),
      };
    }
    return {
      accepted: state.inAccepted,
      written: state.inWritten,
      peerRead: null,
      retained: 0,
      discarded: state.inDiscards.reduce(
        (sum, range) => sum + (range.end - range.start),
        0,
      ),
    };
  }

  private offsetOf(entry: Entry, direction: StreamDirection): ExactU64 {
    const state = this.streamState(entry);
    return direction === 'out' ? state.outBase : state.inAccepted;
  }

  private streamState(entry: Entry): StreamState {
    if (entry.stream === null) {
      throw (
        entry.error ??
        failure('ENDPOINT_CLOSED', 'lookup', 'The pipe connection is not open.')
      );
    }
    return entry.stream;
  }

  private requireStream(entry: Entry): StreamState {
    this.checkLive();
    const state = this.streamState(entry);
    if (state.failure !== null) throw state.failure;
    if (entry.error !== null && entry.state === 'failed') throw entry.error;
    return state;
  }

  // ---- reads -------------------------------------------------------------

  private async read(
    entry: Entry,
    input: {
      readonly cursor: ExactU64;
      readonly maxBytes: number;
      readonly deadlineNativeMs: number;
      readonly signal: AbortSignal;
    },
  ): Promise<{ bytes: Uint8Array; eof: boolean }> {
    const state = this.requireStream(entry);
    if (!exact(input.cursor)) {
      throw failure(
        'STREAM_CURSOR_OUT_OF_RANGE',
        'read',
        'The read cursor is not an exact offset.',
      );
    }
    if (!positiveExact(input.maxBytes)) {
      throw failure(
        'ARGUMENT_INVALID',
        'read',
        'maxBytes must be a positive exact count.',
      );
    }
    if (input.cursor < state.outBase) {
      throw failure(
        'STREAM_OFFSET_MISMATCH',
        'read',
        'The read cursor names already delivered bytes.',
      );
    }
    if (state.outReadInFlight) {
      throw failure(
        'CONSUMER_MODE_CONFLICT',
        'read',
        'The readable direction already has a consumer.',
        {
          certainty: 'proved',
        },
      );
    }
    state.outReadInFlight = true;
    try {
      return await this.readOnce(entry, state, input);
    } finally {
      state.outReadInFlight = false;
    }
  }

  private async readOnce(
    entry: Entry,
    state: StreamState,
    input: {
      readonly cursor: ExactU64;
      readonly maxBytes: number;
      readonly deadlineNativeMs: number;
      readonly signal: AbortSignal;
    },
  ): Promise<{ bytes: Uint8Array; eof: boolean }> {
    const ready = await this.waitFor(
      state,
      () =>
        state.outEnd > input.cursor ||
        state.outEof === input.cursor ||
        state.failure !== null ||
        state.closedDirections.has('out'),
      input.deadlineNativeMs,
      input.signal,
    );
    if (state.failure !== null) throw state.failure;
    if (state.closedDirections.has('out'))
      throw failure(
        'ENDPOINT_CLOSED',
        'read',
        'The readable direction is closed.',
      );
    if (!ready) {
      // Late bytes stay buffered under this same cursor.
      throw failure('DEADLINE_EXPIRED', 'read', 'The read window elapsed.', {
        retryable: true,
      });
    }
    if (state.outEnd === input.cursor && state.outEof === input.cursor) {
      return { bytes: new Uint8Array(0), eof: true };
    }
    const available = state.outEnd - input.cursor;
    const take = Math.min(input.maxBytes, available, NATIVE_PIPE_READ_CHUNK);
    const start = input.cursor - state.outBase;
    const bytes = Uint8Array.from(
      state.outBuffer.subarray(start, start + take),
    );
    this.deliver(state, input.cursor, take);
    const eof = state.outEof !== null && input.cursor + take === state.outEof;
    return { bytes, eof };
  }

  private deliver(state: StreamState, cursor: ExactU64, length: number): void {
    const end = cursor + length;
    if (end > state.outBase) {
      const drop = end - state.outBase;
      state.outBase = end;
      state.outBuffer = state.outBuffer.subarray(drop);
    }
    const ack = state.outAck;
    if (ack !== null && end >= ack.start + ack.length) {
      // Acknowledge only after the whole bounded frame is consumed: a partial
      // read keeps the suffix buffered instead of asking the worker to resend it.
      this.acceptFrame(state);
    }
    this.wake(state);
  }

  // ---- writes ------------------------------------------------------------

  private async write(
    entry: Entry,
    input: {
      readonly offset: ExactU64;
      readonly bytes: Uint8Array;
      readonly deadlineNativeMs: number;
      readonly signal: AbortSignal;
    },
  ): Promise<WriteOutcome> {
    const state = this.requireStream(entry);
    if (state.closedDirections.has('in')) {
      throw failure(
        'ENDPOINT_CLOSED',
        'write',
        'The writable direction is closed.',
      );
    }
    if (!exact(input.offset) || input.offset !== state.inAccepted) {
      throw failure(
        'STREAM_OFFSET_MISMATCH',
        'write',
        'The write offset is not the accepted frontier.',
        {
          streamNumber: state.streamNumber,
          endpointId: entry.endpointId,
        },
      );
    }
    if (!(input.bytes instanceof Uint8Array)) {
      throw failure('ARGUMENT_INVALID', 'write', 'bytes must be a byte array.');
    }
    let sent = 0;
    try {
      while (sent < input.bytes.length) {
        if (state.failure !== null) throw state.failure;
        if (input.signal.aborted) {
          throw failure(
            'SESSION_RESET',
            'write',
            'The write lease was revoked.',
          );
        }
        if (this.port.now() >= input.deadlineNativeMs) break;
        if (state.inCredit <= 0) {
          const free = await this.waitFor(
            state,
            () => state.inCredit > 0 || state.failure !== null,
            input.deadlineNativeMs,
            input.signal,
          );
          if (state.failure !== null) throw state.failure;
          if (!free) break;
          continue;
        }
        const length = Math.min(
          input.bytes.length - sent,
          state.inCredit,
          NATIVE_PIPE_READ_CHUNK,
        );
        const chunk = input.bytes.subarray(sent, sent + length);
        try {
          this.port.sendData(state.streamNumber, state.inAccepted, chunk);
        } catch {
          if (sent > 0) break;
          await this.sleepSlice(state, input.deadlineNativeMs);
          continue;
        }
        sent += length;
        state.inAccepted += length;
        state.inCredit -= length;
        this.wake(state);
        // An accepted prefix is a completed attempt; the caller retries at the
        // new frontier instead of this call holding the remaining bytes.
        if (state.inCredit <= 0) break;
      }
    } catch (error) {
      const rejected = this.asError(error, 'write');
      return {
        kind: 'rejected',
        acceptedBytes: sent,
        writtenBytes: state.inWritten,
        certainty: rejected.certainty ?? 'proved',
        error: rejected,
      };
    }
    if (sent === 0 && input.bytes.length > 0) {
      const expired = this.port.now() >= input.deadlineNativeMs;
      return {
        kind: 'rejected',
        acceptedBytes: 0,
        writtenBytes: state.inWritten,
        certainty: 'proved',
        error: failure(
          expired ? 'DEADLINE_EXPIRED' : 'STREAM_CREDIT_TIMEOUT',
          'write',
          'No input credit was available.',
          { retryable: true },
        ),
      };
    }
    return {
      kind: 'accepted',
      acceptedBytes: sent,
      writtenBytes: state.inWritten,
      nextOffset: state.inAccepted,
      continued: false,
    };
  }

  // ---- settle ------------------------------------------------------------

  private async settle(
    entry: Entry,
    input: {
      readonly direction: StreamDirection;
      readonly deadlineNativeMs: number;
    },
  ): Promise<CleanupFacts> {
    const state = this.streamState(entry);
    if (this.retired) {
      // Retirement proves teardown, not that accepted bytes were written.
      return this.streamPending(entry, state);
    }
    if (input.direction === 'in') {
      const target = state.inAccepted;
      const done = await this.waitFor(
        state,
        () =>
          state.inWritten >= target ||
          this.inAccounted(state, target) ||
          state.failure !== null,
        input.deadlineNativeMs,
        null,
      );
      if (state.failure !== null || !done) {
        return this.streamPending(entry, state);
      }
      return { scope: null, complete: true, certainty: 'proved', pending: [] };
    }
    const target = state.outEnd;
    const done = await this.waitFor(
      state,
      () => state.outBase >= target || state.failure !== null,
      input.deadlineNativeMs,
      null,
    );
    if (state.failure !== null || !done) {
      return this.streamPending(entry, state);
    }
    return { scope: null, complete: true, certainty: 'proved', pending: [] };
  }

  private streamPending(entry: Entry, state: StreamState): CleanupFacts {
    return {
      scope: null,
      complete: false,
      certainty: 'uncertain',
      pending: ['stream:' + entry.endpointId + ':' + state.streamNumber],
    };
  }

  private inAccounted(state: StreamState, target: ExactU64): boolean {
    let covered = state.inWritten;
    const sorted = [...state.inDiscards].sort(
      (left, right) => left.start - right.start,
    );
    for (const range of sorted) {
      if (range.start > covered) return false;
      if (range.end > covered) covered = range.end;
      if (covered >= target) return true;
    }
    return covered >= target;
  }

  // ---- close -------------------------------------------------------------

  private closeListener(entry: Entry, deadline: number): Promise<CleanupFacts> {
    if (this.retired) {
      this.dropEntry(entry);
      return Promise.resolve({
        scope: null,
        complete: true,
        certainty: 'proved',
        pending: [],
      });
    }
    if (entry.state === 'closed') {
      return Promise.resolve(
        entry.lateListenerClose ?? {
          scope: null,
          complete: true,
          certainty: 'proved',
          pending: [],
        },
      );
    }
    return this.closeListenerEntry(entry, deadline);
  }

  private async closeListenerEntry(
    entry: Entry,
    deadline: number,
  ): Promise<CleanupFacts> {
    if (entry.listener === null)
      return this.pendingCleanup('native:' + entry.endpointId);
    entry.state = 'closing';
    const commandId = this.mint('pipe-listener-close');
    let reply: ObjectValue;
    try {
      reply = await this.execute(
        entry,
        'pipe-listener-close',
        {
          kind: 'pipe-listener-close',
          requestId: commandId,
          endpointId: entry.endpointId,
          listenerId: entry.listenerId,
          drainDeadlineNativeMs: deadline,
        },
        deadline,
      );
    } catch (error) {
      entry.state = 'failed';
      entry.error = this.asError(error, 'cleanup');
      if (entry.lateListenerClose !== null) return entry.lateListenerClose;
      return this.pendingCleanup('native:' + entry.endpointId);
    }
    const facts = this.adoptListenerClose(entry, reply, commandId);
    entry.lateListenerClose = facts;
    if (observedCleanup(facts)) {
      entry.state = 'closed';
      this.dropEntry(entry);
    } else {
      entry.state = 'failed';
      entry.error = failure(
        'ENDPOINT_CLOSED',
        'cleanup',
        'The listener teardown is unproved.',
      );
    }
    return facts;
  }

  private adoptListenerClose(
    entry: Entry,
    reply: ObjectValue,
    commandId: string,
  ): CleanupFacts {
    if (reply['requestId'] !== undefined && reply['requestId'] !== commandId) {
      throw failure(
        'PROTOCOL_VIOLATION',
        'cleanup',
        'The listener close acknowledgement changed its request identity.',
      );
    }
    if (
      reply['endpointId'] !== undefined &&
      reply['endpointId'] !== entry.endpointId
    ) {
      throw failure(
        'PROTOCOL_VIOLATION',
        'cleanup',
        'The listener close acknowledgement changed its endpoint identity.',
      );
    }
    if (reply['accepted'] !== true) {
      const error = replyError(reply);
      return {
        scope: null,
        complete: false,
        certainty: 'uncertain',
        pending: ['native:' + entry.endpointId, error.code],
      };
    }
    const cleanup = cleanupFacts(reply['cleanup']);
    const pending: string[] = [];
    const accepts = reply['pendingAccepts'];
    if (Array.isArray(accepts)) {
      for (const id of accepts) {
        if (typeof id === 'string') pending.push('accept:' + id);
      }
    }
    if (reply['closed'] !== true) pending.push('native:' + entry.endpointId);
    if (cleanup === null) {
      pending.push('wire:cleanup');
      return { scope: null, complete: false, certainty: 'uncertain', pending };
    }
    pending.push(...cleanup.pending);
    return {
      scope: null,
      complete:
        cleanup.complete &&
        cleanup.certainty === 'proved' &&
        reply['closed'] === true &&
        pending.length === 0,
      certainty: cleanup.certainty,
      pending,
    };
  }

  private closeEntry(
    entry: Entry,
    direction: StreamDirection | undefined,
    deadline: number,
  ): Promise<PipeCloseObservation> {
    const key: CloseKey = direction ?? 'whole';
    const inFlight = entry.closeInFlight.get(key);
    if (inFlight !== undefined) return inFlight;
    const promise = this.performClose(entry, direction, deadline).finally(
      () => {
        entry.closeInFlight.delete(key);
      },
    );
    entry.closeInFlight.set(key, promise);
    return promise;
  }

  private async performClose(
    entry: Entry,
    direction: StreamDirection | undefined,
    deadline: number,
  ): Promise<PipeCloseObservation> {
    if (this.retired) {
      const state = entry.stream;
      this.dropEntry(entry);
      return {
        scope: null,
        complete: true,
        certainty: 'proved',
        pending: [],
        closedDirections:
          direction === undefined
            ? entry.oneWay === null
              ? ['out', 'in']
              : [entry.oneWay]
            : [direction],
        disposition:
          state !== null && state.outDiscardRanges.length > 0
            ? 'discarded'
            : 'drained',
        discarded:
          state === null
            ? []
            : state.outDiscardRanges.map((range) => ({
                direction: 'out' as StreamDirection,
                start: range.start,
                end: range.end,
              })),
      };
    }
    const state = this.streamState(entry);
    entry.state = 'closing';
    const commandId = this.mint('pipe-connection-close');
    const request: ObjectValue = {
      kind: 'pipe-connection-close',
      requestId: commandId,
      endpointId: entry.endpointId,
      streamNumber: state.streamNumber,
      finalOffsetIn: state.inAccepted,
      drainDeadlineNativeMs: deadline,
    };
    if (direction !== undefined) request['direction'] = direction;
    let reply: ObjectValue;
    try {
      reply = await this.execute(
        entry,
        'pipe-connection-close',
        request,
        deadline,
        direction,
      );
    } catch (error) {
      return this.unprovedClose(
        entry,
        direction,
        deadline,
        this.asError(error, 'cleanup'),
      );
    }
    const parsed = this.parseCloseAck(entry, state, direction, reply);
    if (parsed.failure !== null) {
      return this.unprovedClose(entry, direction, deadline, parsed.failure);
    }
    const proven = await this.awaitOutPrefix(state, parsed, deadline);
    const flushed = direction === 'in' ? true : this.flushAck(state);
    const complete = parsed.nativeComplete && proven && flushed;
    const pending = [...parsed.pending];
    if (!proven) pending.push('data:' + entry.endpointId + ':out');
    if (!parsed.nativeComplete) pending.push('native:' + entry.endpointId);
    if (!flushed) pending.push('control:out');
    const observation = this.closeObservation(parsed, complete, pending);
    if (complete) {
      this.finalizeClose(entry, direction, parsed);
    } else {
      entry.state = 'failed';
      entry.error = failure(
        'ENDPOINT_CLOSED',
        'cleanup',
        'The connection teardown is unproved.',
      );
      entry.lastClose = observation;
    }
    return entry.lastClose ?? observation;
  }

  /** The ack never proves the DATA prefix; wait for data or exact discards. */
  private async awaitOutPrefix(
    state: StreamState,
    parsed: CloseParse,
    deadline: number,
  ): Promise<boolean> {
    const final = parsed.finalOffsetOut;
    if (final === null) return true;
    if (this.outPrefixProven(state, final, parsed.discarded)) return true;
    return this.waitFor(
      state,
      () =>
        this.outPrefixProven(state, final, parsed.discarded) ||
        state.failure !== null,
      deadline,
      null,
    );
  }

  private parseCloseAck(
    entry: Entry,
    state: StreamState,
    direction: StreamDirection | undefined,
    reply: ObjectValue,
  ): CloseParse {
    const refused = reply['accepted'] !== true;
    if (refused) {
      return {
        failure: replyError(reply),
        nativeComplete: false,
        pending: ['native:' + entry.endpointId],
        closedDirections: [],
        disposition: 'discarded',
        discarded: [],
        finalOffsetOut: null,
      };
    }
    if (
      reply['streamNumber'] !== undefined &&
      reply['streamNumber'] !== state.streamNumber
    ) {
      return {
        failure: failure(
          'PROTOCOL_VIOLATION',
          'cleanup',
          'The close acknowledgement names another stream.',
        ),
        nativeComplete: false,
        pending: ['wire:stream'],
        closedDirections: [],
        disposition: 'discarded',
        discarded: [],
        finalOffsetOut: null,
      };
    }
    const pending: string[] = [];
    let wireBroken = false;
    const closedDirections: StreamDirection[] = [];
    const rawDirections = reply['closedDirections'];
    if (!Array.isArray(rawDirections)) {
      return {
        failure: failure(
          'PROTOCOL_VIOLATION',
          'cleanup',
          'The close acknowledgement has no closed direction list.',
        ),
        nativeComplete: false,
        pending: ['wire:closed'],
        closedDirections: [],
        disposition: 'discarded',
        discarded: [],
        finalOffsetOut: null,
      };
    }
    for (const value of rawDirections) {
      if (value === 'in' || value === 'out') {
        if (!closedDirections.includes(value)) closedDirections.push(value);
      } else {
        pending.push('wire:closed');
        wireBroken = true;
      }
    }
    if (direction !== undefined) {
      if (!closedDirections.includes(direction)) {
        pending.push('wire:closed');
        wireBroken = true;
      }
      if (closedDirections.some((value) => value !== direction)) {
        pending.push('wire:closed');
        wireBroken = true;
      }
    } else if (closedDirections.length !== state.expectedDirections) {
      pending.push('native:' + entry.endpointId);
      wireBroken = true;
    }
    const cleanup = cleanupFacts(reply['cleanup']);
    if (cleanup === null) {
      pending.push('wire:cleanup');
      wireBroken = true;
    } else {
      pending.push(...cleanup.pending);
    }
    const disposition =
      reply['disposition'] === 'discarded' ? 'discarded' : 'drained';
    const discarded: Array<{
      direction: StreamDirection;
      start: ExactU64;
      end: ExactU64;
    }> = [];
    let discardUncertain = false;
    if (Array.isArray(reply['discarded'])) {
      for (const value of reply['discarded']) {
        const range = discardValue(value);
        const which = object(value) ? value['direction'] : undefined;
        if (range === null || (which !== 'in' && which !== 'out')) {
          // The frozen correction requires {direction,start,end}; never invent it.
          discardUncertain = true;
          continue;
        }
        if (direction !== undefined && which !== direction) {
          discardUncertain = true;
          continue;
        }
        discarded.push({
          direction: which,
          start: range.start,
          end: range.end,
        });
      }
    } else {
      discardUncertain = true;
    }
    if (discardUncertain) {
      pending.push('wire:discard');
      wireBroken = true;
    }
    const finalOffsetOut = reply['finalOffsetOut'];
    let finalExact: ExactU64 | null = null;
    if (exact(finalOffsetOut)) finalExact = finalOffsetOut;
    else {
      pending.push('wire:final-offset');
      wireBroken = true;
    }
    if (reply['pendingOut'] === true)
      pending.push('data:' + entry.endpointId + ':out');
    const closed = reply['closed'] === true;
    if (!closed) {
      pending.push('native:' + entry.endpointId);
      wireBroken = true;
    }
    if (finalExact !== null && finalExact < state.outEnd) {
      pending.push('wire:final-offset');
      wireBroken = true;
    }
    // Identical ranges may arrive through onStatus and the request observer.
    // Union them exactly instead of accumulating or replacing the whole set.
    state.outDiscardRanges = mergeRanges([
      ...state.outDiscardRanges,
      ...discarded.filter((range) => range.direction === 'out'),
    ]);
    const nativeComplete =
      closed &&
      cleanup !== null &&
      cleanup.complete &&
      cleanup.certainty === 'proved' &&
      !wireBroken;
    return {
      failure: null,
      nativeComplete,
      pending: [...new Set(pending)],
      closedDirections,
      disposition: discardUncertain ? 'discarded' : disposition,
      discarded,
      finalOffsetOut: finalExact,
    };
  }

  private async unprovedClose(
    entry: Entry,
    direction: StreamDirection | undefined,
    deadline: number,
    error: OperationError,
  ): Promise<PipeCloseObservation> {
    // A close ack that arrives after this observer must still be adopted.
    await this.waitForEntryChange(
      entry,
      Math.min(deadline, this.port.now() + LATE_CLOSE_BUDGET_MS),
    );
    if (entry.lastClose !== null && entry.lastClose.pending.length > 0) {
      return entry.lastClose;
    }
    entry.state = 'failed';
    entry.error = entry.error ?? error;
    return {
      scope: null,
      complete: false,
      certainty: 'uncertain',
      pending: ['native:' + entry.endpointId],
      closedDirections: direction === undefined ? [] : [direction],
      disposition: 'discarded',
      discarded: [],
    };
  }

  // ---- event routing -----------------------------------------------------

  onOpen(payload: ObjectValue): void {
    const endpointId = payload['endpointId'];
    const entry =
      typeof endpointId === 'string' ? this.entries.get(endpointId) : undefined;
    if (
      entry === undefined ||
      (entry.kind !== 'connection' && entry.oneWay === null)
    ) {
      this.rejectOpen(payload, 'The pipe OPEN names no pending connection.');
      return;
    }
    if (entry.state === 'closed') {
      this.rejectOpen(payload, 'The pipe connection is already closed.');
      return;
    }
    const number = payload['streamNumber'];
    const direction = payload['direction'];
    const incarnation = this.port.incarnation();
    const invalid =
      !positiveExact(number) ||
      (direction !== 'in' && direction !== 'out') ||
      !object(payload['owner']) ||
      !sameOwner(entry.owner, payload['owner']) ||
      payload['operationId'] !== null ||
      payload['media'] !== 'bytes' ||
      payload['halfClose'] !== 'unsupported' ||
      payload['finalOffset'] !== null ||
      incarnation === null ||
      payload['workerIncarnation'] !== incarnation ||
      payload['kindName'] !==
        (direction === 'out' ? 'endpoint-source' : 'endpoint-sink') ||
      this.port.numberInUse(number);
    if (invalid) {
      this.failStream(
        entry,
        failure(
          'PROTOCOL_VIOLATION',
          'admission',
          'The pipe OPEN does not match its owner, incarnation or direction.',
        ),
      );
      this.rejectOpen(
        payload,
        'The pipe OPEN does not match its owner, incarnation or direction.',
      );
      return;
    }
    if (entry.stream !== null && entry.stream.streamNumber !== number) {
      this.failStream(
        entry,
        failure(
          'PROTOCOL_VIOLATION',
          'admission',
          'A duplex pipe OPEN changed its stream number.',
        ),
      );
      this.rejectOpen(payload, 'A duplex pipe OPEN changed its stream number.');
      return;
    }
    if (this.byNumber.has(number) && this.byNumber.get(number) !== entry) {
      this.failStream(
        entry,
        failure(
          'PROTOCOL_VIOLATION',
          'admission',
          'The pipe OPEN reuses another pipe stream number.',
        ),
      );
      this.rejectOpen(
        payload,
        'The pipe OPEN reuses another pipe stream number.',
      );
      return;
    }
    if (entry.stream === null) {
      entry.stream = {
        endpointId: entry.endpointId,
        owner: { ...entry.owner },
        workerIncarnation: incarnation,
        directions: new Set(),
        expectedDirections: entry.oneWay === null ? 2 : 1,
        streamNumber: number,
        opened: false,
        outBase: 0,
        outEnd: 0,
        outEof: null,
        outBuffer: Buffer.alloc(0),
        outAck: null,
        ackRetry: null,
        ackFailedSince: null,
        outDiscardRanges: [],
        outReadInFlight: false,
        inAccepted: 0,
        inWritten: 0,
        inCredit: 0,
        inDiscards: [],
        closedDirections: new Set(),
        fullClosed: false,
        failure: null,
        waiters: new Set(),
      };
      this.byNumber.set(number, entry);
    }
    const state = entry.stream;
    if (entry.oneWay !== null && entry.oneWay !== direction) {
      this.failStream(
        entry,
        failure(
          'PROTOCOL_VIOLATION',
          'admission',
          'The one-way endpoint opened the wrong direction.',
        ),
      );
      this.rejectOpen(
        payload,
        'The one-way endpoint opened the wrong direction.',
      );
      return;
    }
    if (state.directions.has(direction)) {
      this.failStream(
        entry,
        failure(
          'PROTOCOL_VIOLATION',
          'admission',
          'The pipe OPEN repeated a direction.',
        ),
      );
      this.rejectOpen(payload, 'The pipe OPEN repeated a direction.');
      return;
    }
    state.directions.add(direction);
    state.opened = state.directions.size === state.expectedDirections;
    try {
      this.port.sendControl({
        kind: 'open-ack',
        streamNumber: number,
        accepted: true,
      });
    } catch {
      this.failStream(
        entry,
        failure(
          'BACKEND_UNAVAILABLE',
          'admission',
          'The open acknowledgement could not be queued.',
        ),
      );
    }
    this.wake(state);
  }

  private rejectOpen(payload: ObjectValue, message: string): void {
    const number = payload['streamNumber'];
    if (!positiveExact(number)) return;
    try {
      this.port.sendControl({
        kind: 'open-ack',
        streamNumber: number,
        accepted: false,
        error: { code: 'PROTOCOL_VIOLATION', message },
      });
    } catch {
      // The worker fails the stream after its acknowledgement timeout.
    }
  }

  onData(frame: Frame): void {
    if (!this.options.enabled) return;
    const entry = this.byNumber.get(frame.header.streamNumber);
    const state = entry?.stream ?? null;
    if (entry === undefined || state === null) return;
    if (frame.header.direction !== 'out') {
      this.failStream(
        entry,
        failure(
          'PROTOCOL_VIOLATION',
          'running',
          'Worker DATA must use the out direction.',
        ),
      );
      return;
    }
    if (frame.header.byteOffset !== state.outEnd) {
      this.failStream(
        entry,
        failure(
          'STREAM_OFFSET_MISMATCH',
          'running',
          'Pipe DATA is not continuous.',
        ),
      );
      return;
    }
    if (frame.payload.length > NATIVE_PIPE_READ_CHUNK) {
      this.failStream(
        entry,
        failure(
          'PROTOCOL_VIOLATION',
          'running',
          'Pipe DATA exceeds the read chunk.',
        ),
      );
      return;
    }
    if (
      state.outBuffer.length + frame.payload.length >
      NATIVE_PIPE_OUT_QUEUE_MAX
    ) {
      this.failStream(
        entry,
        failure(
          'CAPACITY_EXCEEDED',
          'running',
          'The pipe output queue is full.',
        ),
      );
      return;
    }
    const bytes = Buffer.from(frame.payload);
    if (state.outAck !== null) {
      // The worker holds only one unacknowledged frame; a second one would
      // starve the retained suffix and is a protocol violation.
      this.failStream(
        entry,
        failure(
          'PROTOCOL_VIOLATION',
          'running',
          'Pipe DATA arrived while an acknowledgement was pending.',
        ),
      );
      return;
    }
    state.outBuffer = Buffer.concat([state.outBuffer, bytes]);
    state.outEnd += bytes.length;
    state.outAck = { start: frame.header.byteOffset, length: bytes.length };
    if (entry.state !== 'ready') {
      // A closing or failed stream has no destructive consumer left; accept the
      // buffered frame so the worker can prove its close.
      this.acceptFrame(state);
    }
    this.wake(state);
  }

  onControl(frame: Frame): void {
    if (!this.options.enabled) return;
    switch (frame.header.frameType) {
      case FRAME_TYPE.OPEN: {
        let payload: unknown;
        try {
          payload = JSON.parse(frame.payload.toString('utf8'));
        } catch {
          return;
        }
        if (object(payload)) this.onOpen(payload);
        return;
      }
      case FRAME_TYPE.EOF: {
        const entry = this.byNumber.get(frame.header.streamNumber);
        if (entry === undefined || entry.stream === null) return;
        if (frame.header.direction !== 'out') {
          this.failStream(
            entry,
            failure(
              'PROTOCOL_VIOLATION',
              'running',
              'Worker EOF must use the out direction.',
            ),
          );
          return;
        }
        if (frame.header.byteOffset < entry.stream.outEnd) {
          this.failStream(
            entry,
            failure(
              'STREAM_OFFSET_MISMATCH',
              'running',
              'Worker EOF precedes received bytes.',
            ),
          );
          return;
        }
        entry.stream.outEof = frame.header.byteOffset;
        this.acceptFrame(entry.stream);
        this.wake(entry.stream);
        return;
      }
      case FRAME_TYPE.STATUS: {
        try {
          const payload = JSON.parse(frame.payload.toString('utf8'));
          if (object(payload)) this.onStatus(payload);
        } catch {
          return;
        }
        return;
      }
      case FRAME_TYPE.ERROR: {
        let payload: unknown;
        try {
          payload = JSON.parse(frame.payload.toString('utf8'));
        } catch {
          return;
        }
        if (!object(payload)) return;
        const number = payload['streamNumber'];
        if (positiveExact(number)) {
          const entry = this.byNumber.get(number);
          if (entry !== undefined) {
            this.failStream(entry, {
              code: (typeof payload['code'] === 'string'
                ? payload['code']
                : 'NATIVE_ERROR') as ErrorCode,
              phase: 'running',
              message:
                typeof payload['message'] === 'string'
                  ? payload['message']
                  : 'The worker reported a pipe error.',
              retryable: false,
            });
          }
        }
        return;
      }
      default:
        return;
    }
  }

  onStatus(payload: ObjectValue): void {
    if (!this.options.enabled) return;
    const kind = payload['kind'];
    if (typeof kind !== 'string') return;
    if (kind === 'credit') {
      const number = payload['streamNumber'];
      const bytes = payload['bytes'];
      if (!positiveExact(number) || !exact(bytes)) return;
      const entry = this.byNumber.get(number);
      if (entry?.stream === undefined || entry?.stream === null) return;
      if (payload['direction'] !== 'in') return;
      entry.stream.inCredit = Math.min(
        NATIVE_PIPE_MAX_IN_CREDIT,
        entry.stream.inCredit + bytes,
      );
      this.flushAck(entry.stream);
      this.wake(entry.stream);
      return;
    }
    if (kind === 'pipe-progress') {
      this.onProgress(payload);
      return;
    }
    if (kind === 'error') {
      const number = payload['streamNumber'];
      if (positiveExact(number)) {
        const entry = this.byNumber.get(number);
        if (entry !== undefined) {
          this.failStream(entry, {
            code: (typeof payload['code'] === 'string'
              ? payload['code']
              : 'NATIVE_ERROR') as ErrorCode,
            phase: 'running',
            message:
              typeof payload['message'] === 'string'
                ? payload['message']
                : 'The worker reported a pipe error.',
            retryable: false,
          });
        }
      }
      return;
    }
    if (kind.endsWith('-ack')) this.adoptLateAck(kind, payload);
  }

  private onProgress(payload: ObjectValue): void {
    const number = payload['streamNumber'];
    if (!positiveExact(number)) return;
    const entry = this.byNumber.get(number);
    const state = entry?.stream ?? null;
    if (entry === undefined || state === null) return;
    if (
      payload['endpointId'] !== entry.endpointId ||
      payload['direction'] !== 'in'
    )
      return;
    const accepted = payload['acceptedOffset'];
    const written = payload['writtenOffset'];
    if (!exact(accepted) || !exact(written) || written > accepted) {
      this.failStream(
        entry,
        failure('PROTOCOL_VIOLATION', 'running', 'Pipe progress is not exact.'),
      );
      return;
    }
    // Bytes handed to the wire may still be in flight, so the worker's accepted
    // frontier trails ours; it can never run ahead of what this adapter sent.
    if (accepted > state.inAccepted || written < state.inWritten) {
      this.failStream(
        entry,
        failure('PROTOCOL_VIOLATION', 'running', 'Pipe progress regressed.'),
      );
      return;
    }
    state.inWritten = written;
    if (Array.isArray(payload['discarded'])) {
      const ranges: DiscardRange[] = [];
      for (const value of payload['discarded']) {
        const range = discardValue(value);
        if (range === null) {
          this.failStream(
            entry,
            failure(
              'PROTOCOL_VIOLATION',
              'running',
              'Pipe discard ranges are not exact.',
            ),
          );
          return;
        }
        ranges.push(range);
      }
      state.inDiscards = ranges.sort((left, right) => left.start - right.start);
    }
    this.wake(state);
  }

  private adoptLateAck(kind: string, payload: ObjectValue): void {
    const requestId = payload['requestId'];
    if (typeof requestId !== 'string') return;
    const command = this.commands.get(requestId);
    if (command === undefined) return;
    command.outcome = 'observed';
    if (!command.observerSettled) {
      // The root router reports STATUS before the pending request settles. A
      // timely acknowledgement belongs to the active observer and must never
      // be treated as a late completion.
      return;
    }
    const entry = this.entries.get(command.entryKey);
    if (entry === undefined) return;
    if (kind === 'pipe-connection-close-ack' && entry.stream !== null) {
      this.adoptCloseAck(entry, command, payload);
      return;
    }
    if (
      (kind === 'pipe-accept-ack' ||
        kind === 'pipe-connect-ack' ||
        (kind === 'pipe-listen-ack' && entry.oneWay !== null)) &&
      payload['accepted'] === true &&
      positiveExact(payload['streamNumber']) &&
      entry.stream !== null &&
      entry.state !== 'ready' &&
      entry.lastClose === null
    ) {
      // A genuinely late connection is closed exactly, never delivered.
      entry.error = null;
      entry.state = 'closing';
      void this.closeEntry(
        entry,
        undefined,
        this.port.now() + LATE_CLOSE_BUDGET_MS,
      ).catch(() => undefined);
      this.wakeEntry(entry);
      return;
    }
    if (
      kind === 'pipe-listen-ack' &&
      payload['accepted'] === true &&
      entry.kind === 'listener' &&
      entry.state !== 'ready'
    ) {
      try {
        entry.listener ??= this.adoptListenerReply(entry, payload);
      } catch {
        this.wakeEntry(entry);
        return;
      }
      entry.incarnation ??= this.port.incarnation();
      entry.state = 'closing';
      void this.closeListenerEntry(
        entry,
        this.port.now() + LATE_CLOSE_BUDGET_MS,
      ).catch(() => undefined);
      this.wakeEntry(entry);
      return;
    }
    if (kind === 'pipe-listener-close-ack') {
      const facts = this.adoptListenerClose(
        entry,
        payload,
        String(payload['requestId'] ?? ''),
      );
      entry.lateListenerClose = facts;
      if (observedCleanup(facts) && entry.state !== 'ready')
        this.dropEntry(entry);
      this.wakeEntry(entry);
      return;
    }
    this.wakeEntry(entry);
  }

  /** One close-proof path for active and late acknowledgements. */
  private adoptCloseAck(
    entry: Entry,
    command: CommandRecord,
    payload: ObjectValue,
  ): void {
    const state = entry.stream;
    if (state === null) return;
    const parsed = this.parseCloseAck(entry, state, command.direction, payload);
    if (parsed.failure !== null) {
      entry.lastClose = this.closeObservation(parsed, false, [
        'native:' + entry.endpointId,
      ]);
      this.wakeEntry(entry);
      return;
    }
    this.retainClosePending(entry, parsed);
    const final = parsed.finalOffsetOut;
    const proven =
      final === null || this.outPrefixProven(state, final, parsed.discarded);
    const flushed = command.direction === 'in' ? true : this.flushAck(state);
    if (parsed.nativeComplete && proven && flushed) {
      this.finalizeClose(entry, command.direction, parsed);
      return;
    }
    // Keep the binding until the exact data or discard frontier is proved.
    entry.state = 'closing';
    this.finishLateClose(entry, command.direction, parsed);
    this.wakeEntry(entry);
  }

  private finishLateClose(
    entry: Entry,
    direction: StreamDirection | undefined,
    parsed: CloseParse,
  ): void {
    if (this.lateCloses.has(entry)) return;
    const run = (async () => {
      const state = entry.stream;
      if (state === null) return;
      const deadline = this.port.now() + LATE_CLOSE_BUDGET_MS;
      const final = parsed.finalOffsetOut;
      if (final !== null) {
        await this.waitFor(
          state,
          () =>
            this.outPrefixProven(state, final, parsed.discarded) ||
            state.failure !== null,
          deadline,
          null,
        );
      }
      const proven =
        final === null || this.outPrefixProven(state, final, parsed.discarded);
      const flushed = direction === 'in' ? true : this.flushAck(state);
      if (parsed.nativeComplete && proven && flushed) {
        this.finalizeClose(entry, direction, parsed);
      }
      this.wakeEntry(entry);
    })().finally(() => {
      this.lateCloses.delete(entry);
    });
    this.lateCloses.set(entry, run);
  }

  private retainClosePending(entry: Entry, parsed: CloseParse): void {
    const state = entry.stream;
    if (state === null) return;
    const pending = [...parsed.pending];
    if (
      parsed.finalOffsetOut !== null &&
      !this.outPrefixProven(state, parsed.finalOffsetOut, parsed.discarded)
    ) {
      pending.push('data:' + entry.endpointId + ':out');
    }
    entry.lastClose = this.closeObservation(parsed, false, pending);
  }

  private closeObservation(
    parsed: CloseParse,
    complete: boolean,
    pending: readonly string[],
  ): PipeCloseObservation {
    return {
      scope: null,
      complete,
      certainty: complete ? 'proved' : 'uncertain',
      pending: complete ? [] : [...new Set(pending)],
      closedDirections: parsed.closedDirections,
      disposition: parsed.disposition,
      discarded: parsed.discarded,
    };
  }

  private finalizeClose(
    entry: Entry,
    direction: StreamDirection | undefined,
    parsed: CloseParse,
  ): void {
    const state = entry.stream;
    if (state === null) return;
    if (parsed.closedDirections.includes('out')) {
      // Transport arrival is not delivery to the caller. Closing the readable
      // direction disposes any still-buffered suffix and reports that exact loss.
      state.outDiscardRanges = mergeRanges([
        ...state.outDiscardRanges,
        ...(state.outBuffer.length === 0
          ? []
          : [{ start: state.outBase, end: state.outEnd }]),
      ]);
      parsed.discarded = [
        ...parsed.discarded.filter((range) => range.direction !== 'out'),
        ...state.outDiscardRanges.map((range) => ({
          direction: 'out' as const,
          ...range,
        })),
      ];
      if (parsed.discarded.length > 0) parsed.disposition = 'discarded';
      state.outBuffer = Buffer.alloc(0);
      state.outAck = null;
    }
    for (const closed of parsed.closedDirections)
      state.closedDirections.add(closed);
    this.wake(state);
    entry.lastClose = this.closeObservation(parsed, true, []);
    entry.error = null;
    if (direction === undefined) {
      state.fullClosed = true;
      state.outBuffer = Buffer.alloc(0);
      entry.state = 'closed';
      this.dropEntry(entry);
      return;
    }
    entry.state = 'ready';
  }

  private outPrefixProven(
    state: StreamState,
    finalOffsetOut: ExactU64,
    discarded: ReadonlyArray<{
      direction: StreamDirection;
      start: ExactU64;
      end: ExactU64;
    }>,
  ): boolean {
    if (state.outEnd >= finalOffsetOut) return true;
    let covered = state.outEnd;
    const ranges = discarded
      .filter((range) => range.direction === 'out')
      .sort((left, right) => left.start - right.start);
    for (const range of ranges) {
      if (range.start > covered) return false;
      if (range.end > covered) covered = range.end;
      if (covered >= finalOffsetOut) return true;
    }
    return covered >= finalOffsetOut;
  }

  private readonly lateCloses = new WeakMap<Entry, Promise<void>>();

  /** Accept one buffered frame: attempt its whole-frame acknowledgement. */
  private acceptFrame(state: StreamState): void {
    if (state.outAck === null) return;
    const accepted = state.outAck.length;
    state.outAck = null;
    this.sendAck(state, accepted);
  }

  private sendAck(state: StreamState, acceptedBytes: number): boolean {
    try {
      this.port.sendControl({
        kind: 'output-ack',
        streamNumber: state.streamNumber,
        acceptedBytes,
      });
    } catch {
      // The control queue refused before acceptance. Retain the acknowledgement
      // for retry; no delivered byte is redelivered or dropped.
      state.ackRetry = acceptedBytes;
      state.ackFailedSince ??= this.port.now();
      if (
        this.port.now() - state.ackFailedSince >= OUTPUT_ACK_RETRY_MS &&
        state.failure === null
      ) {
        state.failure = failure(
          'CONTROL_CAPACITY',
          'running',
          'The control channel could not accept an output acknowledgement.',
        );
      }
      return false;
    }
    state.ackRetry = null;
    state.ackFailedSince = null;
    return true;
  }

  /** Retry a failed acknowledgement. This is not a resend timer for bytes. */
  private flushAck(state: StreamState): boolean {
    if (state.ackRetry === null) return true;
    return this.sendAck(state, state.ackRetry);
  }

  // ---- command execution ------------------------------------------------

  private async execute(
    entry: Entry,
    kind: CommandKind,
    payload: ObjectValue,
    deadline: number,
    direction?: StreamDirection,
  ): Promise<ObjectValue> {
    this.checkLive(deadline);
    const requestId = payload['requestId'];
    if (typeof requestId !== 'string') {
      throw failure(
        'INTERNAL',
        'admission',
        'The command has no request identity.',
      );
    }
    // Capacity is refused before any native effect, never by evicting an
    // unresolved one.
    if (this.commands.size >= NATIVE_PIPE_MAX_COMMANDS) this.pruneCommands();
    if (this.commands.size >= NATIVE_PIPE_MAX_COMMANDS) {
      throw failure(
        'CAPACITY_EXCEEDED',
        'queue',
        'The pipe command ledger is full.',
      );
    }
    const record: CommandRecord = {
      id: requestId,
      entryKey: entry.endpointId,
      kind,
      ...(direction === undefined ? {} : { direction }),
      observerSettled: false,
      outcome: 'pending',
    };
    this.commands.set(requestId, record);
    try {
      const reply = await this.port.request(
        { ...payload, transport: NATIVE_PIPE_TRANSPORT },
        deadline,
      );
      record.outcome = 'observed';
      return reply;
    } catch (cause) {
      if (isControlNotSentCause(cause)) {
        // No native effect exists; resolve the ledger so cleanup is not blocked.
        record.outcome = 'observed';
      }
      throw this.atDeadline(cause, deadline);
    } finally {
      // Settlement of the observer is not settlement of the native effect.
      record.observerSettled = true;
    }
  }

  /**
   * The control waiter reports the bound that won (caller deadline vs host
   * control cap) with a typed cause. Do not recast a control-cap timeout into
   * a caller DEADLINE_EXPIRED from message text after a late resume. Native
   * deadline replies still normalize retryable here.
   */
  private atDeadline(cause: unknown, _deadline: number): unknown {
    if (!object(cause)) return cause;
    if (cause['code'] === 'DEADLINE_EXPIRED') {
      return cause['retryable'] === true
        ? cause
        : { ...(cause as unknown as OperationError), retryable: true };
    }
    return cause;
  }

  /** Evict only commands whose native acknowledgement was actually observed. */
  private pruneCommands(): void {
    if (this.commands.size <= NATIVE_PIPE_MAX_COMMANDS) return;
    for (const [id, command] of this.commands) {
      if (this.commands.size <= NATIVE_PIPE_MAX_COMMANDS) break;
      if (command.observerSettled && command.outcome !== 'pending')
        this.commands.delete(id);
    }
  }

  private mint(kind: CommandKind): string {
    this.sequence += 1;
    return `tr.${this.sequence}.${kind}.${randomBytes(4).toString('hex')}`;
  }

  private checkLive(deadline?: number): void {
    if (this.retired)
      throw failure('OPERATION_TERMINAL', 'admission', 'The worker retired.');
    if (this.lost !== null) throw this.lost;
    if (deadline !== undefined && this.port.now() >= deadline) {
      throw failure(
        'DEADLINE_EXPIRED',
        'admission',
        'The pipe command deadline already elapsed.',
      );
    }
  }

  private assertEnabled(): void {
    if (!this.options.enabled) {
      throw failure(
        'CAPABILITY_UNAVAILABLE',
        'admission',
        'The native pipe transport is disabled.',
        {
          capability: 'io.pipe.local-duplex',
        },
      );
    }
    if (this.retired)
      throw failure('OPERATION_TERMINAL', 'admission', 'The worker retired.');
    if (this.lost !== null) throw this.lost;
  }

  // ---- worker events -----------------------------------------------------

  workerFailed(reason: OperationError): void {
    this.lost = reason;
    for (const entry of this.entries.values()) {
      // Loss wakes observers but is not cleanup proof: ownership stays retained.
      if (entry.state === 'opening') {
        entry.state = 'failed';
        entry.error = reason;
        entry.failReady(reason);
      }
      if (entry.stream !== null) {
        entry.stream.failure ??= reason;
        this.wake(entry.stream);
      }
      this.wakeEntry(entry);
    }
  }

  workerRetired(): void {
    this.retired = true;
    const error = failure(
      'OPERATION_TERMINAL',
      'cleanup',
      'The worker exact retirement is proved.',
    );
    for (const entry of this.entries.values()) {
      this.rememberResolved(entry);
      if (entry.state === 'opening') {
        entry.failReady(error);
      }
      if (entry.stream !== null) {
        entry.stream.failure = error;
        this.wake(entry.stream);
      }
      this.wakeEntry(entry);
      this.releaseAbort(entry);
    }
    this.entries.clear();
    this.byUserRequest.clear();
    this.byNumber.clear();
    this.listenersById.clear();
    this.commands.clear();
  }

  // ---- helpers -----------------------------------------------------------

  private failStream(entry: Entry, error: OperationError): void {
    if (entry.stream !== null) {
      entry.stream.failure ??= error;
      this.wake(entry.stream);
    }
    if (entry.state === 'opening') {
      entry.state = 'failed';
      entry.error ??= error;
      entry.failReady(entry.error);
    } else {
      entry.error ??= error;
    }
  }

  private pendingCleanup(tag: string): CleanupFacts {
    return {
      scope: null,
      complete: false,
      certainty: 'uncertain',
      pending: [tag],
    };
  }

  private cleanupFromClose(
    entry: Entry,
    observation: PipeCloseObservation,
  ): CleanupFacts {
    if (
      observation.complete &&
      observation.certainty === 'proved' &&
      observation.pending.length === 0
    ) {
      return { scope: null, complete: true, certainty: 'proved', pending: [] };
    }
    return {
      scope: null,
      complete: false,
      certainty: 'uncertain',
      pending: [
        ...new Set([...observation.pending, 'native:' + entry.endpointId]),
      ],
    };
  }

  private releaseAbort(entry: Entry): void {
    if (entry.abortHandler === null) return;
    entry.signal.removeEventListener('abort', entry.abortHandler);
    entry.abortHandler = null;
  }

  private rememberResolved(entry: Entry): void {
    this.resolved.delete(entry.endpointId);
    this.resolved.set(entry.endpointId, {
      identity: identityKey(entry.owner, entry.userRequestId),
      kind: entry.kind,
    });
    while (this.resolved.size > MAX_COMPLETED) {
      const oldest = this.resolved.keys().next();
      if (oldest.done === true) break;
      this.resolved.delete(oldest.value);
    }
  }

  private dropEntry(entry: Entry): void {
    this.releaseAbort(entry);
    this.rememberResolved(entry);
    if (entry.stream !== null) {
      for (const waiter of entry.stream.waiters) waiter();
      entry.stream.waiters.clear();
      if (this.byNumber.get(entry.stream.streamNumber) === entry) {
        this.byNumber.delete(entry.stream.streamNumber);
      }
    }
    this.entries.delete(entry.endpointId);
    if (entry.kind === 'listener' && entry.listenerId !== null) {
      if (this.listenersById.get(entry.listenerId) === entry) {
        this.listenersById.delete(entry.listenerId);
      }
    }
    if (this.byUserRequest.get(entry.userRequestId) === entry) {
      this.byUserRequest.delete(entry.userRequestId);
    }
    for (const [id, command] of this.commands) {
      if (command.entryKey === entry.endpointId) this.commands.delete(id);
    }
    this.wakeEntry(entry);
  }

  private sameEntryOwner(entry: Entry, owner: Owner): boolean {
    return (
      entry.owner.hostId === owner.hostId &&
      entry.owner.brokerInstance === owner.brokerInstance &&
      entry.owner.sessionId === owner.sessionId &&
      entry.owner.generation === owner.generation
    );
  }

  private wake(state: StreamState): void {
    for (const waiter of [...state.waiters]) waiter();
    state.waiters.clear();
  }

  private readonly entryWaiters = new WeakMap<Entry, Set<() => void>>();

  private wakeEntry(entry: Entry): void {
    const waiters = this.entryWaiters.get(entry);
    if (waiters === undefined) return;
    for (const waiter of [...waiters]) waiter();
    waiters.clear();
  }

  private waitForEntryChange(entry: Entry, deadline: number): Promise<boolean> {
    return this.waitUntil(
      () =>
        entry.state === 'ready' ||
        entry.state === 'closed' ||
        entry.lastClose !== null ||
        entry.lateListenerClose !== null,
      deadline,
      () => {
        let waiters = this.entryWaiters.get(entry);
        if (waiters === undefined) {
          waiters = new Set();
          this.entryWaiters.set(entry, waiters);
        }
        return waiters;
      },
      null,
    );
  }

  private waitFor(
    state: StreamState,
    predicate: () => boolean,
    deadline: number,
    signal: AbortSignal | null,
  ): Promise<boolean> {
    return this.waitUntil(
      predicate,
      deadline,
      () => state.waiters,
      signal,
      () => this.flushAck(state),
    );
  }

  private async waitUntil(
    predicate: () => boolean,
    deadline: number,
    waiters: () => Set<() => void>,
    signal: AbortSignal | null,
    beforeWait: (() => void) | null = null,
  ): Promise<boolean> {
    for (;;) {
      if (beforeWait !== null) beforeWait();
      if (predicate()) return true;
      if (signal !== null && signal.aborted) {
        throw failure('SESSION_RESET', 'running', 'The pipe wait was revoked.');
      }
      const remaining = deadline - this.port.now();
      if (remaining <= 0) return predicate();
      let resolve: () => void = () => undefined;
      const promise = new Promise<void>((done) => {
        resolve = done;
      });
      const set = waiters();
      set.add(resolve);
      let timer: NodeJS.Timeout | null = null;
      const expired = new Promise<void>((done) => {
        timer = setTimeout(done, Math.min(remaining, WAIT_SLICE_MS));
        timer.unref();
      });
      try {
        await Promise.race([promise, expired]);
      } finally {
        set.delete(resolve);
        if (timer !== null) clearTimeout(timer);
      }
    }
  }

  private async sleepSlice(
    state: StreamState,
    deadline: number,
  ): Promise<void> {
    await this.waitFor(
      state,
      () => false,
      Math.min(deadline, this.port.now() + WAIT_SLICE_MS),
      null,
    );
  }
}

export function createNativePipeTransport(
  port: NativePipePort,
  options: NativePipeTransportOptions,
): NativePipeTransport {
  return new NativePipeTransport(port, options);
}
