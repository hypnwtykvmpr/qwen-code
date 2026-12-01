/** @license SPDX-License-Identifier: Apache-2.0 */

import type {
  CleanupFacts,
  CleanupPredicates,
  ProcessExitFact,
  ProducerEndFact,
  ReadableBounds,
} from './process-contract.js';
import type {
  TerminalCloseFact,
  TerminalControlRef,
  TerminalGeometry,
  TerminalSnapshot,
  TerminalStreamAllocation,
} from './terminal-contract.js';
import type {
  GapPage,
  OperationError,
  Owner,
  StreamDirection,
  StreamRef,
} from './types.js';
import { isOperationError, isOwner } from './validation.js';
import type { FrameHeader } from './frame-codec.js';

export interface TerminalSnapshotContext {
  readonly streams: { readonly input: number; readonly output: number };
  readonly inputSource: 'closed' | 'pipe' | 'file';
  /** Required whenever the snapshot contains a winning deadline fact. */
  readonly deadlineNativeMs?: number;
}

export type TerminalParseResult<T> =
  | { readonly ok: true; readonly value: T }
  | { readonly ok: false; readonly error: OperationError };

/** Identity is supplied by the retained request, never learned from its reply. */
export interface TerminalReplyIdentity {
  readonly epoch: number;
  readonly requestId: string;
  readonly operationId: string;
  readonly reservationId: number;
}

export interface TerminalReserveExpectation
  extends Omit<TerminalReplyIdentity, 'reservationId'> {
  readonly workerIncarnation: string;
  readonly geometry: TerminalGeometry;
  readonly dataFrameMax: number;
  readonly socketHighWaterMark: number;
}

export interface TerminalReserveValidated {
  readonly reservationId: number;
  readonly streams: { readonly input: number; readonly output: number };
  readonly geometry: TerminalGeometry;
  /** Includes the adapter socket and maximum borrowed frame, charged once. */
  readonly outputCredit: ReadableBounds;
}

export interface TerminalAckExpectation
  extends TerminalReplyIdentity,
    TerminalSnapshotContext {}
export interface TerminalSpawnExpectation extends TerminalAckExpectation {
  readonly geometry: TerminalGeometry;
}
export interface TerminalResizeExpectation extends TerminalAckExpectation {
  readonly geometry: TerminalGeometry;
}
export interface TerminalCloseExpectation extends TerminalAckExpectation {
  readonly streamNumber: number;
  readonly direction: StreamDirection | null;
  readonly finalOffset: number | null;
  readonly drainDeadlineNativeMs: number;
}

export interface TerminalAckValidated {
  readonly accepted: boolean;
  readonly error: OperationError | null;
  readonly terminal: TerminalSnapshot;
}
export interface TerminalResizeAckValidated
  extends TerminalAckValidated,
    TerminalGeometry {
  readonly applied: boolean;
}
export type TerminalStdinCloseAckValidated = {
  readonly finalOffset: number;
  readonly acceptedBytes: number;
  readonly writtenBytes: number;
  readonly discardedBytes: number;
  readonly terminal: TerminalSnapshot;
} & (
  | {
      readonly accepted: true;
      readonly error: null;
      readonly fence: 'queued' | 'applied';
    }
  | {
      readonly accepted: false;
      readonly error: OperationError;
      readonly fence: null;
    }
);

class InvalidTerminalPayload extends Error {}
class TerminalReserveRefusal extends Error {
  constructor(readonly operationError: OperationError) {
    super(operationError.message);
  }
}

function requireFact(condition: unknown, message: string): asserts condition {
  if (!condition) throw new InvalidTerminalPayload(message);
}

function parse<T>(read: () => T): TerminalParseResult<T> {
  try {
    return { ok: true, value: read() };
  } catch (error) {
    if (error instanceof TerminalReserveRefusal)
      return { ok: false, error: error.operationError };
    if (!(error instanceof InvalidTerminalPayload)) throw error;
    return {
      ok: false,
      error: {
        code: 'PROTOCOL_VIOLATION',
        phase: 'running',
        message: error.message,
        retryable: false,
        certainty: 'proved',
      },
    };
  }
}

function record(value: unknown, name: string): Record<string, unknown> {
  requireFact(
    value !== null && typeof value === 'object' && !Array.isArray(value),
    `${name} must be an object`,
  );
  const prototype = Object.getPrototypeOf(value);
  requireFact(
    prototype === Object.prototype || prototype === null,
    `${name} must be a plain record`,
  );
  return value as Record<string, unknown>;
}

function count(value: unknown, name: string, positive = false): number {
  requireFact(
    typeof value === 'number' &&
      Number.isSafeInteger(value) &&
      value >= (positive ? 1 : 0),
    `${name} must be an exact ${positive ? 'positive ' : ''}count`,
  );
  return value;
}

function text(value: unknown, name: string): string {
  requireFact(
    typeof value === 'string' && value.length > 0,
    `${name} must be a nonempty string`,
  );
  return value;
}

function bool(value: unknown, name: string): boolean {
  requireFact(typeof value === 'boolean', `${name} must be a boolean`);
  return value;
}

function choice<const T extends readonly string[]>(
  value: unknown,
  choices: T,
  name: string,
): T[number] {
  requireFact(
    typeof value === 'string' && choices.includes(value),
    `${name} is invalid`,
  );
  return value;
}

function array(value: unknown, maximum: number, name: string): unknown[] {
  requireFact(
    Array.isArray(value) && value.length <= maximum,
    `${name} exceeds its bounded array shape`,
  );
  for (let index = 0; index < value.length; index += 1)
    requireFact(Object.hasOwn(value, index), `${name} is sparse`);
  return value;
}

function geometry(value: unknown): TerminalGeometry {
  const raw = record(value, 'geometry');
  const cols = count(raw['cols'], 'cols', true);
  const rows = count(raw['rows'], 'rows', true);
  requireFact(cols <= 1000 && rows <= 1000, 'terminal geometry exceeds 1000');
  return { cols, rows };
}

function streamPair(value: unknown): { input: number; output: number } {
  const raw = record(value, 'streams');
  const input = count(raw['input'], 'input stream number', true);
  const output = count(raw['output'], 'output stream number', true);
  requireFact(input !== output, 'terminal stream numbers must differ');
  return { input, output };
}

/** The adapter normalizes native error leaves before entering this parser. */
function operationError(value: unknown): OperationError | null {
  if (value === null) return null;
  requireFact(
    isOperationError(value, { maxAlternatives: 32 }),
    'terminal error is not a normalized OperationError',
  );
  if (typeof value.nativeCode === 'number')
    requireFact(
      Number.isSafeInteger(value.nativeCode),
      'nativeCode must be exact',
    );
  if (value.alternatives !== undefined)
    array(value.alternatives, 32, 'error alternatives');
  // Keep the normalized error surface; ignore arbitrary extra wire members.
  const result: OperationError = {
    code: value.code,
    phase: value.phase,
    message: value.message,
    retryable: value.retryable,
  };
  const keys = [
    'retryAfterMs',
    'dimension',
    'scope',
    'hostId',
    'requestId',
    'operationId',
    'streamNumber',
    'endpointId',
    'drainId',
    'capability',
    'alternatives',
    'nativeCode',
    'certainty',
    'partialOutput',
    'cleanup',
    'nextStep',
  ] as const;
  for (const key of keys) {
    if (Object.hasOwn(value, key))
      Object.assign(result, { [key]: structuredClone(value[key]) });
  }
  return result;
}

function outputEnd(value: unknown, readOffset: number): ProducerEndFact {
  const raw = record(value, 'output end');
  const kind = choice(raw['kind'], ['eof', 'forced-close'], 'output end kind');
  if (kind === 'eof') {
    requireFact(
      count(raw['finalOffset'], 'EOF final offset') === readOffset,
      'EOF exceeds the final read frontier',
    );
    return { kind, finalOffset: readOffset };
  }
  requireFact(
    count(raw['observedOffset'], 'forced close observed offset') === readOffset,
    'forced close exceeds observed bytes',
  );
  return {
    kind,
    observedOffset: readOffset,
    cause: choice(
      raw['cause'],
      ['cancel-discard', 'stream-reset'],
      'forced close cause',
    ),
  };
}

/** The terminal EOF frame carries either actual natural EOF or a forced end. */
export function validateTerminalEndFrame(
  value: unknown,
  expected: {
    readonly epoch: number;
    readonly operationId: string;
    readonly streamNumber: number;
    readonly header: Pick<
      FrameHeader,
      'direction' | 'streamNumber' | 'byteOffset' | 'incarnationEpoch'
    >;
  },
): TerminalParseResult<ProducerEndFact> {
  return parse(() => {
    const raw = record(value, 'terminal end frame');
    const epoch = count(expected.epoch, 'expected epoch');
    const stream = count(expected.streamNumber, 'expected output stream', true);
    requireFact(
      expected.header.incarnationEpoch === epoch &&
        expected.header.direction === 'out' &&
        expected.header.streamNumber === stream &&
        raw['v'] === 1 &&
        raw['epoch'] === epoch &&
        raw['kind'] === 'eof' &&
        raw['operationId'] ===
          text(expected.operationId, 'expected operation') &&
        raw['streamNumber'] === stream &&
        raw['direction'] === 'out',
      'terminal end frame identity/header mismatch',
    );
    const fact = record(raw['fact'], 'terminal end fact');
    count(fact['atNativeMs'], 'terminal end native time');
    return outputEnd(
      fact,
      count(expected.header.byteOffset, 'terminal end header offset'),
    );
  });
}

function cleanup(value: unknown): CleanupFacts {
  const raw = record(value, 'cleanup');
  // Windows names its Job; a Unix worker names its process group or cgroup.
  const scope = choice(
    raw['scope'],
    ['job', 'process-group', 'cgroup'],
    'cleanup.scope',
  );
  const complete = bool(raw['complete'], 'cleanup.complete');
  const certainty = choice(
    raw['certainty'],
    ['proved', 'uncertain'],
    'cleanup.certainty',
  );
  const pending = array(raw['pending'], 64, 'cleanup.pending').map((entry) =>
    text(entry, 'cleanup pending tag'),
  );
  requireFact(
    new Set(pending).size === pending.length,
    'cleanup pending tags must be unique',
  );
  requireFact(
    !complete || (certainty === 'proved' && pending.length === 0),
    'complete cleanup lacks settled proof',
  );
  const predicates = raw['predicates'];
  return {
    scope,
    complete,
    certainty,
    pending,
    // The normalizer already derived these leaves; dropping them here left the
    // record unable to say which cleanup fact was still unproved.
    ...(predicates === undefined
      ? {}
      : { predicates: cleanupPredicates(predicates) }),
  };
}

function cleanupPredicates(value: unknown): CleanupPredicates {
  const raw = record(value, 'cleanup.predicates');
  return {
    termination: choice(
      raw['termination'],
      ['not-requested', 'requested', 'observed'],
      'cleanup.predicates.termination',
    ),
    ownedScope: choice(
      raw['ownedScope'],
      ['unknown', 'active', 'empty'],
      'cleanup.predicates.ownedScope',
    ),
    pendingIo: choice(
      raw['pendingIo'],
      ['none', 'pending'],
      'cleanup.predicates.pendingIo',
    ),
    finalization: choice(
      raw['finalization'],
      ['pending', 'complete'],
      'cleanup.predicates.finalization',
    ),
  };
}

function gaps(
  value: unknown,
  streamNumber: number,
  direction: StreamDirection,
  lower: number,
  upper: number,
  maximum: number,
): GapPage | null {
  if (value === null) return null;
  const raw = record(value, 'discarded page');
  requireFact(
    raw['streamNumber'] === streamNumber && raw['direction'] === direction,
    'discarded page names another stream',
  );
  const entries = array(raw['ranges'], maximum, 'discarded ranges');
  requireFact(
    entries.length > 0 &&
      raw['nextCursor'] === null &&
      raw['truncated'] === false &&
      raw['retainedRanges'] === entries.length,
    'discarded page must be exact and nonempty',
  );
  let previous = lower;
  const ranges = entries.map((entry) => {
    const range = record(entry, 'discarded range');
    requireFact(
      range['streamNumber'] === streamNumber &&
        range['direction'] === direction,
      'discarded range names another stream',
    );
    const start = count(range['start'], 'discard start');
    const end = count(range['end'], 'discard end');
    requireFact(
      start >= previous && start < end && end <= upper,
      'discarded ranges overlap or exceed their observed prefix',
    );
    previous = end;
    const cause = choice(
      range['cause'],
      ['cancel-discard', 'stream-reset'],
      'native discard cause',
    );
    return { streamNumber, direction, start, end, cause };
  });
  return {
    streamNumber,
    direction,
    ranges,
    nextCursor: null,
    truncated: false,
    retainedRanges: ranges.length,
  };
}

function control(value: unknown): TerminalControlRef {
  const raw = record(value, 'control');
  return {
    requestId: text(raw['requestId'], 'control.requestId'),
    kind: choice(
      raw['kind'],
      ['spawn-terminal', 'terminal-resize', 'terminal-close'],
      'control.kind',
    ),
  };
}

function rawExit(value: unknown): ProcessExitFact | null {
  if (value === null) return null;
  const raw = record(value, 'exit');
  const exitCode = raw['exitCode'];
  requireFact(
    exitCode === null ||
      (typeof exitCode === 'number' && Number.isSafeInteger(exitCode)),
    'exit code must be exact or null',
  );
  const signal =
    raw['signal'] === null ? null : text(raw['signal'], 'exit.signal');
  requireFact(
    signal === null || !(signal.startsWith('signal:') || signal.includes('+')),
    'exit.signal must be a POSIX name, not a combined token',
  );
  const coreDump = raw['coreDump'] ?? null;
  requireFact(
    coreDump === null || typeof coreDump === 'boolean',
    'exit.coreDump must be a boolean or null',
  );
  requireFact(
    signal === null || coreDump !== null,
    'a signal exit must carry its core-dump fact',
  );
  return {
    exitCode,
    signal,
    ...(coreDump === null ? {} : { coreDump }),
    atNativeMs: count(raw['atNativeMs'], 'exit.atNativeMs'),
    certainty: choice(
      raw['certainty'],
      ['proved', 'uncertain'],
      'exit.certainty',
    ),
  };
}

function closeFact(
  value: unknown,
  source: TerminalSnapshotContext['inputSource'],
  inputClosed: boolean,
  outputClosed: boolean,
): TerminalCloseFact {
  const raw = record(value, 'close fact');
  const direction =
    raw['direction'] === null
      ? null
      : choice(raw['direction'], ['in', 'out'], 'close.direction');
  const requestedFinalOffset =
    raw['requestedFinalOffset'] === null
      ? null
      : count(raw['requestedFinalOffset'], 'close requested final offset');
  const finalOffset =
    raw['finalOffset'] === null
      ? null
      : count(raw['finalOffset'], 'close final offset');
  if (direction === 'out')
    requireFact(
      requestedFinalOffset === null && finalOffset === null,
      'output close has an input fence',
    );
  else if (source === 'pipe')
    requireFact(
      requestedFinalOffset !== null && finalOffset === requestedFinalOffset,
      'pipe close must retain its supplied input fence',
    );
  else
    requireFact(
      requestedFinalOffset === null,
      'native input close cannot claim a supplied fence',
    );
  if (source === 'closed' && finalOffset !== null)
    requireFact(finalOffset === 0, 'closed input has a nonzero close fence');
  const closedDirections = array(
    raw['closedDirections'],
    2,
    'closed directions',
  ).map((entry) => choice(entry, ['in', 'out'], 'closed direction'));
  requireFact(
    new Set(closedDirections).size === closedDirections.length,
    'duplicate closed direction',
  );
  for (const closed of closedDirections)
    requireFact(
      (direction === null || closed === direction) &&
        (closed === 'in' ? inputClosed : outputClosed),
      'close fact lacks actual lane closure',
    );
  return {
    requestId: text(raw['requestId'], 'close.requestId'),
    direction,
    requestedFinalOffset,
    finalOffset,
    drainDeadlineNativeMs: count(
      raw['drainDeadlineNativeMs'],
      'close drain deadline',
    ),
    closedDirections,
    error: operationError(raw['error']),
  };
}

function readSnapshot(
  value: unknown,
  context: TerminalSnapshotContext,
): TerminalSnapshot {
  const expectedStreams = streamPair(context.streams);
  const raw = record(value, 'terminal snapshot');
  requireFact(raw['version'] === 1, 'terminal snapshot version is not 1');
  const revision = count(raw['revision'], 'revision', true);
  const streams = streamPair(raw['streams']);
  requireFact(
    streams.input === expectedStreams.input &&
      streams.output === expectedStreams.output,
    'snapshot changed its terminal stream pair',
  );
  const launchRaw = record(raw['launch'], 'launch');
  const state = choice(
    launchRaw['state'],
    ['reserved', 'creating', 'launched', 'failed', 'not-launched'],
    'launch.state',
  );
  const pid =
    launchRaw['pid'] === null
      ? null
      : count(launchRaw['pid'], 'launch.pid', true);
  const launchError = operationError(launchRaw['error']);
  requireFact(
    (state === 'launched' ? pid !== null : pid === null) &&
      (state === 'failed' ? launchError !== null : launchError === null),
    'launch PID/error does not match launch state',
  );
  const launch = { state, pid, error: launchError };
  const appliedGeometry =
    raw['geometry'] === null
      ? null
      : {
          ...geometry(raw['geometry']),
          requestId: text(
            record(raw['geometry'], 'geometry')['requestId'],
            'geometry.requestId',
          ),
        };
  const consoleRaw = record(raw['console'], 'console');
  const consoleKind = choice(
    consoleRaw['kind'],
    ['conpty', 'unix-pty'],
    'console.kind',
  );
  const consoleFact = {
    kind: consoleKind,
    creation: choice(
      consoleRaw['creation'],
      ['not-started', 'pending', 'created', 'failed'],
      'console.creation',
    ),
    closeRequested: bool(
      consoleRaw['closeRequested'],
      'console.closeRequested',
    ),
    closeReturned: bool(consoleRaw['closeReturned'], 'console.closeReturned'),
  };
  requireFact(
    !consoleFact.closeReturned ||
      (consoleFact.closeRequested && consoleFact.creation === 'created'),
    'console close return lacks creation/request proof',
  );
  requireFact(
    state !== 'launched' ||
      (consoleFact.creation === 'created' && appliedGeometry !== null),
    'launched terminal lacks successful console geometry',
  );
  requireFact(
    appliedGeometry === null || consoleFact.creation === 'created',
    'geometry precedes console creation',
  );
  requireFact(
    (state !== 'not-launched' && state !== 'failed') ||
      consoleFact.creation !== 'pending',
    'settled launch cannot retain pending creation',
  );

  const inputRaw = record(raw['input'], 'input');
  const source = choice(
    inputRaw['source'],
    ['closed', 'pipe', 'file'],
    'input.source',
  );
  requireFact(
    source === context.inputSource,
    'snapshot changed input ownership',
  );
  const countersRaw = record(inputRaw['counters'], 'input counters');
  const accepted = count(countersRaw['accepted'], 'input accepted');
  const written = count(countersRaw['written'], 'input written');
  const discarded = count(countersRaw['discarded'], 'input discarded');
  requireFact(
    countersRaw['retained'] === 0 &&
      countersRaw['peerRead'] === null &&
      written <= accepted &&
      discarded <= accepted - written,
    'invalid input counters',
  );
  requireFact(
    source !== 'closed' || accepted === 0,
    'closed input accepted bytes',
  );
  const fenceRaw =
    inputRaw['fence'] === null
      ? null
      : record(inputRaw['fence'], 'input fence');
  const fence =
    fenceRaw === null
      ? null
      : {
          finalOffset: count(fenceRaw['finalOffset'], 'input fence offset'),
          fence: choice(
            fenceRaw['fence'],
            ['queued', 'applied'],
            'input fence state',
          ),
        };
  requireFact(
    fence === null || fence.finalOffset >= accepted,
    'input accepted beyond its fence',
  );
  requireFact(
    source !== 'closed' || fence === null || fence.finalOffset === 0,
    'closed input has a nonzero fence',
  );
  requireFact(
    fence?.fence !== 'applied' ||
      (fence.finalOffset === accepted && discarded === accepted - written),
    'applied input fence is unsettled',
  );
  const inputClosed = bool(inputRaw['closed'], 'input.closed');
  const inputDiscarded = gaps(
    inputRaw['discarded'],
    streams.input,
    'in',
    written,
    accepted,
    2,
  );
  const discardedLength =
    inputDiscarded?.ranges.reduce(
      (sum, range) => sum + (range.end - range.start),
      0,
    ) ?? 0;
  requireFact(
    discardedLength === discarded,
    'input discard page disagrees with counters',
  );
  if (inputDiscarded !== null)
    requireFact(
      inputDiscarded.ranges.at(-1)?.end === accepted,
      'input discard does not cover its known suffix',
    );

  const outputRaw = record(raw['output'], 'output');
  const readOffset = count(outputRaw['readOffset'], 'output read offset');
  const acknowledgedOffset = count(
    outputRaw['acknowledgedOffset'],
    'output acknowledged offset',
  );
  requireFact(
    acknowledgedOffset <= readOffset,
    'output acknowledged beyond its read frontier',
  );
  const end =
    outputRaw['end'] === null ? null : outputEnd(outputRaw['end'], readOffset);
  const outputClosed = bool(outputRaw['closed'], 'output.closed');
  const outputDiscarded = gaps(
    outputRaw['discarded'],
    streams.output,
    'out',
    acknowledgedOffset,
    readOffset,
    1,
  );
  if (outputDiscarded !== null)
    requireFact(
      outputDiscarded.ranges[0]?.end === readOffset,
      'output discard is not a final suffix',
    );

  const controlRaw = record(raw['control'], 'control');
  const active =
    controlRaw['active'] === null ? null : control(controlRaw['active']);
  const queued = array(controlRaw['queued'], 2, 'queued controls').map(control);
  requireFact(
    new Set(queued.map((entry) => entry.kind)).size === queued.length &&
      queued.every((entry) => entry.kind !== 'spawn-terminal'),
    'invalid queued control kinds',
  );
  const controls = [...(active === null ? [] : [active]), ...queued];
  requireFact(
    (state !== 'failed' && state !== 'not-launched') ||
      active?.kind !== 'spawn-terminal',
    'settled launch retains its active creation control',
  );
  requireFact(
    new Set(controls.map((entry) => entry.requestId)).size === controls.length,
    'control request identities overlap',
  );
  requireFact(
    !queued.some((entry) => entry.kind === 'terminal-resize') ||
      !consoleFact.closeRequested,
    'whole close retained a queued resize',
  );
  const closes = array(raw['closes'], 3, 'close facts').map((entry) =>
    closeFact(entry, source, inputClosed, outputClosed),
  );
  requireFact(
    new Set(closes.map((entry) => entry.direction)).size === closes.length &&
      new Set(closes.map((entry) => entry.requestId)).size === closes.length,
    'close identities/scopes overlap',
  );
  requireFact(
    !closes.some((entry) => entry.direction === null) ||
      consoleFact.closeRequested,
    'whole close lacks retained console-close intent',
  );
  for (const close of closes) {
    if (close.direction !== 'out' && close.finalOffset !== null)
      requireFact(
        fence !== null && close.finalOffset === fence.finalOffset,
        'close fact disagrees with the shared input fence',
      );
  }
  const interrupt = choice(
    raw['interrupt'],
    ['not-requested', 'pending', 'written', 'not-issued'],
    'interrupt',
  );
  const exit = rawExit(raw['exit']);
  requireFact(
    exit === null || state === 'launched',
    'raw exit has no launched child',
  );
  const failure = operationError(raw['failure']);
  const decisionRaw =
    raw['decision'] === null ? null : record(raw['decision'], 'decision');
  const decision =
    decisionRaw === null
      ? null
      : {
          cause: choice(
            decisionRaw['cause'],
            ['exited', 'cancelled', 'deadline', 'failed', 'lost'],
            'decision.cause',
          ),
          atNativeMs: count(decisionRaw['atNativeMs'], 'decision.atNativeMs'),
          error: operationError(decisionRaw['error']),
        };
  const deadlineRaw =
    raw['deadline'] === null ? null : record(raw['deadline'], 'deadline');
  const deadline =
    deadlineRaw === null
      ? null
      : {
          deadlineNativeMs: count(
            deadlineRaw['deadlineNativeMs'],
            'deadline time',
          ),
          atNativeMs: count(deadlineRaw['atNativeMs'], 'deadline observation'),
        };
  if (deadline !== null) {
    requireFact(
      deadline.atNativeMs >= deadline.deadlineNativeMs &&
        decision?.cause === 'deadline' &&
        decision.atNativeMs === deadline.atNativeMs,
      'deadline lacks a matching due decision',
    );
    requireFact(
      deadline.deadlineNativeMs ===
        count(context.deadlineNativeMs, 'expected deadline'),
      'deadline differs from the retained deadline',
    );
  }
  if (decision?.cause === 'deadline')
    requireFact(deadline !== null, 'deadline decision has no deadline fact');
  if (decision?.cause === 'exited')
    requireFact(
      exit !== null && exit.atNativeMs <= decision.atNativeMs,
      'exit decision precedes its raw exit',
    );
  if (decision?.cause === 'failed')
    requireFact(decision.error !== null, 'failed decision lacks an error');
  if (
    decision !== null &&
    decision.cause !== 'failed' &&
    decision.cause !== 'lost'
  )
    requireFact(
      decision.error === null,
      'nonfailure decision carries a command error',
    );
  const cleanupFact = cleanup(raw['cleanup']);
  if (cleanupFact.complete) {
    requireFact(
      state !== 'reserved' &&
        state !== 'creating' &&
        consoleFact.creation !== 'pending' &&
        active === null &&
        queued.length === 0 &&
        inputClosed &&
        outputClosed &&
        interrupt !== 'pending',
      'complete cleanup has unresolved creation/lanes/control',
    );
    requireFact(
      consoleFact.creation !== 'created' || consoleFact.closeReturned,
      'complete cleanup has an owned console',
    );
    const outputDiscardedLength =
      outputDiscarded?.ranges.reduce(
        (sum, range) => sum + (range.end - range.start),
        0,
      ) ?? 0;
    requireFact(
      outputDiscardedLength === readOffset - acknowledgedOffset,
      'complete cleanup retains unaccounted observed output buffers',
    );
    requireFact(
      discarded === accepted - written ||
        failure !== null ||
        decision?.cause === 'lost' ||
        decision?.error != null,
      'complete cleanup has unknown input transfer without a failure fact',
    );
    // Ownership completion does not supply a missing exit, end, or byte count.
    // A failed wait/transfer may leave those facts unknown after handles settle.
    // Success, applied fences and output delivery retain their own proof gates.
  }
  return {
    version: 1,
    revision,
    streams,
    launch,
    geometry: appliedGeometry,
    console: consoleFact,
    input: {
      source,
      counters: { accepted, written, discarded, peerRead: null, retained: 0 },
      fence,
      closed: inputClosed,
      discarded: inputDiscarded,
    },
    output: {
      readOffset,
      acknowledgedOffset,
      end,
      closed: outputClosed,
      discarded: outputDiscarded,
    },
    control: { active, queued },
    closes,
    interrupt,
    decision,
    failure,
    exit,
    deadline,
    cleanup: cleanupFact,
  };
}

/** Pure shape/coherence check; revision transitions and callback order are adapter-owned. */
export function parseTerminalSnapshot(
  value: unknown,
  context: TerminalSnapshotContext,
): TerminalParseResult<TerminalSnapshot> {
  return parse(() => readSnapshot(value, context));
}

function envelope(
  value: unknown,
  kind: string,
  expected: Omit<TerminalReplyIdentity, 'reservationId'> & {
    readonly reservationId?: number;
  },
): Record<string, unknown> {
  const raw = record(value, kind);
  requireFact(
    raw['v'] === 1 &&
      raw['kind'] === kind &&
      raw['epoch'] === count(expected.epoch, 'expected epoch') &&
      raw['operationId'] ===
        text(expected.operationId, 'expected operationId') &&
      raw['requestId'] === text(expected.requestId, 'expected requestId'),
    'terminal reply envelope identity mismatch',
  );
  if (expected.reservationId !== undefined)
    requireFact(
      raw['reservationId'] ===
        count(expected.reservationId, 'expected reservationId', true),
      'terminal reply reservation mismatch',
    );
  requireFact(
    !Object.hasOwn(raw, 'graph') && !Object.hasOwn(raw, 'transport'),
    'terminal reply selected a byte/graph mode',
  );
  return raw;
}

export function validateTerminalReserveAck(
  value: unknown,
  expected: TerminalReserveExpectation,
): TerminalParseResult<TerminalReserveValidated> {
  return parse(() => {
    const raw = envelope(value, 'reserve-ack', {
      epoch: expected.epoch,
      requestId: expected.requestId,
      operationId: expected.operationId,
    });
    text(expected.workerIncarnation, 'expected worker incarnation');
    if (Object.hasOwn(raw, 'accepted'))
      bool(raw['accepted'], 'reserve.accepted');
    if (raw['accepted'] === false) {
      const error = operationError(raw['error']);
      requireFact(error !== null, 'reserve refusal lacks its normalized error');
      throw new TerminalReserveRefusal(error);
    }
    requireFact(
      raw['error'] === undefined || raw['error'] === null,
      'successful reserve carries an error',
    );
    requireFact(
      raw['terminalProtocol'] === 1 && raw['accepted'] !== false,
      'terminal reserve did not negotiate version 1',
    );
    requireFact(
      raw['workerIncarnation'] === undefined ||
        raw['workerIncarnation'] ===
          text(expected.workerIncarnation, 'worker incarnation'),
      'terminal reserve names another worker',
    );
    const reservationId = count(raw['reservationId'], 'reservationId', true);
    const terminal = record(raw['terminal'], 'terminal reservation');
    const actualGeometry = geometry(terminal);
    const requestedGeometry = geometry(expected.geometry);
    requireFact(
      actualGeometry.cols === requestedGeometry.cols &&
        actualGeometry.rows === requestedGeometry.rows,
      'reserved geometry differs from the request',
    );
    const streams = streamPair(terminal['streams']);
    requireFact(
      !Object.hasOwn(raw, 'streams'),
      'terminal reserve exposed byte compatibility streams',
    );
    const credit = record(raw['outputCredit'], 'output credit');
    const batch = count(credit['maxBatchBytes'], 'maxBatchBytes', true);
    const producer = count(
      credit['producerBufferedBytes'],
      'producerBufferedBytes',
      true,
    );
    requireFact(
      batch <= count(expected.dataFrameMax, 'dataFrameMax', true),
      'terminal batch exceeds the frame bound',
    );
    const producerBufferedBytes = count(
      producer +
        count(expected.socketHighWaterMark, 'socketHighWaterMark') +
        batch,
      'aggregate output credit',
    );
    return {
      reservationId,
      streams,
      geometry: actualGeometry,
      outputCredit: { producerBufferedBytes, maxBatchBytes: batch },
    };
  });
}

function acknowledgement(
  value: unknown,
  kind: string,
  expected: TerminalAckExpectation,
): TerminalAckValidated {
  const raw = envelope(value, kind, expected);
  const accepted = bool(raw['accepted'], 'accepted');
  const error = operationError(raw['error']);
  requireFact(
    accepted ? error === null : error !== null,
    'terminal acknowledgement acceptance/error disagree',
  );
  return { accepted, error, terminal: readSnapshot(raw['terminal'], expected) };
}

export function validateTerminalSpawnAck(
  value: unknown,
  expected: TerminalSpawnExpectation,
): TerminalParseResult<TerminalAckValidated> {
  return parse(() => {
    const ack = acknowledgement(value, 'spawn-terminal-ack', expected);
    const requested = geometry(expected.geometry);
    if (ack.accepted)
      requireFact(
        ack.terminal.launch.state === 'launched' &&
          ack.terminal.geometry?.requestId === expected.requestId &&
          ack.terminal.geometry.cols === requested.cols &&
          ack.terminal.geometry.rows === requested.rows,
        'accepted spawn lacks its applied launch geometry',
      );
    return ack;
  });
}

export function validateTerminalResizeAck(
  value: unknown,
  expected: TerminalResizeExpectation,
): TerminalParseResult<TerminalResizeAckValidated> {
  return parse(() => {
    const ack = acknowledgement(value, 'terminal-resize-ack', expected);
    const raw = record(value, 'resize reply');
    const applied = bool(raw['applied'], 'resize.applied');
    const actual = geometry(raw);
    const requested = geometry(expected.geometry);
    requireFact(!applied || ack.accepted, 'refused resize claims application');
    if (applied)
      requireFact(
        actual.cols === requested.cols && actual.rows === requested.rows,
        'resize applied a different requested geometry',
      );
    if (ack.accepted)
      requireFact(
        ack.terminal.launch.state === 'launched',
        'accepted resize precedes launch',
      );
    if (ack.accepted && !applied)
      requireFact(
        ack.terminal.geometry?.cols === actual.cols &&
          ack.terminal.geometry.rows === actual.rows,
        'pending resize does not report the last applied geometry',
      );
    if (applied && ack.terminal.geometry?.requestId === expected.requestId)
      requireFact(
        ack.terminal.geometry.cols === actual.cols &&
          ack.terminal.geometry.rows === actual.rows,
        'resize result disagrees with its matching geometry observation',
      );
    // An old command replay can report its own result while the snapshot is newer.
    return { ...ack, ...actual, applied };
  });
}

function closeExpectation(expected: TerminalCloseExpectation): void {
  const streams = streamPair(expected.streams);
  requireFact(
    expected.streamNumber === streams.input ||
      expected.streamNumber === streams.output,
    'close selected another terminal stream',
  );
  requireFact(
    expected.direction === null ||
      (expected.direction === 'in'
        ? expected.streamNumber === streams.input
        : expected.direction === 'out' &&
          expected.streamNumber === streams.output),
    'close direction disagrees with its selected stream',
  );
  count(expected.drainDeadlineNativeMs, 'close drain deadline');
  if (expected.direction !== 'out' && expected.inputSource === 'pipe')
    count(expected.finalOffset, 'supplied input close fence');
  else
    requireFact(
      expected.finalOffset === null,
      'close supplied an unowned input fence',
    );
}

export function validateTerminalCloseAck(
  value: unknown,
  expected: TerminalCloseExpectation,
): TerminalParseResult<TerminalAckValidated> {
  return parse(() => {
    closeExpectation(expected);
    const ack = acknowledgement(value, 'terminal-close-ack', expected);
    if (ack.accepted) {
      requireFact(
        expected.direction !== null || ack.terminal.console.closeRequested,
        'accepted whole close has no retained console-close request',
      );
      const fact = ack.terminal.closes.find(
        (entry) => entry.requestId === expected.requestId,
      );
      requireFact(
        fact !== undefined &&
          fact.direction === expected.direction &&
          fact.requestedFinalOffset === expected.finalOffset &&
          fact.drainDeadlineNativeMs === expected.drainDeadlineNativeMs &&
          fact.error === null,
        'accepted close lacks its exact retained close fact',
      );
    }
    return ack;
  });
}

export function validateTerminalStdinCloseAck(
  value: unknown,
  expected: TerminalCloseExpectation,
): TerminalParseResult<TerminalStdinCloseAckValidated> {
  return parse(() => {
    closeExpectation(expected);
    requireFact(
      expected.inputSource === 'pipe' && expected.direction === 'in',
      'closeStdin requires terminal pipe input',
    );
    const raw = envelope(value, 'close-ack', expected);
    requireFact(
      raw['streamNumber'] === expected.streamNumber &&
        raw['direction'] === 'in' &&
        raw['finalOffset'] === expected.finalOffset,
      'closeStdin identity/fence mismatch',
    );
    const terminal = readSnapshot(raw['terminal'], expected);
    const acceptedBytes = count(raw['acceptedBytes'], 'acceptedBytes');
    const writtenBytes = count(raw['writtenBytes'], 'writtenBytes');
    const discardedBytes = count(raw['discardedBytes'], 'discardedBytes');
    const finalOffset = count(raw['finalOffset'], 'closeStdin final offset');
    requireFact(
      acceptedBytes === terminal.input.counters.accepted &&
        writtenBytes === terminal.input.counters.written &&
        discardedBytes === terminal.input.counters.discarded,
      'closeStdin counters disagree with snapshot',
    );
    const common = {
      finalOffset,
      acceptedBytes,
      writtenBytes,
      discardedBytes,
      terminal,
    };
    const legacy =
      !Object.hasOwn(raw, 'accepted') && !Object.hasOwn(raw, 'error');
    const accepted = legacy
      ? true
      : bool(raw['accepted'], 'closeStdin accepted');
    const error = legacy ? null : operationError(raw['error']);
    if (!accepted) {
      requireFact(
        error !== null &&
          (error.phase === 'close' || error.phase === 'running') &&
          raw['fence'] === null,
        'closeStdin refusal lacks its exact error or carries a successful fence',
      );
      return { ...common, accepted: false, error, fence: null };
    }
    requireFact(error === null, 'accepted closeStdin carries an error');
    const fence = choice(
      raw['fence'],
      ['queued', 'applied'],
      'closeStdin fence',
    );
    requireFact(
      terminal.input.fence?.finalOffset === finalOffset &&
        terminal.input.fence.fence === fence,
      'closeStdin fence disagrees with snapshot',
    );
    return { ...common, accepted: true, error: null, fence };
  });
}

export function validateTerminalStreamAllocation(
  value: unknown,
  expected: {
    readonly owner: Owner;
    readonly operationId: string;
    readonly workerIncarnation: string;
  },
): TerminalParseResult<TerminalStreamAllocation> {
  return parse(() => {
    const raw = record(value, 'terminal stream allocation');
    requireFact(isOwner(expected.owner), 'expected stream owner is invalid');
    requireFact(
      raw['terminalProtocol'] === 1 &&
        raw['workerIncarnation'] ===
          text(expected.workerIncarnation, 'expected worker incarnation'),
      'terminal allocation mode/incarnation mismatch',
    );
    const reservationId = count(raw['reservationId'], 'reservationId', true);
    const parseStream = (
      value: unknown,
      direction: StreamDirection,
    ): StreamRef => {
      const stream = record(value, 'terminal StreamRef');
      requireFact(
        isOwner(stream['owner']),
        'terminal StreamRef owner is invalid',
      );
      const owner = stream['owner'];
      requireFact(
        owner.hostId === expected.owner.hostId &&
          owner.brokerInstance === expected.owner.brokerInstance &&
          owner.sessionId === expected.owner.sessionId &&
          owner.generation === expected.owner.generation,
        'terminal StreamRef has another owner',
      );
      requireFact(
        stream['operationId'] ===
          text(expected.operationId, 'expected operationId') &&
          stream['workerIncarnation'] === expected.workerIncarnation &&
          stream['endpointId'] === null &&
          stream['media'] === 'terminal' &&
          stream['halfClose'] === 'unsupported' &&
          stream['finalOffset'] === null &&
          stream['direction'] === direction &&
          stream['kind'] ===
            (direction === 'in' ? 'terminal-input' : 'terminal-output'),
        'terminal StreamRef has incompatible identity or mode',
      );
      return {
        owner: {
          hostId: owner.hostId,
          brokerInstance: owner.brokerInstance,
          sessionId: owner.sessionId,
          generation: owner.generation,
        },
        workerIncarnation: expected.workerIncarnation,
        operationId: expected.operationId,
        endpointId: null,
        streamNumber: count(stream['streamNumber'], 'stream number', true),
        kind: direction === 'in' ? 'terminal-input' : 'terminal-output',
        direction,
        media: 'terminal',
        halfClose: 'unsupported',
        finalOffset: null,
      };
    };
    const input = parseStream(raw['input'], 'in');
    const output = parseStream(raw['output'], 'out');
    requireFact(
      input.streamNumber !== output.streamNumber,
      'terminal StreamRefs alias the same number',
    );
    const credit = record(raw['outputCredit'], 'output credit');
    const outputCredit = {
      producerBufferedBytes: count(
        credit['producerBufferedBytes'],
        'producer buffered bytes',
        true,
      ),
      maxBatchBytes: count(
        credit['maxBatchBytes'],
        'maximum batch bytes',
        true,
      ),
    };
    requireFact(
      outputCredit.maxBatchBytes <= outputCredit.producerBufferedBytes,
      'output credit omits its borrowed batch',
    );
    return {
      reservationId,
      terminalProtocol: 1,
      workerIncarnation: expected.workerIncarnation,
      input,
      output,
      geometry: geometry(raw['geometry']),
      outputCredit,
    };
  });
}
