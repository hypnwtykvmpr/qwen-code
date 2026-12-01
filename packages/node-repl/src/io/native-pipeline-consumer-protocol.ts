/** @license SPDX-License-Identifier: Apache-2.0 */
import type {
  PipelineConsumerClosure,
  PipelineConsumerFact,
  PipelineConsumerSnapshot,
  PipelineProducerEof,
  PipelineRelaySettlement,
  PipelineRetirementDecision,
  PipelineRetirementStop,
  PipelineRetirementTarget,
} from './pipeline-consumer-contract.js';
import { pipelineProtocolError } from './native-pipeline-protocol.js';
import { ERROR_CODES, type OperationError } from './types.js';

export interface PipelineConsumerContext {
  readonly operationId: string;
  readonly stageCount: number;
}

type ParseResult<T> =
  | { readonly ok: true; readonly value: T }
  | { readonly ok: false; readonly error: OperationError };

type ApplyResult =
  | { readonly ok: true; readonly changed: boolean }
  | { readonly ok: false; readonly error: OperationError };

const ERROR_CODE_SET: ReadonlySet<string> = new Set(ERROR_CODES);
const PHASES: ReadonlySet<string> = new Set([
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

function protocolFailure(message: string): ParseResult<never> {
  return {
    ok: false,
    error: pipelineProtocolError('PROTOCOL_VIOLATION', message, 'read'),
  };
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function safeCount(value: unknown): number | null {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0
    ? value
    : null;
}

function safePositive(value: unknown): number | null {
  return typeof value === 'number' && Number.isSafeInteger(value) && value > 0
    ? value
    : null;
}

function denseArray<T>(
  value: unknown,
  item: (entry: unknown) => T | null,
): T[] | null {
  if (!Array.isArray(value)) return null;
  const parsed: T[] = [];
  for (let index = 0; index < value.length; index += 1) {
    if (!(index in value)) return null;
    const entry = item(value[index]);
    if (entry === null) return null;
    parsed.push(entry);
  }
  return parsed;
}

function deepFreeze<T>(value: T): T {
  if (Array.isArray(value)) {
    for (const entry of value) deepFreeze(entry);
    return Object.freeze(value) as T;
  }
  if (isRecord(value)) {
    for (const entry of Object.values(value)) deepFreeze(entry);
    return Object.freeze(value) as T;
  }
  return value;
}

function sameValue(left: unknown, right: unknown): boolean {
  if (Object.is(left, right)) return true;
  if (Array.isArray(left) || Array.isArray(right)) {
    if (!Array.isArray(left) || !Array.isArray(right)) return false;
    if (left.length !== right.length) return false;
    for (let index = 0; index < left.length; index += 1) {
      if (!(index in left) || !(index in right)) return false;
      if (!sameValue(left[index], right[index])) return false;
    }
    return true;
  }
  if (isRecord(left) || isRecord(right)) {
    if (!isRecord(left) || !isRecord(right)) return false;
    const leftKeys = Object.keys(left).sort();
    const rightKeys = Object.keys(right).sort();
    if (!sameValue(leftKeys, rightKeys)) return false;
    for (const key of leftKeys) {
      if (!sameValue(left[key], right[key])) return false;
    }
    return true;
  }
  return false;
}

function parseOperationError(value: unknown): OperationError | null {
  if (!isRecord(value)) return null;
  const code = value['code'];
  const phase = value['phase'];
  const message = value['message'];
  const retryable = value['retryable'];
  const certainty = value['certainty'];
  const nativeCode = value['nativeCode'];
  if (
    typeof code !== 'string' ||
    !ERROR_CODE_SET.has(code) ||
    typeof phase !== 'string' ||
    !PHASES.has(phase) ||
    typeof message !== 'string' ||
    typeof retryable !== 'boolean'
  ) {
    return null;
  }
  if (
    certainty !== undefined &&
    certainty !== 'proved' &&
    certainty !== 'uncertain'
  ) {
    return null;
  }
  if (
    nativeCode !== undefined &&
    !(
      typeof nativeCode === 'string' ||
      (typeof nativeCode === 'number' && Number.isSafeInteger(nativeCode))
    )
  ) {
    return null;
  }
  return Object.freeze({
    code: code as OperationError['code'],
    phase: phase as OperationError['phase'],
    message,
    retryable,
    ...(certainty === undefined ? {} : { certainty }),
    ...(nativeCode === undefined ? {} : { nativeCode }),
  });
}

function parseEdgeIndex(value: unknown, stageCount: number): number | null {
  const edge = safeCount(value);
  if (edge === null || edge >= stageCount - 1) return null;
  return edge;
}

function parseStageIndex(value: unknown, stageCount: number): number | null {
  const stage = safeCount(value);
  if (stage === null || stage >= stageCount) return null;
  return stage;
}

function parseEof(
  payload: Record<string, unknown>,
  context: PipelineConsumerContext,
  atNativeMs: number,
): ParseResult<PipelineProducerEof> {
  const edgeIndex = parseEdgeIndex(payload['edgeIndex'], context.stageCount);
  const readPrefix = safeCount(payload['readPrefix']);
  const retainedBytes = safeCount(payload['retainedBytes']);
  if (
    edgeIndex === null ||
    readPrefix === null ||
    retainedBytes === null ||
    retainedBytes > readPrefix
  ) {
    return protocolFailure('producer-eof has an invalid prefix');
  }
  return {
    ok: true,
    value: deepFreeze({
      kind: 'producer-eof',
      operationId: context.operationId,
      atNativeMs,
      edgeIndex,
      readPrefix,
      retainedBytes,
    }),
  };
}

function parseClosure(
  payload: Record<string, unknown>,
  context: PipelineConsumerContext,
  atNativeMs: number,
): ParseResult<PipelineConsumerClosure> {
  const edgeIndex = parseEdgeIndex(payload['edgeIndex'], context.stageCount);
  const closure = payload['closure'];
  const readPrefix = safeCount(payload['readPrefix']);
  const writtenPrefix = safeCount(payload['writtenPrefix']);
  if (
    edgeIndex === null ||
    (closure !== 'write-refused' && closure !== 'disconnect') ||
    readPrefix === null ||
    writtenPrefix === null ||
    writtenPrefix > readPrefix
  ) {
    return protocolFailure('consumer-closure has an invalid prefix');
  }
  return {
    ok: true,
    value: deepFreeze({
      kind: 'consumer-closure',
      operationId: context.operationId,
      atNativeMs,
      edgeIndex,
      closure,
      readPrefix,
      writtenPrefix,
    }),
  };
}

function parseDiscarded(
  value: unknown,
  writtenPrefix: number,
  readPrefix: number,
): ReadonlyArray<{ readonly from: number; readonly to: number }> | null {
  if (!Array.isArray(value) || value.length > readPrefix - writtenPrefix) {
    return null;
  }
  const ranges = denseArray(value, (entry) => {
    if (!isRecord(entry)) return null;
    const from = safeCount(entry['from']);
    const to = safeCount(entry['to']);
    if (from === null || to === null || from >= to) return null;
    if (from < writtenPrefix || to > readPrefix) return null;
    return { from, to };
  });
  if (ranges === null) return null;
  if (writtenPrefix === readPrefix) return ranges.length === 0 ? ranges : null;
  if (ranges.length === 0) return null;
  if (ranges[0]!.from !== writtenPrefix) return null;
  if (ranges[ranges.length - 1]!.to !== readPrefix) return null;
  for (let index = 1; index < ranges.length; index += 1) {
    if (ranges[index]!.from !== ranges[index - 1]!.to) return null;
  }
  return Object.freeze(
    ranges.map((range) => Object.freeze({ from: range.from, to: range.to })),
  );
}

function parseSettlement(
  payload: Record<string, unknown>,
  context: PipelineConsumerContext,
  atNativeMs: number,
): ParseResult<PipelineRelaySettlement> {
  const edgeIndex = parseEdgeIndex(payload['edgeIndex'], context.stageCount);
  const state = payload['state'];
  const readPrefix = safeCount(payload['readPrefix']);
  const writtenPrefix = safeCount(payload['writtenPrefix']);
  const retainedBytes = payload['retainedBytes'];
  if (
    edgeIndex === null ||
    (state !== 'settled' && state !== 'failed') ||
    readPrefix === null ||
    writtenPrefix === null ||
    writtenPrefix > readPrefix ||
    retainedBytes !== 0
  ) {
    return protocolFailure('relay-settlement has an invalid prefix');
  }
  const discarded = parseDiscarded(
    payload['discarded'],
    writtenPrefix,
    readPrefix,
  );
  if (discarded === null) {
    return protocolFailure('relay-settlement has an invalid discarded suffix');
  }
  const rawError = payload['error'];
  if (state === 'settled') {
    if (rawError !== null) {
      return protocolFailure('a settled relay must have no error');
    }
    return {
      ok: true,
      value: deepFreeze({
        kind: 'relay-settlement',
        operationId: context.operationId,
        atNativeMs,
        edgeIndex,
        state,
        readPrefix,
        writtenPrefix,
        retainedBytes: 0,
        discarded,
        error: null,
      }),
    };
  }
  const error = parseOperationError(rawError);
  if (error === null) {
    return protocolFailure('a failed relay needs a structured error');
  }
  return {
    ok: true,
    value: deepFreeze({
      kind: 'relay-settlement',
      operationId: context.operationId,
      atNativeMs,
      edgeIndex,
      state,
      readPrefix,
      writtenPrefix,
      retainedBytes: 0,
      discarded,
      error,
    }),
  };
}

function parseTargets(
  value: unknown,
  cut: number,
): PipelineRetirementTarget[] | null {
  if (!Array.isArray(value) || value.length > cut) return null;
  const targets = denseArray<PipelineRetirementTarget>(value, (entry) => {
    if (!isRecord(entry)) return null;
    const stageIndex = parseStageIndex(entry['stageIndex'], cut);
    const root = entry['root'];
    if (stageIndex === null || (root !== 'live' && root !== 'exited')) {
      return null;
    }
    return { stageIndex, root };
  });
  if (targets === null || targets.length === 0) return null;
  for (let index = 1; index < targets.length; index += 1) {
    if (targets[index]!.stageIndex <= targets[index - 1]!.stageIndex)
      return null;
  }
  return targets;
}

function parseDecision(
  payload: Record<string, unknown>,
  context: PipelineConsumerContext,
  atNativeMs: number,
): ParseResult<PipelineRetirementDecision> {
  const sequence = safePositive(payload['sequence']);
  const cut = safePositive(payload['cutConsumerStageIndex']);
  const edgeIndex = parseEdgeIndex(payload['edgeIndex'], context.stageCount);
  const reason = payload['reason'];
  if (
    sequence === null ||
    sequence > context.stageCount - 1 ||
    cut === null ||
    cut > context.stageCount - 1 ||
    edgeIndex === null ||
    edgeIndex !== cut - 1 ||
    reason !== 'consumer-success'
  ) {
    return protocolFailure('retirement has invalid sequence, cut or edge');
  }
  if (
    !Array.isArray(payload['affectedPrefix']) ||
    payload['affectedPrefix'].length !== cut
  ) {
    return protocolFailure('retirement prefix is not the exact cut');
  }
  const prefix = denseArray(payload['affectedPrefix'], (entry) =>
    safeCount(entry),
  );
  if (
    prefix === null ||
    prefix.length !== cut ||
    prefix.some((entry, index) => entry !== index)
  ) {
    return protocolFailure('retirement prefix is not the exact cut');
  }
  const targets = parseTargets(payload['targets'], cut);
  if (targets === null) {
    return protocolFailure('retirement targets are invalid');
  }
  const rawExit = payload['consumerExit'];
  if (!isRecord(rawExit)) {
    return protocolFailure('retirement has no consumer exit');
  }
  const exitAt = safePositive(rawExit['atNativeMs']);
  if (
    rawExit['exitCode'] !== 0 ||
    exitAt === null ||
    rawExit['certainty'] !== 'proved'
  ) {
    return protocolFailure('retirement consumer exit is not proved zero');
  }
  if (exitAt > atNativeMs) {
    return protocolFailure('retirement consumer exit follows its decision');
  }
  return {
    ok: true,
    value: deepFreeze({
      kind: 'retirement',
      operationId: context.operationId,
      atNativeMs,
      sequence,
      cutConsumerStageIndex: cut,
      edgeIndex,
      reason,
      affectedPrefix: prefix,
      targets: targets.map((target) => ({ ...target })),
      consumerExit: { exitCode: 0, atNativeMs: exitAt, certainty: 'proved' },
    }),
  };
}

function parseStop(
  payload: Record<string, unknown>,
  context: PipelineConsumerContext,
  atNativeMs: number,
): ParseResult<PipelineRetirementStop> {
  const decisionSequence = safePositive(payload['decisionSequence']);
  const stageIndex = parseStageIndex(payload['stageIndex'], context.stageCount);
  const revision = safeCount(payload['revision']);
  const status = payload['status'];
  if (
    decisionSequence === null ||
    decisionSequence > context.stageCount - 1 ||
    stageIndex === null ||
    revision === null ||
    (status !== 'requested' &&
      status !== 'refused' &&
      status !== 'failed' &&
      status !== 'completed') ||
    payload['scope'] !== 'stage-job' ||
    payload['method'] !== 'terminate-job'
  ) {
    return protocolFailure('retirement-stop has invalid identity or status');
  }
  const rawError = payload['error'];
  const parsedError = rawError === null ? null : parseOperationError(rawError);
  if (rawError !== null && parsedError === null) {
    return protocolFailure('retirement-stop has an invalid structured error');
  }
  if (status === 'requested' || status === 'completed') {
    if (parsedError !== null) {
      return protocolFailure('a requested/completed stop must have no error');
    }
  } else if (parsedError === null) {
    return protocolFailure('a refused/failed stop needs a structured error');
  }
  const error = parsedError;
  return {
    ok: true,
    value: deepFreeze({
      kind: 'retirement-stop',
      operationId: context.operationId,
      atNativeMs,
      decisionSequence,
      stageIndex,
      scope: 'stage-job',
      method: 'terminate-job',
      revision,
      status,
      error,
    }),
  };
}

export function parsePipelineConsumerFact(
  payload: unknown,
  context: PipelineConsumerContext,
): ParseResult<PipelineConsumerFact> {
  if (
    typeof context.operationId !== 'string' ||
    context.operationId.length === 0 ||
    safePositive(context.stageCount) === null
  ) {
    return {
      ok: false,
      error: pipelineProtocolError(
        'ARGUMENT_INVALID',
        'invalid pipeline consumer context',
        'read',
      ),
    };
  }
  if (!isRecord(payload))
    return protocolFailure('consumer fact is not an object');
  if (payload['operationId'] !== context.operationId) {
    return protocolFailure('consumer fact names another operation');
  }
  const atNativeMs = safePositive(payload['atNativeMs']);
  if (atNativeMs === null) {
    return protocolFailure('consumer fact has no positive native timestamp');
  }
  switch (payload['kind']) {
    case 'producer-eof':
      return parseEof(payload, context, atNativeMs);
    case 'consumer-closure':
      return parseClosure(payload, context, atNativeMs);
    case 'relay-settlement':
      return parseSettlement(payload, context, atNativeMs);
    case 'retirement':
      return parseDecision(payload, context, atNativeMs);
    case 'retirement-stop':
      return parseStop(payload, context, atNativeMs);
    default:
      return protocolFailure('unknown consumer fact kind');
  }
}

interface ConsumerState {
  readonly eofs: Map<number, PipelineProducerEof>;
  readonly closures: Map<number, PipelineConsumerClosure>;
  readonly settlements: Map<number, PipelineRelaySettlement>;
  readonly decisions: Map<number, PipelineRetirementDecision>;
  readonly stops: Map<string, PipelineRetirementStop>;
  readonly locallySettledStops: Set<string>;
  readonly targets: Set<number>;
  maxCut: number;
  nextSequence: number;
}

function emptyState(): ConsumerState {
  return {
    eofs: new Map(),
    closures: new Map(),
    settlements: new Map(),
    decisions: new Map(),
    stops: new Map(),
    locallySettledStops: new Set(),
    targets: new Set(),
    maxCut: 0,
    nextSequence: 1,
  };
}

function cloneState(state: ConsumerState): ConsumerState {
  return {
    eofs: new Map(state.eofs),
    closures: new Map(state.closures),
    settlements: new Map(state.settlements),
    decisions: new Map(state.decisions),
    stops: new Map(state.stops),
    locallySettledStops: new Set(state.locallySettledStops),
    targets: new Set(state.targets),
    maxCut: state.maxCut,
    nextSequence: state.nextSequence,
  };
}

function stopKey(decisionSequence: number, stageIndex: number): string {
  return `${decisionSequence}:${stageIndex}`;
}

function decisionProved(
  state: ConsumerState,
  decision: PipelineRetirementDecision,
): boolean {
  const closure = state.closures.get(decision.edgeIndex);
  if (closure !== undefined) {
    return closure.atNativeMs <= decision.atNativeMs;
  }
  const eof = state.eofs.get(decision.edgeIndex);
  const settlement = state.settlements.get(decision.edgeIndex);
  return (
    eof !== undefined &&
    settlement !== undefined &&
    settlement.state === 'settled' &&
    settlement.readPrefix === settlement.writtenPrefix &&
    settlement.discarded.length === 0 &&
    eof.readPrefix === settlement.readPrefix &&
    eof.atNativeMs <= decision.atNativeMs &&
    settlement.atNativeMs <= decision.atNativeMs
  );
}

function applyFact(
  state: ConsumerState,
  fact: PipelineConsumerFact,
): ApplyResult {
  switch (fact.kind) {
    case 'producer-eof': {
      const previous = state.eofs.get(fact.edgeIndex);
      if (previous !== undefined) {
        return sameValue(previous, fact)
          ? { ok: true, changed: false }
          : protocolApplyFailure('producer-eof changed for one edge');
      }
      const settlement = state.settlements.get(fact.edgeIndex);
      if (
        settlement !== undefined &&
        (settlement.readPrefix !== fact.readPrefix ||
          settlement.atNativeMs < fact.atNativeMs)
      ) {
        return protocolApplyFailure('producer-eof disagrees with settlement');
      }
      const closure = state.closures.get(fact.edgeIndex);
      if (closure !== undefined && closure.readPrefix !== fact.readPrefix) {
        return protocolApplyFailure('producer-eof disagrees with closure');
      }
      state.eofs.set(fact.edgeIndex, fact);
      return { ok: true, changed: true };
    }
    case 'consumer-closure': {
      const previous = state.closures.get(fact.edgeIndex);
      if (previous !== undefined) {
        return sameValue(previous, fact)
          ? { ok: true, changed: false }
          : protocolApplyFailure('consumer-closure changed for one edge');
      }
      const settlement = state.settlements.get(fact.edgeIndex);
      if (
        settlement !== undefined &&
        (settlement.readPrefix !== fact.readPrefix ||
          settlement.writtenPrefix !== fact.writtenPrefix ||
          settlement.atNativeMs < fact.atNativeMs)
      ) {
        return protocolApplyFailure(
          'consumer-closure disagrees with settlement',
        );
      }
      const eof = state.eofs.get(fact.edgeIndex);
      if (eof !== undefined && eof.readPrefix !== fact.readPrefix) {
        return protocolApplyFailure(
          'consumer-closure disagrees with producer-eof',
        );
      }
      state.closures.set(fact.edgeIndex, fact);
      return { ok: true, changed: true };
    }
    case 'relay-settlement': {
      const previous = state.settlements.get(fact.edgeIndex);
      if (previous !== undefined) {
        return sameValue(previous, fact)
          ? { ok: true, changed: false }
          : protocolApplyFailure('relay-settlement changed for one edge');
      }
      const eof = state.eofs.get(fact.edgeIndex);
      if (
        eof !== undefined &&
        (eof.readPrefix !== fact.readPrefix || fact.atNativeMs < eof.atNativeMs)
      ) {
        return protocolApplyFailure(
          'relay-settlement disagrees with producer-eof',
        );
      }
      const closure = state.closures.get(fact.edgeIndex);
      if (
        closure !== undefined &&
        (closure.readPrefix !== fact.readPrefix ||
          closure.writtenPrefix !== fact.writtenPrefix ||
          fact.atNativeMs < closure.atNativeMs)
      ) {
        return protocolApplyFailure('relay-settlement disagrees with closure');
      }
      state.settlements.set(fact.edgeIndex, fact);
      return { ok: true, changed: true };
    }
    case 'retirement': {
      const previous = state.decisions.get(fact.sequence);
      if (previous !== undefined) {
        return sameValue(previous, fact)
          ? { ok: true, changed: false }
          : protocolApplyFailure('retirement decision changed');
      }
      if (fact.sequence !== state.nextSequence) {
        return protocolApplyFailure('retirement sequences are not contiguous');
      }
      if (fact.cutConsumerStageIndex <= state.maxCut) {
        return protocolApplyFailure('retirement cuts must strictly increase');
      }
      const prior = state.decisions.get(fact.sequence - 1);
      if (prior !== undefined && fact.atNativeMs < prior.atNativeMs) {
        return protocolApplyFailure(
          'retirement decision time regressed across cuts',
        );
      }
      for (const target of fact.targets) {
        if (state.targets.has(target.stageIndex)) {
          return protocolApplyFailure('a stage scope is targeted twice');
        }
      }
      if (!decisionProved(state, fact)) {
        return protocolApplyFailure('retirement lacks its edge proof');
      }
      state.decisions.set(fact.sequence, fact);
      for (const target of fact.targets) state.targets.add(target.stageIndex);
      state.maxCut = fact.cutConsumerStageIndex;
      state.nextSequence = fact.sequence + 1;
      return { ok: true, changed: true };
    }
    case 'retirement-stop': {
      const decision = state.decisions.get(fact.decisionSequence);
      if (
        decision === undefined ||
        !decision.targets.some(
          (target) => target.stageIndex === fact.stageIndex,
        )
      ) {
        return protocolApplyFailure(
          'retirement-stop names no committed target',
        );
      }
      if (fact.atNativeMs < decision.atNativeMs) {
        return protocolApplyFailure('retirement-stop precedes its decision');
      }
      const key = stopKey(fact.decisionSequence, fact.stageIndex);
      const previous = state.stops.get(key);
      if (previous !== undefined && state.locallySettledStops.has(key)) {
        if (fact.status !== 'completed') return { ok: true, changed: false };
        // A proved completion supersedes the host's uncertain settlement of an
        // unobserved stop, whatever revision either side computed locally.
        state.stops.set(key, {
          ...fact,
          revision: Math.min(
            Number.MAX_SAFE_INTEGER,
            Math.max(fact.revision, previous.revision + 1),
          ),
        });
        state.locallySettledStops.delete(key);
        return { ok: true, changed: true };
      }
      if (previous !== undefined) {
        if (fact.revision < previous.revision) {
          return { ok: true, changed: false };
        }
        if (fact.revision === previous.revision) {
          return sameValue(previous, fact)
            ? { ok: true, changed: false }
            : protocolApplyFailure(
                'stop revision changed at the same revision',
              );
        }
        if (previous.status === 'completed' && fact.status !== 'completed') {
          return protocolApplyFailure(
            'a higher stop revision regressed completion',
          );
        }
        if (fact.atNativeMs < previous.atNativeMs) {
          return protocolApplyFailure(
            'a higher stop revision regressed observation time',
          );
        }
        state.stops.set(key, fact);
        return { ok: true, changed: true };
      }
      state.stops.set(key, fact);
      return { ok: true, changed: true };
    }
    default:
      return protocolApplyFailure('unknown consumer fact');
  }
}

function protocolApplyFailure(message: string): ApplyResult {
  return {
    ok: false,
    error: pipelineProtocolError('PROTOCOL_VIOLATION', message, 'read'),
  };
}

function applySnapshot(
  state: ConsumerState,
  snapshot: PipelineConsumerSnapshot,
): ApplyResult {
  const ordered = [
    ...snapshot.producerEofs,
    ...snapshot.closures,
    ...snapshot.settlements,
    ...[...snapshot.retirements].sort(
      (left, right) => left.sequence - right.sequence,
    ),
    ...snapshot.stops,
  ];
  let changed = false;
  for (const fact of ordered) {
    const result = applyFact(state, fact);
    if (!result.ok) return result;
    changed = changed || result.changed;
  }
  return { ok: true, changed };
}

function snapshotFromState(state: ConsumerState): PipelineConsumerSnapshot {
  return deepFreeze({
    producerEofs: [...state.eofs.values()].sort(
      (left, right) => left.edgeIndex - right.edgeIndex,
    ),
    closures: [...state.closures.values()].sort(
      (left, right) => left.edgeIndex - right.edgeIndex,
    ),
    retirements: [...state.decisions.values()].sort(
      (left, right) => left.sequence - right.sequence,
    ),
    stops: [...state.stops.values()].sort((left, right) => {
      if (left.decisionSequence !== right.decisionSequence) {
        return left.decisionSequence - right.decisionSequence;
      }
      return left.stageIndex - right.stageIndex;
    }),
    settlements: [...state.settlements.values()].sort(
      (left, right) => left.edgeIndex - right.edgeIndex,
    ),
  });
}

export function parsePipelineConsumerSnapshot(
  payload: unknown,
  context: PipelineConsumerContext,
): ParseResult<PipelineConsumerSnapshot> {
  if (
    typeof context.operationId !== 'string' ||
    context.operationId.length === 0 ||
    safePositive(context.stageCount) === null
  ) {
    return {
      ok: false,
      error: pipelineProtocolError(
        'ARGUMENT_INVALID',
        'invalid pipeline consumer context',
        'read',
      ),
    };
  }
  if (!isRecord(payload))
    return protocolFailure('consumer snapshot is not an object');
  const limit = context.stageCount - 1;
  const parseList = <T>(
    name: string,
    parse: (entry: unknown) => ParseResult<T>,
  ): ParseResult<readonly T[]> => {
    const raw = payload[name];
    if (!Array.isArray(raw) || raw.length > limit) {
      return protocolFailure(`consumer snapshot ${name} exceeds its bound`);
    }
    const parsed: T[] = [];
    for (let index = 0; index < raw.length; index += 1) {
      if (!(index in raw)) {
        return protocolFailure(`consumer snapshot ${name} is sparse`);
      }
      const entry = parse(raw[index]);
      if (entry.ok === false) return entry;
      parsed.push(entry.value);
    }
    if (parsed.length > limit) {
      return protocolFailure(`consumer snapshot ${name} exceeds its bound`);
    }
    return { ok: true, value: parsed };
  };
  const eofs = parseList('producerEofs', (entry) =>
    parseFactAs(entry, context, 'producer-eof'),
  );
  if (eofs.ok === false) return eofs;
  const closures = parseList('closures', (entry) =>
    parseFactAs(entry, context, 'consumer-closure'),
  );
  if (closures.ok === false) return closures;
  const settlements = parseList('settlements', (entry) =>
    parseFactAs(entry, context, 'relay-settlement'),
  );
  if (settlements.ok === false) return settlements;
  const retirements = parseList('retirements', (entry) =>
    parseFactAs(entry, context, 'retirement'),
  );
  if (retirements.ok === false) return retirements;
  const stops = parseList('stops', (entry) =>
    parseFactAs(entry, context, 'retirement-stop'),
  );
  if (stops.ok === false) return stops;

  const snapshot: PipelineConsumerSnapshot = deepFreeze({
    producerEofs: eofs.value as readonly PipelineProducerEof[],
    closures: closures.value as readonly PipelineConsumerClosure[],
    settlements: settlements.value as readonly PipelineRelaySettlement[],
    retirements: retirements.value as readonly PipelineRetirementDecision[],
    stops: stops.value as readonly PipelineRetirementStop[],
  });
  const validated = applySnapshot(emptyState(), snapshot);
  if (validated.ok === false) return validated;
  return { ok: true, value: snapshot };
}

function parseFactAs(
  payload: unknown,
  context: PipelineConsumerContext,
  kind: PipelineConsumerFact['kind'],
): ParseResult<PipelineConsumerFact> {
  const parsed = parsePipelineConsumerFact(payload, context);
  if (parsed.ok === false) return parsed;
  if (parsed.value.kind !== kind) {
    return protocolFailure(`unexpected ${parsed.value.kind} in ${kind} list`);
  }
  return parsed;
}

export class PipelineConsumerLedger {
  private state: ConsumerState = emptyState();
  private readonly context: PipelineConsumerContext;

  constructor(context: PipelineConsumerContext) {
    if (
      typeof context.operationId !== 'string' ||
      context.operationId.length === 0 ||
      safePositive(context.stageCount) === null
    ) {
      throw new TypeError('a pipeline consumer ledger needs a valid context');
    }
    this.context = {
      operationId: context.operationId,
      stageCount: context.stageCount,
    };
  }

  accept(fact: unknown): ParseResult<{ readonly changed: boolean }> {
    const parsed = parsePipelineConsumerFact(fact, this.context);
    if (parsed.ok === false) return parsed;
    const applied = applyFact(this.state, parsed.value);
    return applied.ok
      ? { ok: true, value: { changed: applied.changed } }
      : applied;
  }

  replay(snapshot: unknown): ParseResult<{ readonly changed: boolean }> {
    const parsed = parsePipelineConsumerSnapshot(snapshot, this.context);
    if (parsed.ok === false) return parsed;
    const next = cloneState(this.state);
    const applied = applySnapshot(next, parsed.value);
    if (applied.ok === false) return applied;
    const changed = !sameValue(
      snapshotFromState(this.state),
      snapshotFromState(next),
    );
    this.state = next;
    return { ok: true, value: { changed } };
  }

  /** Close the host's evidence for stops that never reported a final outcome. */
  settleUnobservedStops(error: OperationError, atNativeMs: number): boolean {
    let changed = false;
    for (const decision of this.state.decisions.values()) {
      for (const target of decision.targets) {
        const key = stopKey(decision.sequence, target.stageIndex);
        const previous = this.state.stops.get(key);
        if (previous !== undefined && previous.status !== 'requested') continue;
        this.state.stops.set(key, {
          kind: 'retirement-stop',
          operationId: this.context.operationId,
          decisionSequence: decision.sequence,
          stageIndex: target.stageIndex,
          scope: 'stage-job',
          method: 'terminate-job',
          revision: Math.min(
            Number.MAX_SAFE_INTEGER,
            Number(previous?.revision ?? 0) + 1,
          ),
          status: 'failed',
          error: structuredClone(error),
          atNativeMs: Math.max(
            atNativeMs,
            previous?.atNativeMs ?? decision.atNativeMs,
          ),
        });
        this.state.locallySettledStops.add(key);
        changed = true;
      }
    }
    return changed;
  }

  snapshot(): PipelineConsumerSnapshot {
    return snapshotFromState(this.state);
  }
}
