/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Exact wire shapes for the frozen I34 pipeline graph seam.
 *
 * Pure builders and validators only: no sockets, no clocks, no ownership. The
 * backend uses these to construct `reserve`/`spawn-pipeline` frames and to
 * validate every acknowledgement before it creates public references.
 */

import type {
  PipelineLaunchConfig,
  PipelineStageStreamIds,
} from './pipeline-contract.js';
import type {
  PipelineDeadlineFact,
  PipelineStageExitFact,
  PipelineStageLaunchFact,
} from './pipeline-contract.js';
import type { OperationError } from './types.js';
import { ERROR_CODES } from './types.js';
import type { DeadlineOutcome, ReadableBounds } from './process-contract.js';

export const PIPELINE_MIN_STAGES = 1;
export const PIPELINE_MAX_STAGES = 16;

export type PipelineGraphStdin = 'closed' | 'pipe' | 'file';

export function pipelineProtocolError(
  code: OperationError['code'],
  message: string,
  phase: OperationError['phase'] = 'launch',
): OperationError {
  return { code, phase, message, retryable: false, certainty: 'proved' };
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function safePositive(value: unknown): number | null {
  return typeof value === 'number' && Number.isSafeInteger(value) && value > 0
    ? value
    : null;
}

function safeCount(value: unknown): number | null {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0
    ? value
    : null;
}

export function graphStdinMode(
  stdin: PipelineLaunchConfig['stdin'],
): PipelineGraphStdin {
  return stdin === 'closed' || stdin === 'pipe' ? stdin : 'file';
}

/** Validate a launch configuration before any reservation is requested. */
export function validatePipelineLaunch(
  config: PipelineLaunchConfig,
):
  | { ok: true; value: readonly PipelineGraphStdin[] }
  | { ok: false; error: OperationError } {
  const stages = config.stages;
  if (
    config.completion !== undefined &&
    config.completion !== 'strict' &&
    config.completion !== 'consumer'
  )
    return {
      ok: false,
      error: pipelineProtocolError(
        'ARGUMENT_INVALID',
        'Unknown pipeline completion mode.',
        'admission',
      ),
    };
  if (
    !Array.isArray(stages) ||
    stages.length < PIPELINE_MIN_STAGES ||
    stages.length > PIPELINE_MAX_STAGES
  ) {
    return {
      ok: false,
      error: pipelineProtocolError(
        'ARGUMENT_INVALID',
        `a pipeline needs between ${PIPELINE_MIN_STAGES} and ${PIPELINE_MAX_STAGES} stages`,
        'admission',
      ),
    };
  }
  const modes: PipelineGraphStdin[] = [];
  for (let index = 0; index < stages.length; index += 1) {
    const stage = stages[index];
    if (!isRecord(stage) || stage['index'] !== index) {
      return {
        ok: false,
        error: pipelineProtocolError(
          'ARGUMENT_INVALID',
          'stage indices must be contiguous from zero',
          'admission',
        ),
      };
    }
    if (
      typeof stage['program'] !== 'string' ||
      stage['program'].length === 0 ||
      stage['program'].includes('\u0000')
    ) {
      return {
        ok: false,
        error: pipelineProtocolError(
          'ARGUMENT_INVALID',
          `stage ${index} needs a non-empty executable`,
          'admission',
        ),
      };
    }
    if (
      !Array.isArray(stage['argv']) ||
      stage['argv'].some((arg) => typeof arg !== 'string')
    ) {
      return {
        ok: false,
        error: pipelineProtocolError(
          'ARGUMENT_INVALID',
          `stage ${index} arguments must be strings`,
          'admission',
        ),
      };
    }
    if (
      typeof stage['cwd'] !== 'string' ||
      stage['cwd'].length === 0 ||
      stage['cwd'].includes('\u0000')
    ) {
      return {
        ok: false,
        error: pipelineProtocolError(
          'ARGUMENT_INVALID',
          `stage ${index} needs an absolute captured cwd`,
          'admission',
        ),
      };
    }
    if (!isRecord(stage['env'])) {
      return {
        ok: false,
        error: pipelineProtocolError(
          'ARGUMENT_INVALID',
          `stage ${index} environment must be an object`,
          'admission',
        ),
      };
    }
    const localDeadline = stage['deadlineNativeMs'];
    if (localDeadline !== null && safePositive(localDeadline) === null) {
      return {
        ok: false,
        error: pipelineProtocolError(
          'ARGUMENT_INVALID',
          `stage ${index} deadline must be null or a positive exact native millisecond count`,
          'admission',
        ),
      };
    }
    modes.push(index === 0 ? graphStdinMode(config.stdin) : 'pipe');
  }
  if (
    graphStdinMode(config.stdin) === 'file' &&
    (typeof config.stdin !== 'object' ||
      typeof config.stdin.file !== 'string' ||
      config.stdin.file.length === 0)
  ) {
    return {
      ok: false,
      error: pipelineProtocolError(
        'ARGUMENT_INVALID',
        'a file graph stdin needs a non-empty path',
        'admission',
      ),
    };
  }
  return { ok: true, value: modes };
}

/** The graph rows sent by `reserve`; no public reader exists for an edge. */
export function pipelineReserveStages(
  modes: readonly PipelineGraphStdin[],
): ReadonlyArray<{
  readonly index: number;
  readonly stdin: PipelineGraphStdin;
}> {
  return modes.map((stdin, index) => ({ index, stdin }));
}

export function pipelineSpawnStages(
  config: PipelineLaunchConfig,
  stageDeadlines: boolean,
): ReadonlyArray<{
  readonly index: number;
  readonly executable: string;
  readonly argv: readonly string[];
  readonly cwd: string;
  readonly env: Readonly<Record<string, string>>;
  readonly deadlineNativeMs?: number | null;
}> {
  return config.stages.map((stage) => ({
    index: stage['index'],
    executable: stage['program'],
    argv: [...stage['argv']],
    cwd: stage['cwd'],
    env: { ...stage['env'] },
    ...(stageDeadlines ? { deadlineNativeMs: stage['deadlineNativeMs'] } : {}),
  }));
}

export interface PipelineReserveExpectation {
  readonly operationId: string;
  readonly workerIncarnation: string;
  readonly stageCount: number;
  readonly stdinMode: PipelineGraphStdin;
  readonly dataFrameMax: number;
  readonly socketHighWaterMark: number;
  /** Require the reserve acknowledgement to echo `pipelineStageDeadlines: 1`. */
  readonly stageDeadlines: boolean;
  readonly completion?: 'strict' | 'consumer';
}

export interface PipelineReserveValidated {
  readonly reservationId: number;
  readonly stages: readonly PipelineStageStreamIds[];
  readonly compatibility: {
    readonly stdin: number | null;
    readonly stdout: number;
    readonly stderr: number;
  };
  readonly credit: {
    readonly stdout: ReadableBounds;
    readonly stderr: ReadonlyArray<
      ReadableBounds & {
        readonly stageIndex: number;
      }
    >;
  };
}

function creditBounds(
  raw: unknown,
  dataFrameMax: number,
  socketHighWaterMark: number,
): ReadableBounds | null {
  if (!isRecord(raw)) return null;
  const producer = safePositive(raw['producerBufferedBytes']);
  const batch = safePositive(raw['maxBatchBytes']);
  if (producer === null || batch === null || batch > dataFrameMax) return null;
  return {
    producerBufferedBytes: producer + socketHighWaterMark + batch,
    maxBatchBytes: batch,
  };
}

/**
 * Validate the graph reserve acknowledgement exactly: identity, contiguous
 * rows, unique numbers, the exact `3N-1+[G=pipe]` count, the compatibility
 * projection and per-exposed-reader credit.
 */
export function validatePipelineReserveAck(
  response: Record<string, unknown>,
  expected: PipelineReserveExpectation,
):
  | { ok: true; value: PipelineReserveValidated }
  | { ok: false; error: OperationError } {
  const fail = (
    message: string,
    code: OperationError['code'] = 'PROTOCOL_VIOLATION',
  ) => ({ ok: false as const, error: pipelineProtocolError(code, message) });
  if (
    response['accepted'] !== false &&
    expected.completion === 'consumer' &&
    response['pipelineConsumerRelay'] !== 1
  )
    return fail(
      'The reserve acknowledgement did not negotiate consumer relay version 1.',
    );
  if (response['accepted'] === false) {
    const raw = response['error'];
    const message =
      isRecord(raw) && typeof raw['message'] === 'string'
        ? raw['message']
        : 'Worker refused the pipeline reservation.';
    return fail(message, 'NATIVE_ERROR');
  }
  if (response['operationId'] !== expected.operationId) {
    return fail('pipeline reserve acknowledgement names another operation');
  }
  if (response['transport'] !== undefined) {
    return fail('pipeline reserve acknowledgement selected a byte transport');
  }
  if (expected.stageDeadlines) {
    if (response['pipelineStageDeadlines'] !== 1) {
      return fail(
        'pipeline reserve acknowledgement did not echo the stage-deadline feature',
      );
    }
  }
  const reservationId = safePositive(response['reservationId']);
  if (reservationId === null) {
    return fail('pipeline reserve acknowledgement has no exact reservation id');
  }
  if (
    response['workerIncarnation'] !== undefined &&
    response['workerIncarnation'] !== expected.workerIncarnation
  ) {
    return fail(
      'pipeline reserve acknowledgement names another worker incarnation',
    );
  }
  const graph = response['graph'];
  if (
    !isRecord(graph) ||
    graph['kind'] !== 'pipeline' ||
    !Array.isArray(graph['stages'])
  ) {
    return fail('pipeline reserve acknowledgement has no graph matrix');
  }
  const rows = graph['stages'];
  if (rows.length !== expected.stageCount) {
    return fail('pipeline reserve acknowledgement has the wrong stage count');
  }
  const stages: PipelineStageStreamIds[] = [];
  const seen = new Set<number>();
  for (let index = 0; index < rows.length; index += 1) {
    const row = rows[index];
    if (!isRecord(row) || row['index'] !== index) {
      return fail('pipeline stage rows must be indexed from zero in order');
    }
    const stdinRaw = row['stdin'];
    const stdin = stdinRaw === null ? null : safePositive(stdinRaw);
    if (stdinRaw !== null && stdin === null) {
      return fail(`pipeline stage ${index} has an invalid stdin number`);
    }
    const stdout = safePositive(row['stdout']);
    const stderr = safePositive(row['stderr']);
    if (stdout === null || stderr === null) {
      return fail(`pipeline stage ${index} has no exact stdout/stderr number`);
    }
    const wantStdin = index === 0 ? expected.stdinMode === 'pipe' : true;
    if ((stdin !== null) !== wantStdin) {
      return fail(`pipeline stage ${index} disagrees about stdin`);
    }
    for (const number of [stdin, stdout, stderr]) {
      if (number === null) continue;
      if (seen.has(number))
        return fail('pipeline stream numbers are not unique');
      seen.add(number);
    }
    stages.push({ index, stdin, stdout, stderr });
  }
  const expectedNumbers =
    expected.stageCount * 2 +
    (expected.stageCount - 1) +
    (expected.stdinMode === 'pipe' ? 1 : 0);
  if (seen.size !== expectedNumbers) {
    return fail('pipeline stream number count does not match the graph');
  }
  const streams = response['streams'];
  if (!isRecord(streams)) {
    return fail(
      'pipeline reserve acknowledgement has no compatibility projection',
    );
  }
  const compatibilityStdin =
    streams['stdin'] === null ? null : safePositive(streams['stdin']);
  const compatibilityStdout = safePositive(streams['stdout']);
  const compatibilityStderr = safePositive(streams['stderr']);
  if (
    compatibilityStdout === null ||
    compatibilityStderr === null ||
    (streams['stdin'] !== null && compatibilityStdin === null) ||
    compatibilityStdout !== stages[stages.length - 1]?.stdout ||
    compatibilityStderr !== stages[0]?.stderr ||
    compatibilityStdin !== (stages[0]?.stdin ?? null)
  ) {
    return fail(
      'pipeline compatibility streams disagree with the graph matrix',
    );
  }
  const compatibility = {
    stdin: compatibilityStdin,
    stdout: compatibilityStdout,
    stderr: compatibilityStderr,
  };
  const creditRaw = response['outputCredit'];
  if (!isRecord(creditRaw)) {
    return fail('pipeline reserve acknowledgement has no output credit');
  }
  const stdout = creditBounds(
    creditRaw['stdout'],
    expected.dataFrameMax,
    expected.socketHighWaterMark,
  );
  if (stdout === null)
    return fail('pipeline reserve acknowledgement has invalid stdout credit');
  const stderrRaw = creditRaw['stderr'];
  if (!Array.isArray(stderrRaw) || stderrRaw.length !== expected.stageCount) {
    return fail(
      'pipeline reserve acknowledgement has no per-stage stderr credit',
    );
  }
  const stderr: Array<ReadableBounds & { stageIndex: number }> = [];
  for (let index = 0; index < stderrRaw.length; index += 1) {
    const entry = stderrRaw[index];
    if (!isRecord(entry) || entry['stageIndex'] !== index) {
      return fail('pipeline stderr credit rows must be indexed in order');
    }
    const bounds = creditBounds(
      entry,
      expected.dataFrameMax,
      expected.socketHighWaterMark,
    );
    if (bounds === null) {
      return fail(`pipeline stage ${index} has invalid stderr credit`);
    }
    stderr.push({ ...bounds, stageIndex: index });
  }
  return {
    ok: true,
    value: { reservationId, stages, compatibility, credit: { stdout, stderr } },
  };
}

export interface PipelineSpawnReply {
  readonly accepted: boolean;
  readonly stages: readonly PipelineStageLaunchFact[];
  /** Worker refusal reason, validated; null for an accepted reply. */
  readonly error: OperationError | null;
}

const PUBLIC_ERROR_CODES: ReadonlySet<string> = new Set(ERROR_CODES);

const OPERATION_ERROR_PHASES: ReadonlySet<OperationError['phase']> = new Set([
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

/**
 * Validate one worker-provided error object. Public codes pass through; a native
 * diagnostic code is normalized to NATIVE_ERROR with the original code retained,
 * the same way worker rejections are mapped. A malformed phase or field is a
 * protocol violation, never a guess.
 */
function operationErrorFact(value: unknown): OperationError | null {
  if (!isRecord(value)) return null;
  const code = value['code'];
  const phase = value['phase'];
  const message = value['message'];
  const retryable = value['retryable'];
  const certainty = value['certainty'];
  if (
    typeof code !== 'string' ||
    code.length === 0 ||
    typeof phase !== 'string' ||
    !OPERATION_ERROR_PHASES.has(phase as OperationError['phase']) ||
    typeof message !== 'string' ||
    typeof retryable !== 'boolean' ||
    (certainty !== undefined &&
      certainty !== 'proved' &&
      certainty !== 'uncertain')
  ) {
    return null;
  }
  const publicCode: OperationError['code'] = PUBLIC_ERROR_CODES.has(code)
    ? (code as OperationError['code'])
    : 'NATIVE_ERROR';
  return {
    code: publicCode,
    phase: phase as OperationError['phase'],
    message,
    retryable,
    ...(certainty === undefined ? {} : { certainty }),
    ...(publicCode === code ? {} : { nativeCode: code }),
  };
}

/**
 * Parse a spawn-pipeline reply. Every row is validated for both accepted and
 * refused replies; a malformed or incomplete row set is a protocol violation,
 * never proof that nothing launched.
 */
export function parsePipelineSpawnReply(
  response: Record<string, unknown>,
  stageCount: number,
):
  | { ok: true; value: PipelineSpawnReply }
  | { ok: false; error: OperationError } {
  const fail = (message: string) => ({
    ok: false as const,
    error: pipelineProtocolError('PROTOCOL_VIOLATION', message),
  });
  const accepted = response['accepted'];
  if (typeof accepted !== 'boolean') {
    return fail('pipeline spawn acknowledgement has no boolean decision');
  }
  const rows = response['stages'];
  if (!Array.isArray(rows) || rows.length !== stageCount) {
    return fail('pipeline spawn acknowledgement has the wrong stage count');
  }
  const stages: PipelineStageLaunchFact[] = [];
  for (let index = 0; index < rows.length; index += 1) {
    const row = rows[index];
    if (!isRecord(row) || row['index'] !== index) {
      return fail('pipeline spawn rows must be indexed from zero in order');
    }
    const state = row['state'];
    if (
      state !== 'launched' &&
      state !== 'failed' &&
      state !== 'not-launched'
    ) {
      return fail(`pipeline stage ${index} has an unknown launch state`);
    }
    const rawError = row['error'];
    const rowError =
      rawError === null || rawError === undefined
        ? null
        : operationErrorFact(rawError);
    if (rawError !== null && rawError !== undefined && rowError === null) {
      return fail(`pipeline stage ${index} has an invalid launch error`);
    }
    if (state === 'failed' && rowError === null) {
      return fail(`pipeline stage ${index} failed without a launch error`);
    }
    stages.push({ stageIndex: index, state, error: rowError });
  }
  if (!accepted) {
    const error = operationErrorFact(response['error']);
    if (error === null) {
      return fail('a refused pipeline spawn has no structured error');
    }
    return { ok: true, value: { accepted: false, stages, error } };
  }
  return { ok: true, value: { accepted: true, stages, error: null } };
}

/** Parse one `stage-exit` payload; every field is a raw fact. */
export function parsePipelineStageExit(
  message: Record<string, unknown>,
  stageCount: number,
  stageDeadlines = false,
):
  | { ok: true; value: PipelineStageExitFact }
  | { ok: false; error: OperationError } {
  const fail = (text: string) => ({
    ok: false as const,
    error: pipelineProtocolError('PROTOCOL_VIOLATION', text),
  });
  const stageIndex = safeCount(message['stageIndex']);
  if (stageIndex === null || stageIndex >= stageCount) {
    return fail('stage-exit names an unknown stage');
  }
  const exitCode = message['exitCode'];
  if (
    exitCode !== null &&
    (typeof exitCode !== 'number' || !Number.isSafeInteger(exitCode))
  ) {
    return fail('stage-exit has an invalid exit code');
  }
  const signal = message['signal'];
  if (signal !== null && typeof signal !== 'string') {
    return fail('stage-exit has an invalid signal');
  }
  if (
    signal !== null &&
    (signal.startsWith('signal:') || signal.includes('+'))
  ) {
    return fail('stage-exit carries a combined signal token');
  }
  const coreDump = message['coreDump'] ?? null;
  if (coreDump !== null && typeof coreDump !== 'boolean') {
    return fail('stage-exit has an invalid core-dump fact');
  }
  if (signal !== null && coreDump === null) {
    return fail('stage-exit has no core-dump fact for a signal death');
  }
  const atNativeMs = safeCount(message['atNativeMs']);
  if (atNativeMs === null) return fail('stage-exit has no native timestamp');
  const certainty = message['certainty'];
  if (certainty !== 'proved' && certainty !== 'uncertain') {
    return fail('stage-exit has an invalid certainty');
  }
  if (typeof message['terminated'] !== 'boolean') {
    return fail('stage-exit has no termination fact');
  }
  const rawTimedOut = message['timedOut'];
  let timedOut: boolean | undefined;
  if (stageDeadlines) {
    if (typeof rawTimedOut !== 'boolean') {
      return fail('stage-exit has no timeout fact');
    }
    timedOut = rawTimedOut;
  } else if (rawTimedOut !== undefined && typeof rawTimedOut !== 'boolean') {
    return fail('stage-exit has an invalid timeout fact');
  } else {
    timedOut = rawTimedOut;
  }
  return {
    ok: true,
    value: {
      stageIndex,
      exitCode,
      signal,
      ...(coreDump === null ? {} : { coreDump }),
      atNativeMs,
      certainty,
      terminated: message['terminated'],
      ...(timedOut === undefined ? {} : { timedOut }),
    },
  };
}

export function sameStageExit(
  left: PipelineStageExitFact,
  right: PipelineStageExitFact,
): boolean {
  return (
    left.stageIndex === right.stageIndex &&
    left.exitCode === right.exitCode &&
    left.signal === right.signal &&
    left.coreDump === right.coreDump &&
    left.atNativeMs === right.atNativeMs &&
    left.certainty === right.certainty &&
    left.terminated === right.terminated &&
    left.timedOut === right.timedOut
  );
}

/**
 * Validate one typed deadline decision. A graph decision has no stage indices;
 * a stage decision carries the complete sorted unique earliest tied set.
 */
export function parsePipelineDeadlineFact(
  value: unknown,
  stageCaps: ReadonlyArray<number | null>,
): PipelineDeadlineFact | null {
  if (!isRecord(value)) return null;
  const source = value['source'];
  if (source !== 'graph' && source !== 'stage') return null;
  const deadlineNativeMs = safePositive(value['deadlineNativeMs']);
  const atNativeMs = safeCount(value['atNativeMs']);
  if (deadlineNativeMs === null || atNativeMs === null) return null;
  if (atNativeMs < deadlineNativeMs) return null;
  const rawIndices = value['stageIndices'];
  if (!Array.isArray(rawIndices)) return null;
  const stageIndices: number[] = [];
  for (const raw of rawIndices) {
    const index = safeCount(raw);
    if (index === null || index >= stageCaps.length) return null;
    if (
      stageIndices.length > 0 &&
      index <= stageIndices[stageIndices.length - 1]!
    ) {
      return null;
    }
    stageIndices.push(index);
  }
  if (source === 'graph') {
    if (stageIndices.length !== 0) return null;
  } else {
    // Only an immutable explicit cap can own a local timeout. Named indices must
    // match their own cap exactly; the complete tie set is never reconstructed
    // from lagged host exit observations.
    if (stageIndices.length === 0) return null;
    for (const index of stageIndices) {
      if (stageCaps[index] !== deadlineNativeMs) return null;
    }
  }
  return Object.freeze({
    source,
    stageIndices: Object.freeze(stageIndices),
    deadlineNativeMs,
    atNativeMs,
  });
}

export function samePipelineDeadlineFact(
  left: PipelineDeadlineFact,
  right: PipelineDeadlineFact,
): boolean {
  return (
    left.source === right.source &&
    left.deadlineNativeMs === right.deadlineNativeMs &&
    left.atNativeMs === right.atNativeMs &&
    left.stageIndices.length === right.stageIndices.length &&
    left.stageIndices.every(
      (value, index) => value === right.stageIndices[index],
    )
  );
}

export interface PipelineDeadlineAckExpectation {
  readonly operationId: string;
  readonly requestedNativeMs: number;
  readonly stageCount: number;
  /** Immutable stage caps from the launch config, when known. */
  readonly stageCaps?: ReadonlyArray<number | null>;
}

/**
 * Validate a version-1 pipeline extension acknowledgement. Acceptance echoes
 * the requested graph bound and reports the unchanged effective boundary plus
 * its limiting stage set; refusal keeps the current graph bound. Any supplied
 * effective pair is validated even on refusal; a refusal without one is an
 * unknown-operation answer.
 */
export function validatePipelineDeadlineAck(
  response: Record<string, unknown>,
  expected: PipelineDeadlineAckExpectation,
): { ok: true; value: DeadlineOutcome } | { ok: false; error: OperationError } {
  const fail = (text: string) => ({
    ok: false as const,
    error: pipelineProtocolError('PROTOCOL_VIOLATION', text),
  });
  if (response['operationId'] !== expected.operationId) {
    return fail('deadline acknowledgement names another operation');
  }
  const accepted = response['accepted'];
  if (typeof accepted !== 'boolean') {
    return fail('deadline acknowledgement has no boolean decision');
  }
  const nativeDeadlineMs = safePositive(response['nativeDeadlineMs']);
  if (nativeDeadlineMs === null) {
    return fail('deadline acknowledgement has no exact native deadline');
  }
  const stageCaps = expected.stageCaps;
  if (stageCaps !== undefined && stageCaps.length !== expected.stageCount) {
    return fail('the stage cap matrix disagrees with the stage count');
  }
  const validateEffective = (
    rawEffective: unknown,
    rawIndices: unknown,
  ):
    | { ok: true; effective: number; indices: number[] }
    | { ok: false; error: OperationError } => {
    const effective = safePositive(rawEffective);
    if (effective === null || !Array.isArray(rawIndices)) {
      return fail('deadline acknowledgement has an invalid effective boundary');
    }
    if (effective > nativeDeadlineMs) {
      return fail('the effective deadline exceeds the graph deadline');
    }
    const indices: number[] = [];
    for (const raw of rawIndices) {
      const index = safeCount(raw);
      if (index === null || index >= expected.stageCount) {
        return fail('a limiting stage index is out of range');
      }
      if (indices.length > 0 && index <= indices[indices.length - 1]!) {
        return fail('limiting stage indices are not sorted unique');
      }
      if (stageCaps !== undefined && stageCaps[index] !== effective) {
        return fail('a limiting stage has no matching immutable deadline cap');
      }
      indices.push(index);
    }
    if ((effective === nativeDeadlineMs) !== (indices.length === 0)) {
      return fail('the effective deadline and limiting stage set disagree');
    }
    return { ok: true, effective, indices };
  };
  if (!accepted) {
    const hasEffective = response['effectiveDeadlineNativeMs'] !== undefined;
    const hasLimiting = response['limitingStageIndices'] !== undefined;
    if (hasEffective || hasLimiting) {
      if (!hasEffective || !hasLimiting) {
        return fail(
          'deadline acknowledgement has an incomplete effective pair',
        );
      }
      const pair = validateEffective(
        response['effectiveDeadlineNativeMs'],
        response['limitingStageIndices'],
      );
      if (!pair.ok) return pair;
    }
    return { ok: true, value: { accepted: false, nativeDeadlineMs } };
  }
  if (nativeDeadlineMs !== expected.requestedNativeMs) {
    return fail('deadline acknowledgement changed the requested bound');
  }
  const pair = validateEffective(
    response['effectiveDeadlineNativeMs'],
    response['limitingStageIndices'],
  );
  if (!pair.ok) return pair;
  return {
    ok: true,
    value: {
      accepted: true,
      nativeDeadlineMs,
      effectiveDeadlineNativeMs: pair.effective,
      limitingStageIndices: Object.freeze(pair.indices),
    },
  };
}

/**
 * The existing `exit` frame is delivered only after every launched stage has an
 * exit fact. It names the final stage's actual exit; it is never synthesized.
 */
export function validatePipelineFinalExit(
  message: Record<string, unknown>,
  stageCount: number,
  launched: ReadonlySet<number>,
  exits: ReadonlyMap<number, PipelineStageExitFact>,
):
  | {
      ok: true;
      value: {
        exitCode: number | null;
        signal: string | null;
        atNativeMs: number;
        certainty: 'proved' | 'uncertain';
      };
    }
  | { ok: false; error: OperationError } {
  const fail = (text: string) => ({
    ok: false as const,
    error: pipelineProtocolError('PROTOCOL_VIOLATION', text),
  });
  if (message['stagesComplete'] !== true) {
    return fail('graph exit arrived before every stage was observed');
  }
  const finalStage = stageCount - 1;
  if (!launched.has(finalStage)) {
    return fail('graph exit names an unlaunched final stage');
  }
  for (const index of launched) {
    if (!exits.has(index)) {
      return fail(`graph exit arrived before stage ${index} exited`);
    }
  }
  const exitCode = message['exitCode'];
  if (
    exitCode !== null &&
    (typeof exitCode !== 'number' || !Number.isSafeInteger(exitCode))
  ) {
    return fail('graph exit has an invalid exit code');
  }
  const signal = message['signal'];
  if (signal !== null && typeof signal !== 'string') {
    return fail('graph exit has an invalid signal');
  }
  const atNativeMs = safeCount(message['atNativeMs']);
  if (atNativeMs === null) return fail('graph exit has no native timestamp');
  const final = exits.get(finalStage);
  if (final === undefined) {
    return fail('graph exit has no final stage fact');
  }
  if (
    final.exitCode !== exitCode ||
    final.signal !== signal ||
    final.atNativeMs !== atNativeMs
  ) {
    return fail('graph exit disagrees with the final stage exit fact');
  }
  // The graph fact carries the final stage's own certainty; never upgrade.
  return {
    ok: true,
    value: {
      exitCode: final.exitCode,
      signal: final.signal,
      atNativeMs: final.atNativeMs,
      certainty: final.certainty,
    },
  };
}

/** A stage owns exactly one stderr reader and at most one stdout reader. */
export function exposedReaderNumbers(
  stages: readonly PipelineStageStreamIds[],
  stdin: number | null,
): {
  readonly stdout: number;
  readonly stderr: readonly number[];
  readonly stdin: number | null;
} {
  return {
    stdin,
    stdout: stages[stages.length - 1]?.stdout ?? 0,
    stderr: stages.map((stage) => stage.stderr),
  };
}
