/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Pure planning and structural validation for a linear byte pipeline.
 *
 * The planner validates shape and count, refuses a terminal stage or a
 * stage-level stdin, resolves inherited cwd/environment semantics through the
 * canonical `normalizeSpawn` and snapshot every output destination through
 * `normalizeCapturedOutput` (tee paths resolve against the stage's own captured
 * cwd), aggregates the exact managed-resource demand and publishes one
 * stable stage identity per stage. It never resolves an executable, opens a
 * file, allocates a stream, admits anything or spawns.
 *
 * A plan is composable, not executable: root/backend resolve each
 * `PipelineExecutableRequirement`, reserve `demand` once, allocate stream
 * numbers, wire stage `stdin`/`stdout` as declared, apply the two capture
 * policies, then launch in index order and report `StageStatus.index`
 * unchanged. Nothing here is a second execution path.
 */

import type { CapturePolicy } from './output/policy.js';
import { normalizeCapturedOutput, normalizeSpawn } from './operations.js';
import type { NormalizedSpawn, OperationResult } from './operations.js';
import type { TeeSpec } from './output/tee.js';
import type {
  EnvPatch,
  IoSpec,
  Lifetime,
  LimitSet,
  OperationError,
  OutputSpec,
  Owner,
  RequestId,
} from './types.js';

export type PipelinePlanSpec = Extract<IoSpec, { kind: 'pipeline' }>;
export type PipelineStdin = 'closed' | 'pipe' | { readonly file: string };

export interface PipelinePlanInput {
  readonly owner: Owner;
  readonly requestId: RequestId;
  readonly configVersion: number;
  /** Captured session working directory; a relative stage cwd resolves here. */
  readonly captureCwd: string;
  /**
   * Captured session environment baseline, already filtered to string values
   * (the broker passes the same filtered baseline a spawn receives). This
   * planner never rereads process.env.
   */
  readonly captureEnv?: Readonly<Record<string, string>>;
  readonly spec: PipelinePlanSpec;
  readonly limits: LimitSet;
  /** True only when the host supplied a real cell-completion signal. */
  readonly cellBinding?: boolean;
  /** Injectable for portable host tests; defaults to process.platform. */
  readonly platform?: NodeJS.Platform;
}

/**
 * One stage. `index` is the public identity: it is the value the host reports
 * as `StageStatus.index` and the order the native chain must launch in.
 */
export interface PipelineStagePlan {
  readonly index: number;
  readonly program: string;
  readonly argv: readonly string[];
  readonly cwd: string;
  readonly env: Readonly<Record<string, string>>;
  readonly stdin: PipelineStdin;
  /** true only for the last stage: previous stdout is the linear edge. */
  readonly stdoutExposed: boolean;
  readonly stdout: OutputSpec;
  readonly stderr: OutputSpec;
  readonly stdoutPolicy: CapturePolicy;
  readonly stderrPolicy: CapturePolicy;
  readonly deadlineMs: number;
  /**
   * The caller's explicit stage deadline, or null when the stage inherits the
   * graph deadline. An explicit value equal to the graph deadline is preserved
   * as that value, not collapsed into inheritance.
   */
  readonly localDeadlineMs: number | null;
  readonly lifetime: Lifetime;
}

/**
 * Exact managed-resource demand. `streams` counts stdout and stderr for every
 * stage plus every stdin that is a managed pipe: the linear edges and, when
 * declared, the graph-level stdin.
 */
export interface PipelineResourceDemand {
  readonly processes: number;
  readonly streams: number;
  readonly ptys: 0;
  /** Linear edges between stages: `stages.length - 1`. */
  readonly edges: number;
  /** Graph-level stdin files the native launch must open. */
  readonly inputFiles: number;
}

/** A stage executable the host must resolve before launch; never resolved here. */
export interface PipelineExecutableRequirement {
  readonly stageIndex: number;
  readonly program: string;
  readonly cwd: string;
  readonly env: Readonly<Record<string, string>>;
  readonly argv: readonly string[];
}

export interface PipelinePlan {
  readonly owner: Owner;
  readonly requestId: RequestId;
  readonly configVersion: number;
  readonly stages: readonly PipelineStagePlan[];
  /** Canonical graph-level stdin, with any relative path resolved. */
  readonly stdin: PipelineStdin;
  readonly completion: 'strict' | 'consumer';
  readonly deadlineMs: number;
  readonly lifetime: Lifetime;
  readonly demand: PipelineResourceDemand;
  readonly executables: readonly PipelineExecutableRequirement[];
}

const PIPELINE_KEYS: ReadonlySet<string> = new Set([
  'kind',
  'stages',
  'stdin',
  'completion',
  'deadlineMs',
  'lifetime',
  'output',
]);
const STAGE_KEYS: ReadonlySet<string> = new Set([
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
]);
const STAGE_OUTPUT_KEYS: ReadonlySet<string> = new Set([
  'captureStderr',
  'teeStderr',
]);
const TEE_SINK_KEYS: ReadonlySet<string> = new Set([
  'sink',
  'path',
  'overwrite',
]);
/** Intermediate stdout is the linear edge, not retained operation output. */
const EDGE_OUTPUT: OutputSpec = Object.freeze({ capture: 'discard' });

function invalid(
  message: string,
  dimension: string,
  code: OperationError['code'] = 'ARGUMENT_INVALID',
): OperationResult<never> {
  return {
    ok: false,
    error: { code, phase: 'admission', message, retryable: false, dimension },
  };
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function unknownKeys(
  value: Record<string, unknown>,
  allowed: ReadonlySet<string>,
): string[] {
  return Object.keys(value).filter((key) => !allowed.has(key));
}

function finitePositive(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value > 0;
}

/**
 * Validate the stage-level `output` shape. Only `captureStderr` and
 * `teeStderr` are declared; anything else would be silently ignored by a
 * launch, so it is refused. Paths stay unresolved here: they can only be
 * resolved once the stage's captured cwd is known.
 */
function stageStderr(value: unknown): OperationResult<OutputSpec> {
  if (value === undefined) {
    return { ok: true, value: { capture: 'auto' } };
  }
  if (!isRecord(value)) {
    return invalid('a stage output must be an object', 'output');
  }
  const extra = unknownKeys(value, STAGE_OUTPUT_KEYS);
  if (extra.length > 0) {
    return invalid(
      `a stage output only declares stderr capture and tee (unexpected ${extra[0]})`,
      'output',
    );
  }
  const capture = value['captureStderr'];
  if (
    capture !== undefined &&
    capture !== 'preview' &&
    capture !== 'artifact'
  ) {
    return invalid(
      'stage captureStderr must be "preview" or "artifact"',
      'output.captureStderr',
    );
  }
  const tee = value['teeStderr'];
  const sinks: TeeSpec[] = [];
  if (tee !== undefined) {
    if (!Array.isArray(tee)) {
      return invalid('stage teeStderr must be an array', 'output.teeStderr');
    }
    for (const entry of tee) {
      if (!isRecord(entry)) {
        return invalid(
          'a stage tee sink must be an object',
          'output.teeStderr',
        );
      }
      const sinkExtra = unknownKeys(entry, TEE_SINK_KEYS);
      if (sinkExtra.length > 0) {
        return invalid(
          `a stage tee sink does not accept ${sinkExtra[0]}`,
          'output.teeStderr',
        );
      }
      if (entry['sink'] !== 'file') {
        return invalid(
          'a stage tee sink must be a file destination',
          'output.teeStderr',
        );
      }
      if (typeof entry['path'] !== 'string' || entry['path'].length === 0) {
        return invalid(
          'a stage tee sink needs a non-empty path',
          'output.teeStderr',
        );
      }
      const overwrite = entry['overwrite'];
      if (overwrite !== undefined && typeof overwrite !== 'boolean') {
        return invalid(
          'a stage tee overwrite must be boolean',
          'output.teeStderr',
        );
      }
      sinks.push({
        sink: 'file',
        path: entry['path'],
        ...(overwrite === undefined ? {} : { overwrite }),
      });
    }
  }
  return {
    ok: true,
    value: {
      capture: capture ?? 'auto',
      ...(sinks.length === 0 ? {} : { tee: sinks }),
    },
  };
}

/**
 * Plan a linear byte pipeline without any effect. Every refusal is
 * `ARGUMENT_INVALID` except the terminal/backend capability refusals the
 * canonical normalizer already owns.
 */
export function planLinearPipeline(
  input: PipelinePlanInput,
): OperationResult<PipelinePlan> {
  const spec = input.spec;
  if (!isRecord(spec)) {
    return invalid('a pipeline specification must be an object', 'kind');
  }
  if (spec.kind !== 'pipeline') {
    return invalid('the specification is not a pipeline', 'kind');
  }
  const extra = unknownKeys(spec, PIPELINE_KEYS);
  if (extra.length > 0) {
    return invalid(
      `a pipeline specification does not accept ${extra[0]}`,
      'spec',
    );
  }
  const stages = spec.stages;
  if (!Array.isArray(stages)) {
    return invalid('pipeline stages must be an array', 'stages');
  }
  const maximum = input.limits.processes.pipelineStages;
  if (stages.length < 1 || stages.length > maximum) {
    return invalid(
      `a pipeline needs between 1 and ${maximum} stages`,
      'processes.pipelineStages',
    );
  }
  const completion = spec.completion;
  if (completion !== 'strict' && completion !== 'consumer') {
    return invalid('completion must be "strict" or "consumer"', 'completion');
  }
  if (spec.stdin === undefined) {
    return invalid('the graph-level stdin is required', 'stdin');
  }
  const graphLifetime = spec.lifetime ?? 'session';
  if (graphLifetime !== 'session' && graphLifetime !== 'cell') {
    return invalid('lifetime must be "session" or "cell"', 'lifetime');
  }
  if (graphLifetime === 'cell' && input.cellBinding !== true) {
    return {
      ok: false,
      error: {
        code: 'CAPABILITY_UNAVAILABLE',
        phase: 'launch',
        message: 'cell lifetime requires a real originating cell binding',
        retryable: false,
        certainty: 'proved',
        nextStep: 'Use lifetime "session".',
      },
    };
  }
  if (spec.deadlineMs !== undefined && !finitePositive(spec.deadlineMs)) {
    return invalid(
      'deadlineMs must be a positive exact millisecond count',
      'operations.deadlineDefaultMs',
    );
  }
  const graphDeadlineMs =
    spec.deadlineMs ?? input.limits.operations.deadlineDefaultMs;
  const graphOutput: OutputSpec = spec.output ?? {};
  const owner: Owner = Object.freeze({ ...input.owner });

  const planned: PipelineStagePlan[] = [];
  for (let index = 0; index < stages.length; index += 1) {
    const stage: unknown = stages[index];
    if (!isRecord(stage)) {
      return invalid(`stage ${index} must be an object`, 'stages');
    }
    const stageExtra = unknownKeys(stage, STAGE_KEYS);
    if (stageExtra.length > 0) {
      return invalid(
        `stage ${index} does not accept ${stageExtra[0]}`,
        'stages',
      );
    }
    if (Object.prototype.hasOwnProperty.call(stage, 'stdin')) {
      return invalid(
        `stage ${index} must not declare stdin; only the graph-level stdin routes input`,
        'stages',
      );
    }
    if (stage['mode'] !== undefined && stage['mode'] !== 'bytes') {
      return invalid(`stage ${index} must run in byte mode`, 'stages');
    }
    const stageLifetime = stage['lifetime'] ?? graphLifetime;
    if (stageLifetime !== graphLifetime) {
      return invalid(`stage ${index} shares the pipeline lifetime`, 'lifetime');
    }
    const rawStageDeadline = stage['deadlineMs'];
    const inheritsDeadline =
      rawStageDeadline === undefined || rawStageDeadline === null;
    const stageDeadlineMs = inheritsDeadline
      ? graphDeadlineMs
      : rawStageDeadline;
    if (
      typeof stageDeadlineMs !== 'number' ||
      !finitePositive(stageDeadlineMs) ||
      stageDeadlineMs > graphDeadlineMs
    ) {
      return invalid(
        `stage ${index} deadline must be a positive count within the pipeline deadline`,
        'deadlineMs',
      );
    }
    const localDeadlineMs = inheritsDeadline ? null : stageDeadlineMs;
    const stderrShape = stageStderr(stage['output']);
    if (!stderrShape.ok) return stderrShape;

    const stdoutExposed = index === stages.length - 1;
    const stdin = index === 0 ? spec.stdin : 'pipe';
    const spawnInput = {
      kind: 'spawn' as const,
      program: stage['program'] as string,
      ...(stage['args'] === undefined
        ? {}
        : { args: stage['args'] as string[] }),
      ...(stage['cwd'] === undefined ? {} : { cwd: stage['cwd'] as string }),
      ...(stage['env'] === undefined ? {} : { env: stage['env'] as EnvPatch }),
      ...(stage['terminal'] === undefined
        ? {}
        : { terminal: stage['terminal'] as { cols: number; rows: number } }),
      stdin,
      mode: 'bytes' as const,
      deadlineMs: stageDeadlineMs,
      lifetime: graphLifetime,
    };
    const normalization = {
      owner: input.owner,
      requestId: input.requestId,
      configVersion: input.configVersion,
      captureCwd: input.captureCwd,
      ...(input.captureEnv === undefined
        ? {}
        : { captureEnv: input.captureEnv }),
      limits: input.limits,
      ...(input.cellBinding === undefined
        ? {}
        : { cellBinding: input.cellBinding }),
      ...(input.platform === undefined ? {} : { platform: input.platform }),
    };
    // First pass: canonical cwd, environment, argv, stdin and deadline. Tee
    // paths cannot be resolved before the captured stage cwd is known.
    const shaped: OperationResult<NormalizedSpawn> = normalizeSpawn({
      ...normalization,
      spec: { ...spawnInput, output: EDGE_OUTPUT },
    });
    if (!shaped.ok) return shaped;

    const stderr = normalizeCapturedOutput(
      stderrShape.value,
      input.limits,
      shaped.value.cwd,
    );
    if (!stderr.ok) return stderr;
    const stdout = stdoutExposed ? graphOutput : EDGE_OUTPUT;

    // Second pass: the authoritative stdout/output policy for the resolved
    // spec. Same inputs, so the canonical cwd/environment/argv are identical.
    const normalized: OperationResult<NormalizedSpawn> = normalizeSpawn({
      ...normalization,
      spec: { ...spawnInput, output: stdout },
    });
    if (!normalized.ok) return normalized;

    planned.push(
      Object.freeze({
        index,
        program: normalized.value.program,
        argv: normalized.value.argv,
        cwd: normalized.value.cwd,
        env: normalized.value.env,
        stdin: normalized.value.stdin,
        stdoutExposed,
        stdout: normalized.value.output,
        stderr: stderr.value.output,
        stdoutPolicy: normalized.value.capturePolicy,
        stderrPolicy: stderr.value.policy,
        deadlineMs: normalized.value.deadlineMs,
        localDeadlineMs,
        lifetime: normalized.value.lifetime,
      }),
    );
  }

  const first = planned[0];
  const graphStdin: PipelineStdin =
    typeof first.stdin === 'object'
      ? Object.freeze({ file: first.stdin.file })
      : first.stdin;
  const stdinStreams = planned.length - 1 + (graphStdin === 'pipe' ? 1 : 0);
  const demand: PipelineResourceDemand = Object.freeze({
    processes: planned.length,
    streams: planned.length * 2 + stdinStreams,
    ptys: 0,
    edges: planned.length - 1,
    inputFiles: typeof graphStdin === 'object' ? 1 : 0,
  });
  const executables: readonly PipelineExecutableRequirement[] = Object.freeze(
    planned.map((stage) =>
      Object.freeze({
        stageIndex: stage.index,
        program: stage.program,
        cwd: stage.cwd,
        env: stage.env,
        argv: stage.argv,
      }),
    ),
  );

  return {
    ok: true,
    value: Object.freeze({
      owner,
      requestId: input.requestId,
      configVersion: input.configVersion,
      stages: Object.freeze(planned),
      stdin: graphStdin,
      completion,
      deadlineMs: graphDeadlineMs,
      lifetime: graphLifetime,
      demand,
      executables,
    }),
  };
}
