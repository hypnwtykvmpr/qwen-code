/** @license SPDX-License-Identifier: Apache-2.0 */
import type { BatchObservation } from './output-contract.js';
import type { PipelineConsumerFact } from './pipeline-consumer-contract.js';
import type {
  ProcessExitFact,
  ProducerEndFact,
  OutputCallbackResult,
  ReadableBounds,
  SpawnInput,
} from './process-contract.js';
import type {
  ExactU64,
  LimitSet,
  OutputSpec,
  Owner,
  StreamRef,
} from './types.js';

/** Resolved direct-execution stages. Batch and terminal adapters are separate. */
export interface PipelineStageLaunch {
  readonly index: number;
  readonly program: string;
  readonly argv: readonly string[];
  readonly cwd: string;
  readonly env: Readonly<Record<string, string>>;
  readonly stderr: Readonly<OutputSpec>;
  /** Fixed explicit cap anchored at admission; null inherits the current graph deadline. */
  readonly deadlineNativeMs: number | null;
}
export interface PipelineLaunchConfig {
  readonly owner: Readonly<Owner>;
  readonly configVersion: number;
  readonly stages: readonly PipelineStageLaunch[];
  readonly stdin: 'closed' | 'pipe' | { readonly file: string };
  readonly output: Readonly<OutputSpec>;
  readonly limits: Readonly<LimitSet>;
  /** Missing remains legacy strict; only negotiated consumer mode adds wire fields. */
  readonly completion?: 'strict' | 'consumer';
}
/** Numbers reserved for accounting; internal edge numbers are not public handles. */
export interface PipelineStageStreamIds {
  readonly index: number;
  readonly stdin: number | null;
  readonly stdout: number;
  readonly stderr: number;
}
export interface PipelineStreamAllocation {
  readonly workerIncarnation: string;
  readonly reservationId: number;
  readonly stages: readonly PipelineStageStreamIds[];
  readonly exposed: {
    readonly stdin: StreamRef | null;
    readonly stdout: StreamRef;
    readonly stderr: ReadonlyArray<{
      readonly stageIndex: number;
      readonly stream: StreamRef;
    }>;
  };
  readonly outputCredit: {
    readonly stdout: ReadableBounds;
    readonly stderr: ReadonlyArray<
      ReadableBounds & {
        readonly stageIndex: number;
      }
    >;
  };
}
export interface PipelineStageExitFact extends ProcessExitFact {
  readonly stageIndex: number;
  /** The worker requested this stage's termination; never inferred from exit code. */
  readonly terminated: boolean;
  /** Required on the version-1 stage-deadline wire; absent only for legacy graphs. */
  readonly timedOut?: boolean;
}
export interface PipelineDeadlineFact {
  readonly source: 'graph' | 'stage';
  /** Empty for graph deadlines; otherwise the sorted complete earliest tied set. */
  readonly stageIndices: readonly number[];
  readonly deadlineNativeMs: number;
  readonly atNativeMs: number;
}
export interface PipelineStageLaunchFact {
  readonly stageIndex: number;
  readonly state: 'launched' | 'failed' | 'not-launched';
  readonly error: import('./types.js').OperationError | null;
}
export interface PipelineSpawnInput
  extends Pick<
    SpawnInput,
    | 'claim'
    | 'input'
    | 'deadlineNativeMs'
    | 'onInputProgress'
    | 'onCleanup'
    | 'onFailure'
  > {
  readonly config: PipelineLaunchConfig;
  readonly streams: PipelineStreamAllocation;
  readonly onOutput: (
    streamNumber: number,
    batch: {
      readonly offset: ExactU64;
      readonly bytes: Uint8Array;
      readonly observation: BatchObservation | null;
    },
  ) => Promise<OutputCallbackResult>;
  readonly onProducerEnd: (streamNumber: number, end: ProducerEndFact) => void;
  readonly onStageExit: (fact: PipelineStageExitFact) => void;
  readonly onStageLaunch?: (fact: PipelineStageLaunchFact) => void;
  readonly onDeadline: (fact: PipelineDeadlineFact) => void;
  /** Required by consumer callers; strict paths produce no consumer facts. */
  readonly onConsumerFact?: (fact: PipelineConsumerFact) => void;
  /** The control source can no longer report consumer retirement stops. */
  readonly onConsumerControlLost?: (
    reason: import('./types.js').OperationError,
  ) => void;
  /** The final stage's actual exit fact, delivered after every stage has exited.
   * Other stage failures remain independently visible; no synthesized graph code. */
  readonly onExit: (fact: ProcessExitFact) => void;
}
