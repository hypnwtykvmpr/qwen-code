/** @license SPDX-License-Identifier: Apache-2.0 */
import type { ExactU64, OperationError, OperationId } from './types.js';

interface ConsumerFactIdentity {
  readonly operationId: OperationId;
  readonly atNativeMs: number;
}

export interface PipelineProducerEof extends ConsumerFactIdentity {
  readonly kind: 'producer-eof';
  readonly edgeIndex: number;
  readonly readPrefix: ExactU64;
  readonly retainedBytes: ExactU64;
}

export interface PipelineConsumerClosure extends ConsumerFactIdentity {
  readonly kind: 'consumer-closure';
  readonly edgeIndex: number;
  readonly closure: 'write-refused' | 'disconnect';
  readonly readPrefix: ExactU64;
  readonly writtenPrefix: ExactU64;
}

export interface PipelineRelaySettlement extends ConsumerFactIdentity {
  readonly kind: 'relay-settlement';
  readonly edgeIndex: number;
  readonly state: 'settled' | 'failed';
  readonly readPrefix: ExactU64;
  readonly writtenPrefix: ExactU64;
  /** Final settlement follows actual storage release; retained storage emits no final fact. */
  readonly retainedBytes: 0;
  /** Exact disjoint ranges within [writtenPrefix, readPrefix). */
  readonly discarded: ReadonlyArray<{
    readonly from: ExactU64;
    readonly to: ExactU64;
  }>;
  readonly error: OperationError | null;
}

export interface PipelineRetirementTarget {
  readonly stageIndex: number;
  readonly root: 'live' | 'exited';
}

export interface PipelineRetirementDecision extends ConsumerFactIdentity {
  readonly kind: 'retirement';
  readonly sequence: number;
  readonly cutConsumerStageIndex: number;
  readonly edgeIndex: number;
  readonly reason: 'consumer-success';
  readonly affectedPrefix: readonly number[];
  readonly targets: readonly PipelineRetirementTarget[];
  readonly consumerExit: {
    readonly exitCode: 0;
    readonly atNativeMs: number;
    readonly certainty: 'proved';
  };
}

export interface PipelineRetirementStop extends ConsumerFactIdentity {
  readonly kind: 'retirement-stop';
  readonly decisionSequence: number;
  readonly stageIndex: number;
  readonly scope: 'stage-job';
  readonly method: 'terminate-job';
  readonly revision: ExactU64;
  readonly status: 'requested' | 'refused' | 'failed' | 'completed';
  readonly error: OperationError | null;
}

export type PipelineConsumerFact =
  | PipelineProducerEof
  | PipelineConsumerClosure
  | PipelineRelaySettlement
  | PipelineRetirementDecision
  | PipelineRetirementStop;

/** Bounded authoritative replay; only the latest stop revision per target is retained. */
export interface PipelineConsumerSnapshot {
  readonly producerEofs: readonly PipelineProducerEof[];
  readonly closures: readonly PipelineConsumerClosure[];
  readonly retirements: readonly PipelineRetirementDecision[];
  readonly stops: readonly PipelineRetirementStop[];
  readonly settlements: readonly PipelineRelaySettlement[];
}
