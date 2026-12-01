/** @license SPDX-License-Identifier: Apache-2.0 */
import type {
  PipelineConsumerSnapshot,
  PipelineRetirementDecision,
} from './pipeline-consumer-contract.js';
import type { PipelineStageExitFact } from './pipeline-contract.js';
import type { CleanupFacts } from './process-contract.js';
import type { OperationError, StageRetirement } from './types.js';

function targetFor(snapshot: PipelineConsumerSnapshot, stageIndex: number) {
  for (const decision of snapshot.retirements) {
    const target = decision.targets.find(
      (item) => item.stageIndex === stageIndex,
    );
    if (target !== undefined) return { decision, target };
  }
  return null;
}

function zero(fact: PipelineStageExitFact | undefined): boolean {
  return (
    fact !== undefined &&
    fact.certainty === 'proved' &&
    fact.exitCode === 0 &&
    fact.signal === null &&
    !fact.terminated &&
    !fact.timedOut
  );
}

/** Only an already committed live-root target can excuse a subsequent raw exit. */
export function managedPipelineExit(
  snapshot: PipelineConsumerSnapshot,
  fact: PipelineStageExitFact,
): boolean {
  const selected = targetFor(snapshot, fact.stageIndex);
  return (
    selected !== null &&
    selected.target.root === 'live' &&
    fact.certainty === 'proved' &&
    !fact.timedOut &&
    (fact.exitCode !== null || fact.signal !== null) &&
    fact.atNativeMs >= selected.decision.atNativeMs
  );
}

/** Validate an action against facts observed before this callback, never by exit convention. */
export function validatePipelineRetirement(
  decision: PipelineRetirementDecision,
  snapshot: PipelineConsumerSnapshot,
  exits: ReadonlyMap<number, PipelineStageExitFact>,
  fullyLaunched: boolean,
  terminalSelected: boolean,
): OperationError | null {
  const fail = (message: string): OperationError => ({
    code: 'PROTOCOL_VIOLATION',
    phase: 'running',
    message,
    retryable: false,
    certainty: 'uncertain',
  });
  if (!fullyLaunched || terminalSelected)
    return fail(
      'A consumer retirement arrived outside a live, fully launched graph.',
    );
  const consumer = exits.get(decision.cutConsumerStageIndex);
  if (
    !zero(consumer) ||
    consumer?.atNativeMs !== decision.consumerExit.atNativeMs ||
    decision.consumerExit.atNativeMs > decision.atNativeMs
  )
    return fail(
      'A consumer retirement has no matching proved zero consumer exit.',
    );
  const closure = snapshot.closures.find(
    (fact) => fact.edgeIndex === decision.edgeIndex,
  );
  const eof = snapshot.producerEofs.find(
    (fact) => fact.edgeIndex === decision.edgeIndex,
  );
  const settled = snapshot.settlements.find(
    (fact) => fact.edgeIndex === decision.edgeIndex,
  );
  const closed =
    closure !== undefined && closure.atNativeMs <= decision.atNativeMs;
  const flushed =
    eof !== undefined &&
    eof.atNativeMs <= decision.atNativeMs &&
    settled !== undefined &&
    settled.atNativeMs <= decision.atNativeMs &&
    settled.state === 'settled' &&
    settled.error === null &&
    settled.writtenPrefix === settled.readPrefix &&
    settled.retainedBytes === 0 &&
    settled.discarded.length === 0;
  if (!closed && !flushed)
    return fail(
      'A consumer retirement has no qualifying edge closure or fully flushed EOF.',
    );
  for (const target of decision.targets) {
    const prior = exits.get(target.stageIndex);
    if (
      target.root === 'exited'
        ? !zero(prior) || prior!.atNativeMs > decision.atNativeMs
        : prior !== undefined
    )
      return fail(
        'A consumer retirement target disagrees with its observed root state.',
      );
  }
  for (const fact of exits.values()) {
    if (!zero(fact) && !managedPipelineExit(snapshot, fact))
      return fail(
        'A consumer retirement cannot supersede an observed ordinary stage failure.',
      );
  }
  return null;
}

/**
 * Whether every retirement stop the snapshot reports reached a final state.
 * A completed stop never regresses; a requested or missing stop
 * still can, so a snapshot carrying one must never be frozen as terminal.
 */
export function consumerRetirementsFinal(
  snapshot: PipelineConsumerSnapshot,
): boolean {
  for (const decision of snapshot.retirements) {
    for (const target of decision.targets) {
      const stop = snapshot.stops.find(
        (item) =>
          item.decisionSequence === decision.sequence &&
          item.stageIndex === target.stageIndex,
      );
      if (
        stop === undefined ||
        (stop.status !== 'completed' &&
          stop.status !== 'refused' &&
          stop.status !== 'failed')
      )
        return false;
    }
  }
  return true;
}

export function projectStageRetirement(
  snapshot: PipelineConsumerSnapshot,
  stageIndex: number,
  fact: PipelineStageExitFact | undefined,
): StageRetirement | undefined {
  const selected = targetFor(snapshot, stageIndex);
  if (selected === null) return undefined;
  const stop = snapshot.stops.find(
    (item) =>
      item.stageIndex === stageIndex &&
      item.decisionSequence === selected.decision.sequence,
  );
  const rootProved =
    selected.target.root === 'exited'
      ? zero(fact)
      : fact !== undefined && managedPipelineExit(snapshot, fact);
  // Preserve the ordered proof. When the raw exit is observed after the
  // stop, a graph-wide termination flag cannot supply selective proof.
  const status =
    stop === undefined
      ? 'pending'
      : stop.status === 'completed' &&
          rootProved &&
          fact !== undefined &&
          (stop.atNativeMs >= fact.atNativeMs || !fact.terminated)
        ? 'retired'
        : stop.status === 'failed' ||
            stop.status === 'refused' ||
            (fact !== undefined &&
              (!rootProved ||
                (stop.status === 'completed' &&
                  fact.terminated &&
                  stop.atNativeMs < fact.atNativeMs)))
          ? 'unsettled'
          : 'pending';
  return {
    decisionSequence: selected.decision.sequence,
    scope: 'stage-job',
    status,
    stop:
      stop === undefined
        ? null
        : {
            method: stop.method,
            revision: stop.revision,
            status: stop.status,
            error: stop.error === null ? null : structuredClone(stop.error),
            atNativeMs: stop.atNativeMs,
          },
  };
}

export function consumerStageSucceeded(
  snapshot: PipelineConsumerSnapshot,
  stageIndex: number,
  fact: PipelineStageExitFact | undefined,
): boolean {
  const retirement = projectStageRetirement(snapshot, stageIndex, fact);
  return retirement === undefined
    ? zero(fact)
    : retirement.status === 'retired';
}

/** Final storage proof is mandatory even for graphs with no retirement action. */
export function consumerRelaysSettled(
  snapshot: PipelineConsumerSnapshot,
  stageCount: number,
  terminalCleanup?: {
    readonly exits: ReadonlyMap<number, PipelineStageExitFact>;
    readonly cleanup: CleanupFacts;
  },
): boolean {
  return consumerRelayBlocked(snapshot, stageCount, terminalCleanup) === null;
}

/**
 * The first settlement fact that still blocks success, named so a stuck drain
 * is observable. Null means every settlement already holds.
 */
export function consumerRelayBlocked(
  snapshot: PipelineConsumerSnapshot,
  stageCount: number,
  terminalCleanup?: {
    readonly exits: ReadonlyMap<number, PipelineStageExitFact>;
    readonly cleanup: CleanupFacts;
  },
): string | null {
  if (snapshot.settlements.length !== stageCount - 1)
    return `count-${snapshot.settlements.length}-of-${stageCount - 1}`;
  for (const fact of snapshot.settlements) {
    const edge = fact.edgeIndex;
    if (fact.state !== 'settled') return `edge-${edge}-state-${fact.state}`;
    if (fact.error !== null) return `edge-${edge}-error`;
    if (fact.retainedBytes !== 0) return `edge-${edge}-retained`;
    if (fact.discarded.length === 0) {
      if (fact.writtenPrefix !== fact.readPrefix) return `edge-${edge}-prefix`;
      continue;
    }
    const closure = snapshot.closures.find((item) => item.edgeIndex === edge);
    if (
      snapshot.retirements.some(
        (decision) =>
          (edge < decision.cutConsumerStageIndex &&
            decision.atNativeMs <= fact.atNativeMs) ||
          // The cut's own edge can settle before the worker acts on its proof.
          (decision.edgeIndex === edge &&
            decision.consumerExit.atNativeMs <= fact.atNativeMs &&
            closure !== undefined &&
            closure.atNativeMs <= fact.atNativeMs &&
            closure.readPrefix === fact.readPrefix &&
            closure.writtenPrefix === fact.writtenPrefix),
      )
    )
      continue;
    // A naturally completed consumer can leave an exact unwritten suffix even
    // when no stage scope remains to retire. Terminal cleanup already owns that
    // release; do not fabricate an empty retirement action.
    if (
      terminalCleanup === undefined ||
      !terminalCleanup.cleanup.complete ||
      terminalCleanup.cleanup.certainty !== 'proved' ||
      terminalCleanup.cleanup.pending.length !== 0
    )
      return `edge-${edge}-no-decision`;
    if (closure === undefined) return `edge-${edge}-no-closure`;
    if (closure.atNativeMs > fact.atNativeMs)
      return `edge-${edge}-closure-late`;
    const consumer = terminalCleanup.exits.get(edge + 1);
    if (!zero(consumer)) return `edge-${edge}-consumer`;
    if (consumer!.atNativeMs > fact.atNativeMs)
      return `edge-${edge}-consumer-late`;
    for (let stageIndex = 0; stageIndex <= edge; stageIndex += 1) {
      const raw = terminalCleanup.exits.get(stageIndex);
      if (raw === undefined) return `edge-${edge}-stage-${stageIndex}`;
      if (raw.atNativeMs > fact.atNativeMs)
        return `edge-${edge}-stage-${stageIndex}-late`;
      if (!consumerStageSucceeded(snapshot, stageIndex, raw))
        return `edge-${edge}-stage-${stageIndex}`;
    }
  }
  return null;
}
