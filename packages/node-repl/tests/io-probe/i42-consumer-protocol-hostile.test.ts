import { expect, it } from 'vitest';
import {
  PipelineConsumerLedger,
  parsePipelineConsumerSnapshot,
} from '../../src/io/native-pipeline-consumer-protocol.js';
import {
  consumerRelaysSettled,
  consumerStageSucceeded,
} from '../../src/io/pipeline-consumer-policy.js';

const context = { operationId: 'op', stageCount: 2 };
const eof = {
  kind: 'producer-eof',
  operationId: 'op',
  atNativeMs: 10,
  edgeIndex: 0,
  readPrefix: 5,
  retainedBytes: 0,
};
const settlement = {
  kind: 'relay-settlement',
  operationId: 'op',
  atNativeMs: 11,
  edgeIndex: 0,
  state: 'settled',
  readPrefix: 5,
  writtenPrefix: 5,
  retainedBytes: 0,
  discarded: [],
  error: null,
};
const closure = {
  kind: 'consumer-closure',
  operationId: 'op',
  atNativeMs: 11,
  edgeIndex: 0,
  closure: 'write-refused',
  readPrefix: 5,
  writtenPrefix: 4,
};
const decision = {
  kind: 'retirement',
  operationId: 'op',
  atNativeMs: 12,
  sequence: 1,
  cutConsumerStageIndex: 1,
  edgeIndex: 0,
  reason: 'consumer-success',
  affectedPrefix: [0],
  targets: [{ stageIndex: 0, root: 'live' }],
  consumerExit: { exitCode: 0, atNativeMs: 9, certainty: 'proved' },
};
const stop = {
  kind: 'retirement-stop',
  operationId: 'op',
  atNativeMs: 13,
  decisionSequence: 1,
  stageIndex: 0,
  scope: 'stage-job',
  method: 'terminate-job',
  revision: 1,
  status: 'requested',
  error: null,
};
const empty = () => ({
  producerEofs: [],
  closures: [],
  settlements: [],
  retirements: [],
  stops: [],
});
const emit = (probe: string, facts: object) =>
  process.stdout.write(JSON.stringify({ probe, ...facts }) + '\n');

it('replay rejects a changed already retained immutable fact atomically', () => {
  const ledger = new PipelineConsumerLedger(context);
  expect(ledger.accept(eof).ok).toBe(true);
  const before = ledger.snapshot();
  const result = ledger.replay({
    ...empty(),
    producerEofs: [{ ...eof, readPrefix: 6 }],
  });
  emit('replay-immutable', {
    accepted: result.ok,
    retainedPrefix: ledger.snapshot().producerEofs[0]?.readPrefix,
  });
  expect(result.ok).toBe(false);
  expect(ledger.snapshot()).toEqual(before);
});

it('replay cannot regress a retained completed stop to an older requested revision', () => {
  const ledger = new PipelineConsumerLedger(context);
  const first = {
    ...empty(),
    producerEofs: [eof],
    settlements: [settlement],
    retirements: [decision],
    stops: [{ ...stop, revision: 3, status: 'completed', atNativeMs: 15 }],
  };
  expect(ledger.replay(first).ok).toBe(true);
  const result = ledger.replay({ ...first, stops: [stop] });
  emit('replay-stop-regression', {
    accepted: result.ok,
    stop: ledger.snapshot().stops[0],
  });
  expect(ledger.snapshot().stops[0]).toMatchObject({
    revision: 3,
    status: 'completed',
  });
});

it.each([false, true])(
  'EOF and final settlement retain the exact observed read prefix (reverse=%s)',
  (reverse) => {
    const ledger = new PipelineConsumerLedger(context);
    const final = { ...settlement, readPrefix: 4, writtenPrefix: 4 };
    const first = reverse ? final : eof;
    const second = reverse ? eof : final;
    expect(ledger.accept(first).ok).toBe(true);
    const before = ledger.snapshot();
    const result = ledger.accept(second);
    const replay = parsePipelineConsumerSnapshot(
      { ...empty(), producerEofs: [eof], settlements: [final] },
      context,
    );
    emit('cross-kind-prefix', {
      reverse,
      accepted: result.ok,
      replayAccepted: replay.ok,
      brokerRelaySuccess: consumerRelaysSettled(ledger.snapshot(), 2),
    });
    expect(result.ok).toBe(false);
    expect(replay.ok).toBe(false);
    expect(ledger.snapshot()).toEqual(before);
  },
);

it('retirement cannot use a closure that was observed after the decision', () => {
  const ledger = new PipelineConsumerLedger(context);
  expect(ledger.accept({ ...closure, atNativeMs: 20 }).ok).toBe(true);
  const result = ledger.accept(decision);
  emit('decision-chronology', {
    accepted: result.ok,
    decisions: ledger.snapshot().retirements.length,
  });
  expect(result.ok).toBe(false);
});

it('a completed stop cannot predate its retirement decision', () => {
  const ledger = new PipelineConsumerLedger(context);
  for (const fact of [eof, settlement, decision])
    expect(ledger.accept(fact).ok).toBe(true);
  const result = ledger.accept({ ...stop, status: 'completed', atNativeMs: 5 });
  const raw = {
    stageIndex: 0,
    exitCode: 7,
    signal: null,
    atNativeMs: 14,
    certainty: 'proved' as const,
    terminated: true,
  };
  emit('stop-chronology', {
    accepted: result.ok,
    policyStageSucceeded: consumerStageSucceeded(ledger.snapshot(), 0, raw),
  });
  expect(result.ok).toBe(false);
});
