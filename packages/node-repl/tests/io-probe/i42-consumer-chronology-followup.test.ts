import { expect, it } from 'vitest';
import {
  PipelineConsumerLedger,
  parsePipelineConsumerSnapshot,
} from '../../src/io/native-pipeline-consumer-protocol.js';

const context = { operationId: 'op', stageCount: 3 };
const empty = () => ({
  producerEofs: [],
  closures: [],
  settlements: [],
  retirements: [],
  stops: [],
});
const closure = (edgeIndex: number) => ({
  kind: 'consumer-closure',
  operationId: 'op',
  atNativeMs: 5,
  edgeIndex,
  closure: 'write-refused',
  readPrefix: 5,
  writtenPrefix: 4,
});
const eof = (edgeIndex: number, readPrefix: number) => ({
  kind: 'producer-eof',
  operationId: 'op',
  atNativeMs: 10,
  edgeIndex,
  readPrefix,
  retainedBytes: 0,
});

it('rejects a later cut whose decision timestamp goes backward', () => {
  const first = {
    kind: 'retirement',
    operationId: 'op',
    atNativeMs: 20,
    sequence: 1,
    cutConsumerStageIndex: 1,
    edgeIndex: 0,
    reason: 'consumer-success',
    affectedPrefix: [0],
    targets: [{ stageIndex: 0, root: 'live' }],
    consumerExit: { exitCode: 0, atNativeMs: 9, certainty: 'proved' },
  };
  const second = {
    ...first,
    atNativeMs: 10,
    sequence: 2,
    cutConsumerStageIndex: 2,
    edgeIndex: 1,
    affectedPrefix: [0, 1],
    targets: [{ stageIndex: 1, root: 'exited' }],
    consumerExit: { exitCode: 0, atNativeMs: 8, certainty: 'proved' },
  };
  const ledger = new PipelineConsumerLedger(context);
  for (const fact of [closure(0), closure(1), first])
    expect(ledger.accept(fact).ok).toBe(true);
  const before = ledger.snapshot();
  const accepted = ledger.accept(second);
  const replay = parsePipelineConsumerSnapshot(
    {
      ...empty(),
      closures: [closure(0), closure(1)],
      retirements: [first, second],
    },
    context,
  );
  process.stdout.write(
    JSON.stringify({
      probe: 'cumulative-decision-time',
      liveAccepted: accepted.ok,
      snapshotAccepted: replay.ok,
      retainedTimes: ledger
        .snapshot()
        .retirements.map((fact) => fact.atNativeMs),
    }) + '\n',
  );
  expect(accepted.ok).toBe(false);
  expect(replay.ok).toBe(false);
  expect(ledger.snapshot()).toEqual(before);
});

it('rejects a late retained-state replay conflict without committing earlier candidates', () => {
  const ledger = new PipelineConsumerLedger(context);
  expect(ledger.accept(eof(1, 5)).ok).toBe(true);
  const before = ledger.snapshot();
  const incoming = { ...empty(), producerEofs: [eof(0, 7), eof(1, 6)] };
  expect(parsePipelineConsumerSnapshot(incoming, context).ok).toBe(true);
  const replay = ledger.replay(incoming);
  process.stdout.write(
    JSON.stringify({
      probe: 'late-retained-conflict',
      accepted: replay.ok,
      retainedEdges: ledger
        .snapshot()
        .producerEofs.map((fact) => fact.edgeIndex),
    }) + '\n',
  );
  expect(replay.ok).toBe(false);
  expect(ledger.snapshot()).toEqual(before);
});
