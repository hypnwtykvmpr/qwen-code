/** @license SPDX-License-Identifier: Apache-2.0 */
import { describe, expect, it } from 'vitest';

import {
  PipelineConsumerLedger,
  parsePipelineConsumerFact,
  parsePipelineConsumerSnapshot,
} from './native-pipeline-consumer-protocol.js';

const context = { operationId: 'op', stageCount: 3 };

function ok<T>(
  result: { ok: true; value: T } | { ok: false; error: unknown },
): T {
  expect(result.ok).toBe(true);
  if (result.ok === false) throw result.error;
  return result.value;
}

function failed(
  result: { ok: true; value: unknown } | { ok: false; error: { code: string } },
): { code: string } {
  expect(result.ok).toBe(false);
  if (result.ok) throw new Error('expected a refusal');
  return result.error;
}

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
const errorFact = {
  code: 'NATIVE_ERROR',
  phase: 'read',
  message: 'native failure',
  retryable: false,
  certainty: 'proved',
  nativeCode: 'NATIVE_LAUNCH_FAILED',
};
const snapshot = {
  producerEofs: [eof],
  closures: [],
  settlements: [settlement],
  retirements: [decision],
  stops: [stop],
};
const empty = () => ({
  producerEofs: [],
  closures: [],
  settlements: [],
  retirements: [],
  stops: [],
});

describe('pipeline consumer fact parsing', () => {
  it('accepts a valid fact, copies the input and freezes the result', () => {
    const parsed = ok(parsePipelineConsumerFact(eof, context));
    expect(parsed).toEqual({
      kind: 'producer-eof',
      operationId: 'op',
      atNativeMs: 10,
      edgeIndex: 0,
      readPrefix: 5,
      retainedBytes: 0,
    });
    const mutable = { ...eof, readPrefix: 8 };
    const second = ok(parsePipelineConsumerFact(mutable, context));
    mutable.readPrefix = 99;
    expect(second.kind).toBe('producer-eof');
    if (second.kind === 'producer-eof') expect(second.readPrefix).toBe(8);
    expect(Object.isFrozen(parsed)).toBe(true);
  });

  it('rejects cross-operation, exact-index and count violations', () => {
    for (const fact of [
      { ...eof, operationId: 'other' },
      { ...eof, edgeIndex: 2 },
      { ...eof, readPrefix: -1 },
      { ...eof, readPrefix: 1.5 },
      { ...eof, retainedBytes: 1.5 },
      { ...eof, atNativeMs: 0 },
      { ...closure, writtenPrefix: 6 },
      {
        ...decision,
        stageIndex: 0,
        targets: [{ stageIndex: 1, root: 'live' }],
      },
      { ...decision, edgeIndex: 1 },
      { ...decision, cutConsumerStageIndex: 0 },
      { ...decision, sequence: 0 },
      { ...decision, sequence: 1.5 },
      { ...decision, cutConsumerStageIndex: 1.5 },
      { ...decision, sequence: 3 },
      { ...stop, revision: 1.5 },
      { ...stop, decisionSequence: 3 },
      { ...decision, consumerExit: { ...decision.consumerExit, exitCode: 1 } },
      {
        ...decision,
        consumerExit: { ...decision.consumerExit, certainty: 'uncertain' },
      },
      { ...decision, targets: [] },
      {
        ...decision,
        consumerExit: { ...decision.consumerExit, atNativeMs: 13 },
      },
      { ...decision, targets: [{ stageIndex: 0, root: 'other' }] },
      { ...decision, affectedPrefix: [0, 1] },
      { ...decision, affectedPrefix: [1] },
    ]) {
      expect(parsePipelineConsumerFact(fact, context).ok).toBe(false);
    }
    expect(
      parsePipelineConsumerFact(
        { ...eof, edgeIndex: 0 },
        {
          operationId: 'op',
          stageCount: 1,
        },
      ).ok,
    ).toBe(false);
  });

  it('validates the settlement partition exactly', () => {
    expect(
      ok(
        parsePipelineConsumerFact(
          {
            ...settlement,
            readPrefix: 10,
            writtenPrefix: 4,
            discarded: [
              { from: 4, to: 7 },
              { from: 7, to: 10 },
            ],
          },
          context,
        ),
      ),
    ).toMatchObject({ state: 'settled', retainedBytes: 0, error: null });

    expect(
      ok(
        parsePipelineConsumerFact(
          {
            ...settlement,
            state: 'failed',
            readPrefix: 10,
            writtenPrefix: 4,
            discarded: [{ from: 4, to: 10 }],
            error: errorFact,
          },
          context,
        ),
      ),
    ).toMatchObject({ state: 'failed', retainedBytes: 0 });

    for (const fact of [
      { ...settlement, retainedBytes: 1 },
      { ...settlement, writtenPrefix: 6 },
      {
        ...settlement,
        readPrefix: 10,
        writtenPrefix: 4,
        discarded: [{ from: 4, to: 6 }],
      },
      {
        ...settlement,
        readPrefix: 10,
        writtenPrefix: 4,
        discarded: [
          { from: 4, to: 6 },
          { from: 8, to: 10 },
        ],
      },
      {
        ...settlement,
        readPrefix: 10,
        writtenPrefix: 4,
        discarded: [
          { from: 4, to: 7 },
          { from: 6, to: 10 },
        ],
      },
      {
        ...settlement,
        readPrefix: 10,
        writtenPrefix: 4,
        discarded: [
          { from: 3, to: 6 },
          { from: 6, to: 10 },
        ],
      },
      {
        ...settlement,
        readPrefix: 10,
        writtenPrefix: 4,
        discarded: [
          { from: 6, to: 10 },
          { from: 4, to: 6 },
        ],
      },
      {
        ...settlement,
        readPrefix: 10,
        writtenPrefix: 5,
        discarded: [],
      },
      { ...settlement, error: errorFact },
      { ...settlement, state: 'failed' },
      {
        ...settlement,
        state: 'failed',
        error: { ...errorFact, code: 'NATIVE_LAUNCH_FAILED' },
      },
    ]) {
      expect(parsePipelineConsumerFact(fact, context).ok).toBe(false);
    }
  });

  it('retains the native code in a structured failure error', () => {
    const parsed = ok(
      parsePipelineConsumerFact(
        {
          ...settlement,
          state: 'failed',
          readPrefix: 10,
          writtenPrefix: 10,
          discarded: [],
          error: errorFact,
        },
        context,
      ),
    );
    expect(parsed).toMatchObject({
      error: { code: 'NATIVE_ERROR', nativeCode: 'NATIVE_LAUNCH_FAILED' },
    });
  });

  it('validates stop status and error pairing', () => {
    expect(ok(parsePipelineConsumerFact(stop, context))).toMatchObject({
      status: 'requested',
      error: null,
    });
    expect(
      parsePipelineConsumerFact(
        { ...stop, status: 'failed', error: null },
        context,
      ).ok,
    ).toBe(false);
    expect(
      parsePipelineConsumerFact(
        { ...stop, status: 'requested', error: errorFact },
        context,
      ).ok,
    ).toBe(false);
    expect(
      parsePipelineConsumerFact(
        { ...stop, error: { code: 'NOT_A_CODE' } },
        context,
      ).ok,
    ).toBe(false);
    expect(
      parsePipelineConsumerFact(
        { ...stop, status: 'refused', error: { code: 'NOT_A_CODE' } },
        context,
      ).ok,
    ).toBe(false);
    expect(
      ok(
        parsePipelineConsumerFact(
          { ...stop, status: 'failed', error: errorFact },
          context,
        ),
      ),
    ).toMatchObject({ status: 'failed' });
  });

  it('rejects sparse target, discard and snapshot arrays', () => {
    const sparseTargets = new Array(1);
    const sparseDiscard = new Array(1);
    const sparseSnapshot = {
      ...snapshot,
      producerEofs: new Array(1),
    };
    expect(
      parsePipelineConsumerFact(
        { ...decision, targets: sparseTargets },
        context,
      ).ok,
    ).toBe(false);
    expect(
      parsePipelineConsumerFact(
        {
          ...settlement,
          readPrefix: 10,
          writtenPrefix: 5,
          discarded: sparseDiscard,
        },
        context,
      ).ok,
    ).toBe(false);
    expect(parsePipelineConsumerSnapshot(sparseSnapshot, context).ok).toBe(
      false,
    );
    expect(
      parsePipelineConsumerFact(
        { ...decision, affectedPrefix: new Array(1) },
        context,
      ).ok,
    ).toBe(false);
  });
});

describe('pipeline consumer snapshot and ledger', () => {
  it('replays proof before decisions and is idempotent', () => {
    const ledger = new PipelineConsumerLedger(context);
    expect(ok(ledger.replay(snapshot))).toEqual({ changed: true });
    expect(ok(ledger.replay(snapshot))).toEqual({ changed: false });
    expect(ledger.snapshot().producerEofs).toHaveLength(1);
    expect(ledger.snapshot().retirements).toHaveLength(1);
  });

  it('rejects decision time regression across increasing cuts', () => {
    const first = { ...decision, atNativeMs: 20 };
    const second = {
      ...decision,
      atNativeMs: 10,
      sequence: 2,
      cutConsumerStageIndex: 2,
      edgeIndex: 1,
      affectedPrefix: [0, 1],
      targets: [{ stageIndex: 1, root: 'exited' as const }],
      consumerExit: { ...decision.consumerExit, atNativeMs: 8 },
    };
    const earlyClosure = { ...closure, atNativeMs: 5 };
    const ledger = new PipelineConsumerLedger(context);
    ok(ledger.accept(earlyClosure));
    ok(ledger.accept({ ...earlyClosure, edgeIndex: 1 }));
    ok(ledger.accept(first));
    const before = ledger.snapshot();
    expect(failed(ledger.accept(second)).code).toBe('PROTOCOL_VIOLATION');
    expect(ledger.snapshot()).toEqual(before);
    expect(
      parsePipelineConsumerSnapshot(
        {
          ...empty(),
          closures: [earlyClosure, { ...earlyClosure, edgeIndex: 1 }],
          retirements: [first, second],
        },
        context,
      ).ok,
    ).toBe(false);
  });

  it('replays decisions in sequence order regardless of input order', () => {
    const second = {
      ...decision,
      sequence: 2,
      cutConsumerStageIndex: 2,
      edgeIndex: 1,
      affectedPrefix: [0, 1],
      targets: [{ stageIndex: 1, root: 'live' }],
    };
    const ledger = new PipelineConsumerLedger(context);
    ok(
      ledger.replay({
        producerEofs: [eof],
        closures: [{ ...closure, edgeIndex: 1 }],
        settlements: [settlement],
        retirements: [second, decision],
        stops: [{ ...stop, decisionSequence: 2, stageIndex: 1 }, stop],
      }),
    );
    expect(ledger.snapshot().retirements.map((item) => item.sequence)).toEqual([
      1, 2,
    ]);
  });

  it('accepts a snapshot whose proof arrays arrive before decisions', () => {
    const ledger = new PipelineConsumerLedger(context);
    expect(
      ok(
        ledger.replay({
          producerEofs: [],
          closures: [closure],
          settlements: [],
          retirements: [decision],
          stops: [stop],
        }),
      ),
    ).toEqual({ changed: true });
  });

  it('requires a valid edge proof before a decision', () => {
    const noProof = new PipelineConsumerLedger(context);
    expect(failed(noProof.accept(decision)).code).toBe('PROTOCOL_VIOLATION');

    const eofOnly = new PipelineConsumerLedger(context);
    ok(eofOnly.accept(eof));
    expect(failed(eofOnly.accept(decision)).code).toBe('PROTOCOL_VIOLATION');

    const failedSettlement = new PipelineConsumerLedger(context);
    ok(failedSettlement.accept(eof));
    ok(
      failedSettlement.accept({
        ...settlement,
        state: 'failed',
        error: errorFact,
      }),
    );
    expect(failed(failedSettlement.accept(decision)).code).toBe(
      'PROTOCOL_VIOLATION',
    );

    const discarded = new PipelineConsumerLedger(context);
    ok(discarded.accept({ ...eof, readPrefix: 10 }));
    ok(
      discarded.accept({
        ...settlement,
        readPrefix: 10,
        writtenPrefix: 5,
        discarded: [{ from: 5, to: 10 }],
      }),
    );
    expect(failed(discarded.accept({ ...decision, edgeIndex: 0 })).code).toBe(
      'PROTOCOL_VIOLATION',
    );
    const both = new PipelineConsumerLedger(context);
    ok(both.accept(eof));
    ok(both.accept(settlement));
    ok(both.accept({ ...closure, writtenPrefix: 5 }));
    ok(both.accept(decision));
  });

  it('enforces contiguous sequences, increasing cuts and disjoint targets', () => {
    const ledger = new PipelineConsumerLedger(context);
    ok(ledger.accept(eof));
    ok(ledger.accept(settlement));
    expect(failed(ledger.accept({ ...decision, sequence: 2 })).code).toBe(
      'PROTOCOL_VIOLATION',
    );
    ok(ledger.accept(decision));
    expect(failed(ledger.accept({ ...decision, sequence: 2 })).code).toBe(
      'PROTOCOL_VIOLATION',
    );
    const second = {
      ...decision,
      sequence: 2,
      cutConsumerStageIndex: 2,
      edgeIndex: 1,
      affectedPrefix: [0, 1],
      targets: [{ stageIndex: 0, root: 'live' }],
    };
    ok(ledger.accept({ ...closure, edgeIndex: 1 }));
    expect(failed(ledger.accept(second)).code).toBe('PROTOCOL_VIOLATION');
    ok(
      ledger.accept({
        ...second,
        targets: [{ stageIndex: 1, root: 'live' }],
      }),
    );
  });

  it('retains the latest stop revision without regressing completion', () => {
    const ledger = new PipelineConsumerLedger(context);
    ok(ledger.accept(eof));
    ok(ledger.accept(settlement));
    ok(ledger.accept(decision));
    expect(ok(ledger.accept(stop))).toEqual({ changed: true });
    expect(ok(ledger.accept({ ...stop }))).toEqual({ changed: false });
    expect(
      failed(ledger.accept({ ...stop, status: 'failed', error: errorFact }))
        .code,
    ).toBe('PROTOCOL_VIOLATION');
    expect(
      ok(
        ledger.accept({
          ...stop,
          revision: 0,
          status: 'failed',
          error: errorFact,
        }),
      ),
    ).toEqual({ changed: false });
    expect(ledger.snapshot().stops[0]!.revision).toBe(1);
    ok(
      ledger.accept({
        ...stop,
        revision: 2,
        status: 'failed',
        error: errorFact,
      }),
    );
    ok(
      ledger.accept({
        ...stop,
        revision: 3,
        status: 'completed',
        error: null,
      }),
    );
    expect(
      failed(
        ledger.accept({
          ...stop,
          revision: 4,
          status: 'requested',
          error: null,
        }),
      ).code,
    ).toBe('PROTOCOL_VIOLATION');
  });

  it('rejects stops for an unknown decision or uncommitted target', () => {
    const ledger = new PipelineConsumerLedger(context);
    expect(failed(ledger.accept(stop)).code).toBe('PROTOCOL_VIOLATION');
    ok(ledger.accept(eof));
    ok(ledger.accept(settlement));
    ok(ledger.accept(decision));
    expect(failed(ledger.accept({ ...stop, stageIndex: 1 })).code).toBe(
      'PROTOCOL_VIOLATION',
    );
  });

  it('keeps replay atomic on a malformed snapshot', () => {
    const ledger = new PipelineConsumerLedger(context);
    ok(ledger.accept(eof));
    const before = ledger.snapshot();
    expect(
      failed(
        ledger.replay({
          ...snapshot,
          retirements: [{ ...decision, targets: [] }],
        }),
      ).code,
    ).toBe('PROTOCOL_VIOLATION');
    expect(ledger.snapshot()).toEqual(before);
  });

  it('isolates retained state from caller mutation', () => {
    const ledger = new PipelineConsumerLedger(context);
    const mutable = JSON.parse(JSON.stringify(eof)) as typeof eof & {
      readPrefix: number;
    };
    ok(ledger.accept(mutable));
    mutable.readPrefix = 99;
    const retained = ledger.snapshot();
    expect(retained.producerEofs[0]!.readPrefix).toBe(5);
    expect(Object.isFrozen(retained.producerEofs)).toBe(true);
    expect(Object.isFrozen(retained.producerEofs[0])).toBe(true);
    expect(() => {
      (
        retained.producerEofs[0] as unknown as { readPrefix: number }
      ).readPrefix = 7;
    }).toThrow();
  });

  it('merges replay without erasing retained facts or regressing stops', () => {
    const ledger = new PipelineConsumerLedger(context);
    ok(ledger.accept(eof));
    const before = ledger.snapshot();
    expect(ok(ledger.replay(empty()))).toEqual({ changed: false });
    expect(ledger.snapshot()).toEqual(before);
    expect(
      failed(
        ledger.replay({
          ...empty(),
          producerEofs: [{ ...eof, readPrefix: 6 }],
        }),
      ).code,
    ).toBe('PROTOCOL_VIOLATION');
    expect(ledger.snapshot()).toEqual(before);

    const completed = {
      ...empty(),
      producerEofs: [eof],
      settlements: [settlement],
      retirements: [decision],
      stops: [{ ...stop, revision: 3, status: 'completed', atNativeMs: 15 }],
    };
    const stops = new PipelineConsumerLedger(context);
    ok(stops.replay(completed));
    expect(ok(stops.replay({ ...completed, stops: [stop] }))).toEqual({
      changed: false,
    });
    expect(stops.snapshot().stops[0]).toMatchObject({
      revision: 3,
      status: 'completed',
    });
  });

  it('rejects cross-kind counter mismatches in either order', () => {
    const final = { ...settlement, readPrefix: 4, writtenPrefix: 4 };
    for (const [first, second] of [
      [eof, final],
      [final, eof],
    ]) {
      const ledger = new PipelineConsumerLedger(context);
      ok(ledger.accept(first));
      const before = ledger.snapshot();
      expect(failed(ledger.accept(second)).code).toBe('PROTOCOL_VIOLATION');
      expect(ledger.snapshot()).toEqual(before);
    }
    expect(
      parsePipelineConsumerSnapshot(
        { ...empty(), producerEofs: [eof], settlements: [final] },
        context,
      ).ok,
    ).toBe(false);
    const closureLedger = new PipelineConsumerLedger(context);
    ok(closureLedger.accept(closure));
    expect(failed(closureLedger.accept(settlement)).code).toBe(
      'PROTOCOL_VIOLATION',
    );
    expect(
      failed(closureLedger.accept({ ...settlement, atNativeMs: 10 })).code,
    ).toBe('PROTOCOL_VIOLATION');
  });

  it('enforces proof and stop chronology', () => {
    const lateClosure = new PipelineConsumerLedger(context);
    ok(lateClosure.accept({ ...closure, atNativeMs: 20 }));
    expect(failed(lateClosure.accept(decision)).code).toBe(
      'PROTOCOL_VIOLATION',
    );

    const earlyStop = new PipelineConsumerLedger(context);
    ok(earlyStop.accept(eof));
    ok(earlyStop.accept(settlement));
    ok(earlyStop.accept(decision));
    expect(
      failed(
        earlyStop.accept({
          ...stop,
          status: 'completed',
          atNativeMs: 5,
        }),
      ).code,
    ).toBe('PROTOCOL_VIOLATION');

    const regressed = new PipelineConsumerLedger(context);
    ok(regressed.accept(eof));
    ok(regressed.accept(settlement));
    ok(regressed.accept(decision));
    ok(regressed.accept({ ...stop, revision: 2, atNativeMs: 13 }));
    expect(
      failed(
        regressed.accept({
          ...stop,
          revision: 3,
          status: 'failed',
          error: errorFact,
          atNativeMs: 12,
        }),
      ).code,
    ).toBe('PROTOCOL_VIOLATION');

    const earlySettlement = new PipelineConsumerLedger(context);
    ok(earlySettlement.accept({ ...closure, atNativeMs: 11 }));
    expect(
      failed(earlySettlement.accept({ ...settlement, atNativeMs: 10 })).code,
    ).toBe('PROTOCOL_VIOLATION');
  });

  it('a proved completion supersedes only the local control-loss settlement', () => {
    const ledger = new PipelineConsumerLedger(context);
    ok(ledger.replay(snapshot));
    const lost = {
      code: 'NATIVE_HANDLE_STALE',
      phase: 'cleanup',
      certainty: 'uncertain',
      retryable: false,
      message: 'control lost before the stop outcome was observed',
    } as const;
    expect(ledger.settleUnobservedStops(lost, 16)).toBe(true);
    expect(ledger.snapshot().stops[0]).toMatchObject({
      status: 'failed',
      revision: 2,
    });

    const completed = {
      ...stop,
      status: 'completed',
      revision: 2,
      atNativeMs: 14,
    };
    const lateRequested = { ...completed, status: 'requested' };
    expect(ok(ledger.accept(lateRequested))).toEqual({ changed: false });
    const recovered = { ...snapshot, stops: [completed] };
    expect(ok(ledger.replay(recovered))).toEqual({ changed: true });
    expect(ledger.snapshot().stops).toEqual([{ ...completed, revision: 3 }]);
    expect(ok(ledger.replay(recovered))).toEqual({ changed: false });
    expect(ledger.settleUnobservedStops(lost, 17)).toBe(false);
    expect(
      ledger.accept({ ...lateRequested, revision: 4, atNativeMs: 18 }).ok,
    ).toBe(false);
    expect(ledger.snapshot().stops[0]).toMatchObject({
      status: 'completed',
      revision: 3,
    });

    // A worker-reported uncertain failure is still immutable at its own
    // revision. Only the failure synthesized by this ledger may be replaced.
    const native = new PipelineConsumerLedger(context);
    ok(native.replay(snapshot));
    ok(
      native.accept({
        ...completed,
        status: 'failed',
        error: lost,
      }),
    );
    expect(native.accept(completed).ok).toBe(false);
  });

  it('rejects changed immutable duplicates and admits identical ones', () => {
    const ledger = new PipelineConsumerLedger(context);
    expect(ok(ledger.accept(eof))).toEqual({ changed: true });
    expect(ok(ledger.accept({ ...eof }))).toEqual({ changed: false });
    expect(failed(ledger.accept({ ...eof, readPrefix: 6 })).code).toBe(
      'PROTOCOL_VIOLATION',
    );
    ok(ledger.accept(settlement));
    expect(failed(ledger.accept({ ...settlement, atNativeMs: 12 })).code).toBe(
      'PROTOCOL_VIOLATION',
    );
    ok(ledger.accept(decision));
    expect(ok(ledger.accept({ ...decision }))).toEqual({ changed: false });
    expect(failed(ledger.accept({ ...decision, atNativeMs: 20 })).code).toBe(
      'PROTOCOL_VIOLATION',
    );
    ok(ledger.accept({ ...closure, edgeIndex: 1 }));
    expect(ok(ledger.accept({ ...closure, edgeIndex: 1 }))).toEqual({
      changed: false,
    });
    expect(
      failed(ledger.accept({ ...closure, edgeIndex: 1, readPrefix: 6 })).code,
    ).toBe('PROTOCOL_VIOLATION');
  });

  it('bounds snapshot arrays and replays the latest stop revision', () => {
    expect(
      parsePipelineConsumerSnapshot(
        { ...snapshot, retirements: [decision, decision, decision] },
        context,
      ).ok,
    ).toBe(false);
    expect(
      parsePipelineConsumerSnapshot(
        { ...snapshot, stops: [stop, stop, stop] },
        context,
      ).ok,
    ).toBe(false);
    const ledger = new PipelineConsumerLedger(context);
    ok(
      ledger.replay({
        producerEofs: [eof],
        closures: [],
        settlements: [settlement],
        retirements: [decision],
        stops: [
          { ...stop, revision: 2, status: 'failed', error: errorFact },
          { ...stop, revision: 1, status: 'requested', error: null },
        ],
      }),
    );
    expect(ledger.snapshot().stops).toHaveLength(1);
    expect(ledger.snapshot().stops[0]!.revision).toBe(2);
    expect(ledger.snapshot().stops[0]!.status).toBe('failed');
  });
});
