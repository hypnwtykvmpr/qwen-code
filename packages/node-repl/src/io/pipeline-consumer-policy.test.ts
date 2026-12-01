/** @license SPDX-License-Identifier: Apache-2.0 */
import { describe, expect, it } from 'vitest';
import type {
  PipelineConsumerSnapshot,
  PipelineRetirementDecision,
} from './pipeline-consumer-contract.js';
import { PipelineConsumerLedger } from './native-pipeline-consumer-protocol.js';
import type { PipelineStageExitFact } from './pipeline-contract.js';
import type { CleanupFacts } from './process-contract.js';
import {
  consumerRelaysSettled,
  consumerStageSucceeded,
  managedPipelineExit,
  projectStageRetirement,
  validatePipelineRetirement,
} from './pipeline-consumer-policy.js';

const decision: PipelineRetirementDecision = {
  kind: 'retirement',
  operationId: 'op',
  sequence: 1,
  cutConsumerStageIndex: 1,
  edgeIndex: 0,
  reason: 'consumer-success',
  affectedPrefix: [0],
  targets: [{ stageIndex: 0, root: 'live' }],
  atNativeMs: 20,
  consumerExit: { exitCode: 0, atNativeMs: 15, certainty: 'proved' },
};
function snapshot(): PipelineConsumerSnapshot {
  return {
    producerEofs: [],
    closures: [
      {
        kind: 'consumer-closure',
        operationId: 'op',
        edgeIndex: 0,
        closure: 'write-refused',
        atNativeMs: 18,
        readPrefix: 10,
        writtenPrefix: 8,
      },
    ],
    retirements: [structuredClone(decision)],
    stops: [],
    settlements: [],
  };
}
function exit(
  stageIndex: number,
  patch: Partial<PipelineStageExitFact> = {},
): PipelineStageExitFact {
  return {
    stageIndex,
    exitCode: 0,
    signal: null,
    atNativeMs: 15,
    certainty: 'proved',
    terminated: false,
    ...patch,
  };
}

describe('consumer policy from exact native facts', () => {
  it('settles an earlier downstream discard after two ordered retirement decisions', () => {
    const ledger = new PipelineConsumerLedger({
      operationId: 'op',
      stageCount: 4,
    });
    const upstreamClosure = { ...snapshot().closures[0]!, atNativeMs: 20 };
    const downstreamClosure = {
      ...upstreamClosure,
      edgeIndex: 2,
      atNativeMs: 10,
    };
    const first = { ...decision, atNativeMs: 21 };
    const second: PipelineRetirementDecision = {
      ...decision,
      sequence: 2,
      cutConsumerStageIndex: 3,
      edgeIndex: 2,
      affectedPrefix: [0, 1, 2],
      targets: [{ stageIndex: 2, root: 'live' }],
      atNativeMs: 22,
      consumerExit: { ...decision.consumerExit, atNativeMs: 10 },
    };
    const downstreamSettlement = {
      kind: 'relay-settlement',
      operationId: 'op',
      edgeIndex: 2,
      atNativeMs: 15,
      state: 'settled',
      readPrefix: 10,
      writtenPrefix: 8,
      retainedBytes: 0,
      discarded: [{ from: 8, to: 10 }],
      error: null,
    };
    for (const fact of [
      downstreamClosure,
      downstreamSettlement,
      upstreamClosure,
      { ...downstreamSettlement, edgeIndex: 0, atNativeMs: 23 },
      {
        ...downstreamSettlement,
        edgeIndex: 1,
        atNativeMs: 23,
        writtenPrefix: 10,
        discarded: [],
      },
      first,
    ])
      expect(ledger.accept(fact)).toMatchObject({ ok: true });

    expect(ledger.accept({ ...second, atNativeMs: 10 })).toMatchObject({
      ok: false,
      error: { message: 'retirement decision time regressed across cuts' },
    });
    expect(ledger.accept(second)).toMatchObject({ ok: true });

    const requested = {
      kind: 'retirement-stop',
      operationId: 'op',
      decisionSequence: 2,
      stageIndex: 2,
      scope: 'stage-job',
      method: 'terminate-job',
      revision: 1,
      status: 'requested',
      error: null,
      atNativeMs: 22,
    };
    expect(ledger.accept(requested)).toMatchObject({ ok: true });
    expect(
      ledger.accept({
        ...requested,
        revision: 2,
        status: 'completed',
        atNativeMs: 25,
      }),
    ).toMatchObject({ ok: true });
    const state = ledger.snapshot();
    expect(consumerRelaysSettled(state, 4)).toBe(true);
    expect(
      projectStageRetirement(
        state,
        2,
        exit(2, {
          exitCode: null,
          signal: 'SIGKILL',
          terminated: true,
          atNativeMs: 24,
        }),
      )?.status,
    ).toBe('retired');

    for (const invalidClosure of [
      { ...downstreamClosure, atNativeMs: 16 },
      { ...downstreamClosure, edgeIndex: 1 },
      { ...downstreamClosure, readPrefix: 11 },
      { ...downstreamClosure, writtenPrefix: 7 },
    ])
      expect(
        consumerRelaysSettled(
          { ...state, closures: [upstreamClosure, invalidClosure] },
          4,
        ),
      ).toBe(false);
    expect(
      consumerRelaysSettled(
        {
          ...state,
          retirements: [
            first,
            {
              ...second,
              consumerExit: { ...second.consumerExit, atNativeMs: 16 },
            },
          ],
        },
        4,
      ),
    ).toBe(false);
  });

  it('permits natural terminal cleanup discard only with exact closure, raw success and proved cleanup', () => {
    const state: PipelineConsumerSnapshot = {
      ...snapshot(),
      retirements: [],
      settlements: [
        {
          kind: 'relay-settlement',
          operationId: 'op',
          edgeIndex: 0,
          atNativeMs: 30,
          state: 'settled',
          readPrefix: 10,
          writtenPrefix: 8,
          retainedBytes: 0,
          discarded: [{ from: 8, to: 10 }],
          error: null,
        },
      ],
    };
    const cleanup: CleanupFacts = {
      scope: 'job',
      complete: true,
      certainty: 'proved',
      pending: [],
    };
    const exits = new Map([
      [0, exit(0, { atNativeMs: 21 })],
      [1, exit(1, { atNativeMs: 22 })],
    ]);
    const context = { exits, cleanup };
    expect(consumerRelaysSettled(state, 2, context)).toBe(true);
    for (const changed of [
      { ...cleanup, complete: false },
      { ...cleanup, certainty: 'uncertain' as const },
      { ...cleanup, pending: ['scope'] },
    ])
      expect(consumerRelaysSettled(state, 2, { exits, cleanup: changed })).toBe(
        false,
      );
    for (const raw of [
      exit(0, { exitCode: 7 }),
      exit(0, { certainty: 'uncertain' }),
      exit(0, { atNativeMs: 31 }),
      exit(0, { terminated: true }),
    ])
      expect(
        consumerRelaysSettled(state, 2, {
          cleanup,
          exits: new Map([
            [0, raw],
            [1, exits.get(1)!],
          ]),
        }),
      ).toBe(false);
    expect(
      consumerRelaysSettled(state, 2, {
        cleanup,
        exits: new Map([
          [0, exits.get(0)!],
          [1, exit(1, { exitCode: 9 })],
        ]),
      }),
    ).toBe(false);
    expect(consumerRelaysSettled({ ...state, closures: [] }, 2, context)).toBe(
      false,
    );
    expect(
      consumerRelaysSettled(
        { ...state, closures: [{ ...state.closures[0]!, atNativeMs: 31 }] },
        2,
        context,
      ),
    ).toBe(false);
    expect(state.retirements).toEqual([]);
  });

  it('permits natural terminal cleanup after an independently completed earlier retirement', () => {
    const state: PipelineConsumerSnapshot = {
      ...snapshot(),
      closures: [
        ...snapshot().closures,
        {
          ...snapshot().closures[0]!,
          edgeIndex: 1,
          atNativeMs: 25,
          readPrefix: 20,
          writtenPrefix: 15,
        },
      ],
      stops: [
        {
          kind: 'retirement-stop',
          operationId: 'op',
          decisionSequence: 1,
          stageIndex: 0,
          scope: 'stage-job',
          method: 'terminate-job',
          revision: 2,
          status: 'completed',
          error: null,
          atNativeMs: 40,
        },
      ],
      settlements: [
        {
          kind: 'relay-settlement',
          operationId: 'op',
          edgeIndex: 0,
          atNativeMs: 24,
          state: 'settled',
          readPrefix: 10,
          writtenPrefix: 8,
          retainedBytes: 0,
          discarded: [{ from: 8, to: 10 }],
          error: null,
        },
        {
          kind: 'relay-settlement',
          operationId: 'op',
          edgeIndex: 1,
          atNativeMs: 30,
          state: 'settled',
          readPrefix: 20,
          writtenPrefix: 15,
          retainedBytes: 0,
          discarded: [{ from: 15, to: 20 }],
          error: null,
        },
      ],
    };
    const cleanup: CleanupFacts = {
      scope: 'job',
      complete: true,
      certainty: 'proved',
      pending: [],
    };
    const exits = new Map([
      [0, exit(0, { exitCode: 7, atNativeMs: 21 })],
      [1, exit(1, { atNativeMs: 15 })],
      [2, exit(2, { atNativeMs: 23 })],
    ]);
    expect(consumerRelaysSettled(state, 3, { exits, cleanup })).toBe(true);
    expect(
      consumerRelaysSettled({ ...state, stops: [] }, 3, { exits, cleanup }),
    ).toBe(false);
    expect(
      consumerRelaysSettled(
        { ...state, stops: [{ ...state.stops[0]!, status: 'requested' }] },
        3,
        { exits, cleanup },
      ),
    ).toBe(false);
    expect(
      consumerRelaysSettled({ ...state, retirements: [], stops: [] }, 3, {
        exits,
        cleanup,
      }),
    ).toBe(false);
    expect(state.retirements).toHaveLength(1);
  });

  it('requires full launch, a matching proved consumer and an observed edge proof', () => {
    const state = snapshot();
    const exits = new Map([[1, exit(1)]]);
    expect(
      validatePipelineRetirement(decision, state, exits, true, false),
    ).toBeNull();
    expect(
      validatePipelineRetirement(decision, state, exits, false, false)?.code,
    ).toBe('PROTOCOL_VIOLATION');
    expect(
      validatePipelineRetirement(decision, state, exits, true, true)?.code,
    ).toBe('PROTOCOL_VIOLATION');
    expect(
      validatePipelineRetirement(
        decision,
        { ...state, closures: [] },
        exits,
        true,
        false,
      ),
    ).not.toBeNull();
    expect(
      validatePipelineRetirement(
        decision,
        state,
        new Map([[1, exit(1, { certainty: 'uncertain' })]]),
        true,
        false,
      ),
    ).not.toBeNull();
    expect(
      validatePipelineRetirement(
        decision,
        state,
        new Map([[1, exit(1, { atNativeMs: 16 })]]),
        true,
        false,
      ),
    ).not.toBeNull();
  });

  it('raw EOF alone and a discarded settlement never qualify as flushed EOF', () => {
    const eofState: PipelineConsumerSnapshot = {
      ...snapshot(),
      closures: [],
      producerEofs: [
        {
          kind: 'producer-eof',
          operationId: 'op',
          edgeIndex: 0,
          atNativeMs: 17,
          readPrefix: 10,
          retainedBytes: 2,
        },
      ],
    };
    const exits = new Map([[1, exit(1)]]);
    expect(
      validatePipelineRetirement(decision, eofState, exits, true, false),
    ).not.toBeNull();
    const final = {
      kind: 'relay-settlement' as const,
      operationId: 'op',
      edgeIndex: 0,
      atNativeMs: 19,
      state: 'settled' as const,
      readPrefix: 10,
      writtenPrefix: 10,
      retainedBytes: 0 as const,
      discarded: [],
      error: null,
    };
    expect(
      validatePipelineRetirement(
        decision,
        { ...eofState, settlements: [final] },
        exits,
        true,
        false,
      ),
    ).toBeNull();
    expect(
      validatePipelineRetirement(
        decision,
        {
          ...eofState,
          settlements: [
            { ...final, writtenPrefix: 8, discarded: [{ from: 8, to: 10 }] },
          ],
        },
        exits,
        true,
        false,
      ),
    ).not.toBeNull();
  });

  it('never masks an earlier failure, unavailable raw exit, deadline or unrelated stage', () => {
    const state = snapshot();
    const failure = exit(0, { exitCode: 7, atNativeMs: 21 });
    expect(managedPipelineExit(state, failure)).toBe(true);
    expect(managedPipelineExit(state, { ...failure, atNativeMs: 19 })).toBe(
      false,
    );
    expect(managedPipelineExit(state, { ...failure, stageIndex: 1 })).toBe(
      false,
    );
    expect(
      managedPipelineExit(state, { ...failure, certainty: 'uncertain' }),
    ).toBe(false);
    expect(managedPipelineExit(state, { ...failure, timedOut: true })).toBe(
      false,
    );
    expect(
      managedPipelineExit(state, { ...failure, exitCode: null, signal: null }),
    ).toBe(false);
    expect(
      validatePipelineRetirement(
        decision,
        { ...state, retirements: [] },
        new Map([
          [0, failure],
          [1, exit(1)],
        ]),
        true,
        false,
      ),
    ).not.toBeNull();
  });

  it('requires root and stage Job proof independently and preserves raw fact objects', () => {
    const state = snapshot();
    const raw = Object.freeze(exit(0, { exitCode: 1, atNativeMs: 21 }));
    expect(projectStageRetirement(state, 0, raw)?.status).toBe('pending');
    const complete: PipelineConsumerSnapshot = {
      ...state,
      stops: [
        {
          kind: 'retirement-stop',
          operationId: 'op',
          decisionSequence: 1,
          stageIndex: 0,
          scope: 'stage-job',
          method: 'terminate-job',
          revision: 2,
          status: 'completed',
          error: null,
          atNativeMs: 22,
        },
      ],
    };
    expect(consumerStageSucceeded(complete, 0, raw)).toBe(true);
    expect(projectStageRetirement(complete, 0, undefined)?.status).toBe(
      'pending',
    );
    expect(
      consumerStageSucceeded(complete, 0, { ...raw, certainty: 'uncertain' }),
    ).toBe(false);
    expect(
      projectStageRetirement(complete, 0, { ...raw, certainty: 'uncertain' })
        ?.status,
    ).toBe('unsettled');
    expect(raw.exitCode).toBe(1);
    expect(raw.terminated).toBe(false);
  });

  it('credits a proved selective stop even when the exit observation arrives later', () => {
    const state = snapshot();
    const complete: PipelineConsumerSnapshot = {
      ...state,
      stops: [
        {
          kind: 'retirement-stop',
          operationId: 'op',
          decisionSequence: 1,
          stageIndex: 0,
          scope: 'stage-job',
          method: 'terminate-job',
          status: 'completed',
          revision: 2,
          error: null,
          atNativeMs: 22,
        },
      ],
    };
    const exitObservedLater = exit(0, {
      exitCode: null,
      signal: 'SIGKILL',
      atNativeMs: 23,
    });
    expect(projectStageRetirement(complete, 0, exitObservedLater)?.status).toBe(
      'retired',
    );

    for (const otherExit of [
      { ...exitObservedLater, terminated: true }, // graph-wide cleanup
      { ...exitObservedLater, terminated: true, timedOut: true },
      { ...exitObservedLater, atNativeMs: 5 }, // before the decision
    ]) {
      expect(projectStageRetirement(complete, 0, otherExit)?.status).toBe(
        'unsettled',
      );
    }
  });

  it('leaves an uncertain stop unsettled after a graph-wide cleanup kill', () => {
    const state = snapshot();
    const raw = exit(0, {
      exitCode: null,
      signal: 'SIGKILL',
      terminated: true,
      atNativeMs: 23,
    });
    const settled: PipelineConsumerSnapshot = {
      ...state,
      stops: [
        {
          kind: 'retirement-stop',
          operationId: 'op',
          decisionSequence: 1,
          stageIndex: 0,
          scope: 'stage-job',
          method: 'terminate-job',
          revision: 2,
          status: 'failed',
          error: {
            code: 'NATIVE_HANDLE_STALE',
            phase: 'cleanup',
            certainty: 'uncertain',
            retryable: false,
            message: 'control lost before the stop outcome was observed',
          },
          atNativeMs: 22,
        },
      ],
    };
    expect(projectStageRetirement(state, 0, raw)?.status).not.toBe('retired');
    expect(projectStageRetirement(settled, 0, raw)?.status).toBe('unsettled');
    expect(consumerStageSucceeded(settled, 0, raw)).toBe(false);
  });

  it('an exited-root descendant target still requires selective cleanup', () => {
    const raw = exit(0, { atNativeMs: 10 });
    const state: PipelineConsumerSnapshot = {
      ...snapshot(),
      retirements: [
        { ...decision, targets: [{ stageIndex: 0, root: 'exited' }] },
      ],
    };
    expect(
      validatePipelineRetirement(
        state.retirements[0]!,
        state,
        new Map([
          [0, raw],
          [1, exit(1)],
        ]),
        true,
        false,
      ),
    ).toBeNull();
    expect(consumerStageSucceeded(state, 0, raw)).toBe(false);
    expect(
      managedPipelineExit(state, exit(0, { exitCode: 3, atNativeMs: 21 })),
    ).toBe(false);
  });

  it('requires final relay proof and authorizes discard only with causal retirement facts', () => {
    const state = snapshot();
    expect(consumerRelaysSettled(state, 2)).toBe(false);
    const settlement = {
      kind: 'relay-settlement' as const,
      operationId: 'op',
      edgeIndex: 0,
      atNativeMs: 24,
      state: 'settled' as const,
      readPrefix: 10,
      writtenPrefix: 8,
      retainedBytes: 0 as const,
      discarded: [{ from: 8, to: 10 }],
      error: null,
    };
    expect(
      consumerRelaysSettled({ ...state, settlements: [settlement] }, 2),
    ).toBe(true);
    expect(
      consumerRelaysSettled(
        { ...state, retirements: [], settlements: [settlement] },
        2,
      ),
    ).toBe(false);
    expect(
      consumerRelaysSettled(
        { ...state, settlements: [{ ...settlement, atNativeMs: 17 }] },
        2,
      ),
    ).toBe(false);
    expect(
      consumerRelaysSettled({ ...state, settlements: [settlement] }, 3),
    ).toBe(false);
    expect(
      consumerRelaysSettled(
        {
          ...state,
          settlements: [
            {
              ...settlement,
              state: 'failed',
              error: {
                code: 'ENDPOINT_BROKEN',
                phase: 'write',
                message: 'write failed',
                retryable: false,
              },
            },
          ],
        },
        2,
      ),
    ).toBe(false);
  });
});
