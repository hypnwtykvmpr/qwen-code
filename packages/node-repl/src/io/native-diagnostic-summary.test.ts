/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

import { describe, expect, it } from 'vitest';

import {
  composeNativeDiagnosticSummary,
  type NativeDiagnosticSummaryResult,
  type NativeSummaryInputs,
} from './native-diagnostic-summary.js';
import type {
  NativeDiagnosticObservation,
  NativeEndpointScopeObservation,
  NativeOperationCleanupObservation,
  NativeOwnerObservation,
  NativeWorkerDiagnosticSubject,
} from './native-diagnostics.js';

function owner(id = 's1', generation = 1) {
  return { sessionId: id, generation };
}

function worker(
  overrides: Partial<NativeOwnerObservation> = {},
  extra: { operationId?: string | null; endpointIds?: string[] } = {},
): NativeWorkerDiagnosticSubject {
  return {
    native: {
      owner: owner(),
      state: 'owned',
      incarnation: 'inc-1',
      cleanupScope: 'job',
      cleanupRequested: false,
      cleanupProved: false,
      ...overrides,
    },
    operationId: extra.operationId ?? null,
    endpointIds: extra.endpointIds ?? [],
  };
}

function operation(
  overrides: Partial<NativeOperationCleanupObservation> = {},
): NativeOperationCleanupObservation {
  return {
    owner: owner(),
    operationId: 'op-1',
    requested: true,
    nativeProved: false,
    ageMs: 5000,
    objectiveMs: 1000,
    ...overrides,
  };
}

function endpoint(
  scope: NativeEndpointScopeObservation['scope'],
  requested: boolean,
  proved: boolean,
  endpointId = 'ep-1',
): NativeEndpointScopeObservation {
  return { owner: owner(), endpointId, scope, requested, proved };
}

function available<T>(value: T): NativeDiagnosticObservation<T> {
  return { available: true, value };
}

function expectUnprovedPartition(result: NativeDiagnosticSummaryResult) {
  expect(result.available).toBe(false);
  if (result.available) throw new Error('expected an unproved partition');
  expect(result.reason).toBe('proof-unavailable');
  expect(result.partial).toBeDefined();
  const partial = result.partial;
  if (partial === undefined) throw new Error('expected the provable subset');
  expect(partial.cleanupPending).toBeNull();
  expect(partial.stuckCleanup).toBeNull();
  expect(partial.stuckTotal).toBeNull();
  expect(partial.endpointPending).toBeNull();
  expect(partial.workerPending).toBeNull();
  return partial;
}

function input(
  overrides: Partial<NativeSummaryInputs> = {},
): NativeSummaryInputs {
  return {
    workers: available([worker()]),
    operations: available([operation()]),
    endpoints: available([]),
    ...overrides,
  };
}

describe('native summary composition', () => {
  it('counts a requested unproved endpoint once and suppresses the residual worker', () => {
    const result = composeNativeDiagnosticSummary(
      input({
        workers: available([
          worker({ cleanupRequested: true }, { endpointIds: ['ep-1'] }),
        ]),
        operations: available([]),
        endpoints: available([endpoint('identity', true, false)]),
      }),
    );
    expect(result.available).toBe(true);
    if (!result.available) return;
    expect(result.value.cleanupPending).toBe(1);
    expect(result.value.endpointPending).toBe(1);
    expect(result.value.workerPending).toBe(0);
  });

  // CAP-06.1: the cleanup scope describes what the host performed. A worker that
  // finished and proved cleanup is no longer a live subject, but the session must
  // still report the scope it cleaned up instead of dropping it to null.
  it('keeps the cleanup scope of a retired and proved worker', () => {
    const result = composeNativeDiagnosticSummary(
      input({
        workers: available([
          worker({
            state: 'retired',
            incarnation: null,
            cleanupRequested: true,
            cleanupProved: true,
          }),
        ]),
        operations: available([]),
        endpoints: available([]),
      }),
    );
    expect(result.available).toBe(true);
    if (!result.available) return;
    expect(result.value.cleanupScope).toBe('job');
    expect(result.value.cleanupPending).toBe(0);
  });

  it('counts the residual worker only after its represented endpoints prove cleanup', () => {
    const result = composeNativeDiagnosticSummary(
      input({
        workers: available([
          worker({ cleanupRequested: true }, { endpointIds: ['ep-1'] }),
        ]),
        operations: available([]),
        endpoints: available([endpoint('identity', true, true)]),
      }),
    );
    expect(result.available).toBe(true);
    if (!result.available) return;
    expect(result.value.cleanupPending).toBe(1);
    expect(result.value.endpointPending).toBe(0);
    expect(result.value.workerPending).toBe(1);
  });

  it('lets an operation barrier cover its worker endpoints and residual worker', () => {
    const result = composeNativeDiagnosticSummary(
      input({
        workers: available([
          worker(
            { cleanupRequested: true },
            { operationId: 'op-1', endpointIds: ['ep-1'] },
          ),
        ]),
        operations: available([
          operation({ requested: true, nativeProved: false }),
        ]),
        endpoints: available([endpoint('out', true, false)]),
      }),
    );
    expect(result.available).toBe(true);
    if (!result.available) return;
    expect(result.value.cleanupPending).toBe(1);
    expect(result.value.endpointPending).toBe(0);
    expect(result.value.workerPending).toBe(0);
  });

  it('treats a proved whole scope as covering requested directions', () => {
    const whole = composeNativeDiagnosticSummary(
      input({
        operations: available([]),
        endpoints: available([
          endpoint('whole', true, true),
          endpoint('in', true, false),
          endpoint('out', true, false),
        ]),
      }),
    );
    expect(whole.available).toBe(true);
    if (!whole.available) return;
    expect(whole.value.cleanupPending).toBe(0);

    const directional = composeNativeDiagnosticSummary(
      input({
        operations: available([]),
        endpoints: available([
          endpoint('in', true, true),
          endpoint('out', true, false),
        ]),
      }),
    );
    expect(directional.available).toBe(true);
    if (!directional.available) return;
    expect(directional.value.cleanupPending).toBe(1);
  });

  it('keeps healthy work out of pending counts and stuck rows', () => {
    const result = composeNativeDiagnosticSummary(
      input({
        workers: available([worker({ cleanupRequested: false })]),
        operations: available([operation({ requested: false })]),
        endpoints: available([endpoint('identity', false, false)]),
      }),
    );
    expect(result.available).toBe(true);
    if (!result.available) return;
    expect(result.value.cleanupPending).toBe(0);
    expect(result.value.stuckCleanup).toEqual([]);
    expect(result.value.stuckTotal).toBe(0);
  });

  it('excludes never-started slots and retired proved workers from the count', () => {
    const result = composeNativeDiagnosticSummary(
      input({
        workers: available([
          worker({ state: 'not-started' }),
          worker({ state: 'retired', cleanupProved: true }),
          worker({ state: 'retired', cleanupProved: false, incarnation: null }),
          worker({ state: 'starting', incarnation: null }),
        ]),
        operations: available([]),
      }),
    );
    expect(result.available).toBe(true);
    if (!result.available) return;
    expect(result.value.workers.total).toBe(2);
    expect(result.value.workers.incarnation).toBe('unobserved');
    expect(result.value.workerIncarnation).toBeNull();
  });

  it('counts only exact observed incarnations and reports multiples as null', () => {
    const single = composeNativeDiagnosticSummary(
      input({
        workers: available([worker(), worker({ incarnation: 'inc-1' })]),
        operations: available([]),
      }),
    );
    expect(single.available).toBe(true);
    if (!single.available) return;
    expect(single.value.workers.incarnation).toBe('single');
    expect(single.value.workerIncarnation).toBe('inc-1');

    const multiple = composeNativeDiagnosticSummary(
      input({
        workers: available([worker(), worker({ incarnation: 'inc-2' })]),
        operations: available([]),
      }),
    );
    expect(multiple.available).toBe(true);
    if (!multiple.available) return;
    expect(multiple.value.workers.incarnation).toBe('multiple');
    expect(multiple.value.workerIncarnation).toBeNull();
  });

  it('filters rows to the selected owner generation', () => {
    const result = composeNativeDiagnosticSummary(
      input({
        workers: available([
          worker(),
          worker({ owner: owner('s1', 2) }),
          worker({ owner: owner('s2', 1) }),
        ]),
        operations: available([
          operation({ owner: owner('s1', 1) }),
          operation({ owner: owner('s1', 2), operationId: 'op-2' }),
        ]),
        endpoints: available([
          endpoint('identity', true, false),
          { ...endpoint('identity', true, false), owner: owner('s2', 1) },
        ]),
        selector: owner('s1', 1),
      }),
    );
    expect(result.available).toBe(true);
    if (!result.available) return;
    expect(result.value.workers.total).toBe(1);
    expect(result.value.stuckTotal).toBe(1);
    expect(result.value.cleanupPending).toBe(2);
  });

  it('treats a null age as unknown and applies the objective threshold', () => {
    const result = composeNativeDiagnosticSummary(
      input({
        operations: available([
          operation({ operationId: 'op-null', ageMs: null }),
          operation({ operationId: 'op-young', ageMs: 999, objectiveMs: 1000 }),
          operation({ operationId: 'op-edge', ageMs: 1000, objectiveMs: 1000 }),
        ]),
        endpoints: available([]),
      }),
    );
    expect(result.available).toBe(true);
    if (!result.available) return;
    expect(result.value.stuckTotal).toBe(1);
    expect(
      (result.value.stuckCleanup ?? []).map((row) => row.operationId),
    ).toEqual(['op-edge']);
    expect(result.value.cleanupPending).toBe(3);
  });

  it('preserves stuck totals while bounding returned rows', () => {
    const operations = Array.from({ length: 40 }, (_, index) =>
      operation({ operationId: `op-${index}`, ageMs: 5000 }),
    );
    const result = composeNativeDiagnosticSummary(
      input({
        operations: available(operations),
        endpoints: available([]),
        rowLimit: 32,
      }),
    );
    expect(result.available).toBe(true);
    if (!result.available) return;
    expect(result.value.stuckTotal).toBe(40);
    expect(result.value.stuckCleanup).toHaveLength(32);

    const zero = composeNativeDiagnosticSummary(
      input({
        operations: available(operations),
        endpoints: available([]),
        rowLimit: 0,
      }),
    );
    expect(zero.available).toBe(true);
    if (!zero.available) return;
    expect(zero.value.stuckCleanup).toEqual([]);
    expect(zero.value.stuckTotal).toBe(40);
  });

  it('reports mixed cleanup scopes as unknown rather than picking one', () => {
    const result = composeNativeDiagnosticSummary(
      input({
        workers: available([
          worker(),
          worker({ cleanupScope: 'process-group' }),
        ]),
        operations: available([]),
      }),
    );
    expect(result.available).toBe(true);
    if (!result.available) return;
    expect(result.value.cleanupScope).toBeNull();
  });

  it('propagates an unavailable mandatory observation instead of fabricating zeros', () => {
    const workers = composeNativeDiagnosticSummary(
      input({ workers: { available: false, reason: 'not-instrumented' } }),
    );
    expect(workers).toEqual({ available: false, reason: 'not-instrumented' });

    const operations = composeNativeDiagnosticSummary(
      input({ operations: { available: false, reason: 'clock-unavailable' } }),
    );
    expect(operations).toEqual({
      available: false,
      reason: 'clock-unavailable',
    });

    const endpoints = composeNativeDiagnosticSummary(
      input({ endpoints: { available: false, reason: 'proof-unavailable' } }),
    );
    expect(endpoints).toEqual({
      available: false,
      reason: 'proof-unavailable',
    });

    const oneOfTwo = composeNativeDiagnosticSummary(
      input({
        endpoints: [
          available([endpoint('identity', true, false)]),
          { available: false, reason: 'proof-unavailable' },
        ],
      }),
    );
    expect(oneOfTwo).toEqual({ available: false, reason: 'proof-unavailable' });
  });

  it('merges endpoint observations from more than one registry', () => {
    const result = composeNativeDiagnosticSummary(
      input({
        operations: available([]),
        endpoints: [
          available([endpoint('identity', true, false, 'ep-a')]),
          available([endpoint('identity', true, true, 'ep-b')]),
        ],
      }),
    );
    expect(result.available).toBe(true);
    if (!result.available) return;
    expect(result.value.cleanupPending).toBe(1);
  });
});

describe('native summary red regressions', () => {
  it('counts a requested unproved whole scope as pending, and a proved whole as covering it', () => {
    const unprovedWhole = composeNativeDiagnosticSummary(
      input({
        operations: available([]),
        endpoints: available([endpoint('whole', true, false)]),
      }),
    );
    expect(unprovedWhole.available).toBe(true);
    if (!unprovedWhole.available) return;
    expect(unprovedWhole.value.cleanupPending).toBe(1);
    expect(unprovedWhole.value.endpointPending).toBe(1);

    const provedWhole = composeNativeDiagnosticSummary(
      input({
        operations: available([]),
        endpoints: available([
          endpoint('whole', true, true),
          endpoint('in', true, false),
        ]),
      }),
    );
    expect(provedWhole.available).toBe(true);
    if (!provedWhole.available) return;
    expect(provedWhole.value.cleanupPending).toBe(0);
  });

  it('keys operations and endpoints by exact owner, not by bare identifier', () => {
    const result = composeNativeDiagnosticSummary(
      input({
        workers: available([
          worker(
            { owner: owner('s1', 1), cleanupRequested: true },
            { endpointIds: ['ep-1'] },
          ),
          worker(
            { owner: owner('s2', 1), cleanupRequested: true },
            { endpointIds: ['ep-1'] },
          ),
        ]),
        operations: available([
          operation({
            owner: owner('s1', 1),
            operationId: 'op-1',
            requested: true,
            nativeProved: false,
          }),
          operation({
            owner: owner('s2', 1),
            operationId: 'op-1',
            requested: true,
            nativeProved: true,
          }),
        ]),
        endpoints: available([
          {
            ...endpoint('identity', true, false, 'ep-1'),
            owner: owner('s1', 1),
          },
          {
            ...endpoint('identity', true, false, 'ep-1'),
            owner: owner('s2', 1),
          },
        ]),
        selector: owner('s2', 1),
      }),
    );
    expect(result.available).toBe(true);
    if (!result.available) return;
    // Owner s1's pending operation must not suppress owner s2's endpoint, and the
    // endpoint obligation still suppresses s2's residual worker.
    expect(result.value.cleanupPending).toBe(1);
    expect(result.value.endpointPending).toBe(1);
    expect(result.value.workerPending).toBe(0);
    expect(result.value.stuckTotal).toBe(0);
  });

  it('reports unobserved when any counted worker lacks a handshake', () => {
    const result = composeNativeDiagnosticSummary(
      input({
        workers: available([worker(), worker({ incarnation: null })]),
        operations: available([]),
      }),
    );
    expect(result.available).toBe(true);
    if (!result.available) return;
    expect(result.value.workers.incarnation).toBe('unobserved');
    expect(result.value.workerIncarnation).toBeNull();
  });

  it('returns proof-unavailable when a represented child endpoint is not observed', () => {
    const result = composeNativeDiagnosticSummary(
      input({
        workers: available([
          worker({ cleanupRequested: true }, { endpointIds: ['ep-missing'] }),
        ]),
        operations: available([]),
        endpoints: available([]),
      }),
    );
    const partial = expectUnprovedPartition(result);
    expect(partial.workers.total).toBe(1);
  });

  it('returns proof-unavailable when the represented operation row is absent', () => {
    const result = composeNativeDiagnosticSummary(
      input({
        workers: available([
          worker({ cleanupRequested: true }, { operationId: 'op-missing' }),
        ]),
        operations: available([]),
        endpoints: available([]),
      }),
    );
    const partial = expectUnprovedPartition(result);
    expect(partial.cleanupScope).toBe('job');
  });

  it('lets an explicit outer proof settle the parent without child observations', () => {
    const result = composeNativeDiagnosticSummary(
      input({
        workers: available([
          worker(
            { cleanupRequested: true, cleanupProved: true },
            { operationId: 'op-missing', endpointIds: ['ep-missing'] },
          ),
        ]),
        operations: available([]),
        endpoints: available([]),
      }),
    );
    expect(result.available).toBe(true);
    if (!result.available) return;
    expect(result.value.cleanupPending).toBe(0);
    expect(result.value.workerPending).toBe(0);
  });

  it('does not require a child observation for a worker with no pending cleanup request', () => {
    const result = composeNativeDiagnosticSummary(
      input({
        workers: available([
          worker(
            { cleanupRequested: false },
            { operationId: 'op-missing', endpointIds: ['ep-missing'] },
          ),
        ]),
        operations: available([]),
        endpoints: available([]),
      }),
    );
    expect(result.available).toBe(true);
    if (!result.available) return;
    expect(result.value.cleanupPending).toBe(0);
  });
});

describe('live incarnation projection', () => {
  it('does not report a retained retired worker as a live single incarnation', () => {
    const result = composeNativeDiagnosticSummary(
      input({
        workers: available([
          worker({
            state: 'retired',
            cleanupProved: false,
            incarnation: 'inc-retired',
          }),
        ]),
        operations: available([]),
      }),
    );
    expect(result.available).toBe(true);
    if (!result.available) return;
    expect(result.value.workers.total).toBe(1);
    expect(result.value.workers.incarnation).toBe('unobserved');
    expect(result.value.workerIncarnation).toBeNull();
  });

  it('reports a single incarnation only from live workers', () => {
    const result = composeNativeDiagnosticSummary(
      input({
        workers: available([
          worker({ incarnation: 'inc-live' }),
          worker({
            state: 'retired',
            cleanupProved: false,
            incarnation: 'inc-retired',
          }),
        ]),
        operations: available([]),
      }),
    );
    expect(result.available).toBe(true);
    if (!result.available) return;
    expect(result.value.workers.incarnation).toBe('single');
    expect(result.value.workerIncarnation).toBe('inc-live');
  });
});

describe('owned-proof parent partition', () => {
  it('treats a healthy never-requested operation as unproved, not as proof', () => {
    const unproved = composeNativeDiagnosticSummary(
      input({
        workers: available([
          worker({ cleanupRequested: true }, { operationId: 'op-1' }),
        ]),
        operations: available([
          operation({ requested: false, nativeProved: false }),
        ]),
        endpoints: available([]),
      }),
    );
    expectUnprovedPartition(unproved);

    const proved = composeNativeDiagnosticSummary(
      input({
        workers: available([
          worker({ cleanupRequested: true }, { operationId: 'op-1' }),
        ]),
        operations: available([
          operation({ requested: true, nativeProved: true }),
        ]),
        endpoints: available([]),
      }),
    );
    expect(proved.available).toBe(true);
    if (!proved.available) return;
    expect(proved.value.cleanupPending).toBe(1);
    expect(proved.value.workerPending).toBe(1);
  });

  it('treats a healthy never-requested endpoint as unproved, not as proof', () => {
    const unproved = composeNativeDiagnosticSummary(
      input({
        workers: available([
          worker({ cleanupRequested: true }, { endpointIds: ['ep-1'] }),
        ]),
        operations: available([]),
        endpoints: available([endpoint('identity', false, false)]),
      }),
    );
    expectUnprovedPartition(unproved);

    const proved = composeNativeDiagnosticSummary(
      input({
        workers: available([
          worker({ cleanupRequested: true }, { endpointIds: ['ep-1'] }),
        ]),
        operations: available([]),
        endpoints: available([endpoint('identity', false, true)]),
      }),
    );
    expect(proved.available).toBe(true);
    if (!proved.available) return;
    expect(proved.value.cleanupPending).toBe(1);
    expect(proved.value.workerPending).toBe(1);
  });

  it('does not let proved directional scopes alone classify a residual outer worker', () => {
    const result = composeNativeDiagnosticSummary(
      input({
        workers: available([
          worker({ cleanupRequested: true }, { endpointIds: ['ep-1'] }),
        ]),
        operations: available([]),
        endpoints: available([
          endpoint('in', true, true),
          endpoint('out', false, false),
        ]),
      }),
    );
    expectUnprovedPartition(result);
  });
});
