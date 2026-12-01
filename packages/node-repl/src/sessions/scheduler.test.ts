/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

import { describe, expect, it } from 'vitest';

import type {
  DiagnosticErrorFact,
  DiagnosticOwnerTag,
} from '../io/diagnostics.js';
import type { TimingSample } from '../io/types.js';
import {
  SessionScheduler,
  type SessionDiagnosticsObserver,
} from './scheduler.js';

interface TimingCall {
  readonly stage: TimingSample['stage'];
  readonly durationMs: number;
  readonly owner: DiagnosticOwnerTag | undefined;
}

function observer(): SessionDiagnosticsObserver & {
  readonly timings: TimingCall[];
  readonly errors: DiagnosticErrorFact[];
} {
  const timings: TimingCall[] = [];
  const errors: DiagnosticErrorFact[] = [];
  return {
    timings,
    errors,
    timing(stage, durationMs, owner) {
      timings.push({ stage, durationMs, owner });
    },
    error(fact) {
      errors.push(fact);
    },
  };
}

function deferred<T>(): {
  promise: Promise<T>;
  resolve(value: T): void;
  reject(error: unknown): void;
} {
  let resolve!: (value: T) => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<T>((settle, fail) => {
    resolve = settle;
    reject = fail;
  });
  return { promise, resolve, reject };
}

const owner: DiagnosticOwnerTag = { sessionId: 'session-1', generation: 1 };

describe('scheduler queue diagnostics', () => {
  it('measures a held queue gate from entry to dispatch on the same clock', async () => {
    const clock = { now: 100 };
    const seen = observer();
    const scheduler = new SessionScheduler(
      { concurrent: 1, queued: 4, queueTimeoutMs: 10_000 },
      () => clock.now,
      seen,
    );

    const first = deferred<string>();
    const firstRun = scheduler.enqueue(
      'request-a',
      () => first.promise,
      10_000,
      owner,
    );
    expect(seen.timings).toEqual([{ stage: 'queue', durationMs: 0, owner }]);

    clock.now = 150;
    const second = deferred<string>();
    const secondRun = scheduler.enqueue(
      'request-b',
      () => second.promise,
      10_000,
      owner,
    );
    expect(seen.timings).toHaveLength(1);

    clock.now = 250;
    first.resolve('a');
    await firstRun.promise;
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(seen.timings).toEqual([
      { stage: 'queue', durationMs: 0, owner },
      { stage: 'queue', durationMs: 100, owner },
    ]);

    second.resolve('b');
    await secondRun.promise;
  });

  it('reports a genuine zero for an immediate dispatch', async () => {
    const seen = observer();
    const scheduler = new SessionScheduler(
      { concurrent: 1, queued: 4, queueTimeoutMs: 10_000 },
      () => 42,
      seen,
    );
    const run = deferred<string>();
    const scheduled = scheduler.enqueue(
      'request-a',
      () => run.promise,
      10_000,
      owner,
    );
    expect(seen.timings).toEqual([{ stage: 'queue', durationMs: 0, owner }]);
    run.resolve('done');
    await scheduled.promise;
  });

  it('does not emit a dispatch sample for a queued cancellation', async () => {
    const clock = { now: 100 };
    const seen = observer();
    const scheduler = new SessionScheduler(
      { concurrent: 1, queued: 4, queueTimeoutMs: 10_000 },
      () => clock.now,
      seen,
    );

    const first = deferred<string>();
    const firstRun = scheduler.enqueue(
      'request-a',
      () => first.promise,
      10_000,
      owner,
    );
    clock.now = 150;
    const second = deferred<string>();
    const secondRun = scheduler.enqueue(
      'request-b',
      () => second.promise,
      10_000,
      owner,
    );

    expect(secondRun.cancel()).toBe('withdrawn');
    await expect(secondRun.promise).rejects.toThrow();

    clock.now = 250;
    first.resolve('a');
    await firstRun.promise;
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(seen.timings).toEqual([{ stage: 'queue', durationMs: 0, owner }]);
  });

  it('never lets an observer failure affect dispatch', async () => {
    const scheduler = new SessionScheduler(
      { concurrent: 1, queued: 4, queueTimeoutMs: 10_000 },
      () => 7,
      {
        timing() {
          throw new Error('observer failure');
        },
        error() {
          throw new Error('observer failure');
        },
      },
    );
    const run = deferred<string>();
    const scheduled = scheduler.enqueue(
      'request-a',
      () => run.promise,
      10_000,
      owner,
    );
    run.resolve('still runs');
    await expect(scheduled.promise).resolves.toBe('still runs');
  });

  it('emits nothing when no owner is supplied', async () => {
    const seen = observer();
    const scheduler = new SessionScheduler(
      { concurrent: 1, queued: 4, queueTimeoutMs: 10_000 },
      () => 5,
      seen,
    );
    const run = deferred<string>();
    const scheduled = scheduler.enqueue('request-a', () => run.promise, 10_000);
    run.resolve('done');
    await scheduled.promise;
    expect(seen.timings).toEqual([]);
  });

  it('rejects a queued request that cannot start before the queue timeout', async () => {
    const seen = observer();
    const scheduler = new SessionScheduler(
      { concurrent: 1, queued: 4, queueTimeoutMs: 20 },
      () => 0,
      seen,
    );
    const held = deferred<string>();
    const firstRun = scheduler.enqueue('request-a', () => held.promise, 10_000);
    const queued = scheduler.enqueue('request-b', async () => 'b', 10_000);
    await expect(queued.promise).rejects.toMatchObject({
      detail: { code: 'QUEUE_TIMEOUT', phase: 'queue', retryable: true },
    });
    held.resolve('a');
    await firstRun.promise;
  });
});

describe('scheduler elapsed-time guards', () => {
  async function heldPair(clock: { now: number }): Promise<{
    seen: ReturnType<typeof observer>;
    first: ReturnType<typeof deferred<string>>;
    firstRun: ReturnType<SessionScheduler['enqueue']>;
    second: ReturnType<typeof deferred<string>>;
    secondRun: ReturnType<SessionScheduler['enqueue']>;
  }> {
    const seen = observer();
    const scheduler = new SessionScheduler(
      { concurrent: 1, queued: 4, queueTimeoutMs: 10_000 },
      () => clock.now,
      seen,
    );
    clock.now = 200;
    const first = deferred<string>();
    const firstRun = scheduler.enqueue(
      'request-a',
      () => first.promise,
      10_000,
      owner,
    );
    clock.now = 250;
    const second = deferred<string>();
    const secondRun = scheduler.enqueue(
      'request-b',
      () => second.promise,
      10_000,
      owner,
    );
    return { seen, first, firstRun, second, secondRun };
  }

  it('omits the sample when the injected clock regresses', async () => {
    const clock = { now: 0 };
    const { seen, first, firstRun, second } = await heldPair(clock);
    clock.now = 100; // behind the enqueue instant of 250
    first.resolve('a');
    await firstRun.promise;
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(seen.timings).toEqual([{ stage: 'queue', durationMs: 0, owner }]);
    second.resolve('b');
  });

  it('omits the sample when the injected clock is not finite', async () => {
    const clock = { now: 0 };
    const { seen, first, firstRun, second } = await heldPair(clock);
    clock.now = Number.NaN;
    first.resolve('a');
    await firstRun.promise;
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(seen.timings).toEqual([{ stage: 'queue', durationMs: 0, owner }]);
    second.resolve('b');
  });

  it('detaches the captured owner from later caller mutation', async () => {
    const clock = { now: 100 };
    const seen = observer();
    const scheduler = new SessionScheduler(
      { concurrent: 1, queued: 4, queueTimeoutMs: 10_000 },
      () => clock.now,
      seen,
    );
    const mutableOwner = { sessionId: 'session-1', generation: 1 };
    const first = deferred<string>();
    const firstRun = scheduler.enqueue(
      'request-a',
      () => first.promise,
      10_000,
      mutableOwner,
    );
    clock.now = 150;
    const second = deferred<string>();
    scheduler.enqueue('request-b', () => second.promise, 10_000, mutableOwner);

    mutableOwner.sessionId = 'other-session';
    mutableOwner.generation = 9;

    clock.now = 250;
    first.resolve('a');
    await firstRun.promise;
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(seen.timings).toEqual([
      { stage: 'queue', durationMs: 0, owner },
      { stage: 'queue', durationMs: 100, owner },
    ]);
    second.resolve('b');
  });

  it('uses a finite non-decreasing clock when no source is injected', async () => {
    const scheduler = new SessionScheduler({
      concurrent: 1,
      queued: 1,
      queueTimeoutMs: 1_000,
    });
    const first = scheduler.currentTime();
    const second = scheduler.currentTime();
    expect(Number.isFinite(first)).toBe(true);
    expect(Number.isFinite(second)).toBe(true);
    expect(second).toBeGreaterThanOrEqual(first);
  });
});
