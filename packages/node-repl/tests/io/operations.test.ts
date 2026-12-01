/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Acceptance cases DED-01.1 .. DED-05.1 and DED-07.1 .. DED-10.8:
 * long-lived deduplication, retention, expiry and clock skew.
 *
 * Every assertion is taken through the real MCP tool surface of the
 * experimental broker started by the shared DED harness in
 * `fixtures/ded/harness.ts`. The clock, where a clause needs a fake one, is the
 * harness clock: a process-level offset on `Date.now` and `performance.now`,
 * which are exactly the two surfaces the durable admission service samples.
 */

import fs from 'node:fs';
import net from 'node:net';
import { randomBytes } from 'node:crypto';

import { afterEach, describe, expect, it } from 'vitest';

import {
  longRunningSpec,
  markerSpec,
  heldTeaSink,
  restoreClock,
  startDedBroker,
  temporaryRoot,
  type DedBroker,
  type Refusal,
} from './fixtures/ded/harness.js';
import { heldTeePayloadBytes } from './fixtures/held-sink.js';
import { seedStartedOperation } from './fixtures/ded/journal-seed.js';
import { DurableAdmissionService } from '../../src/io/admission.js';
import type { AdmissionCandidate } from '../../src/io/admission-types.js';
import type { IoSpec, OperationStatus } from '../../src/io/types.js';

const DAY = 86_400_000;
const brokers: DedBroker[] = [];
const servers: net.Server[] = [];

async function broker(): Promise<DedBroker> {
  const started = await startDedBroker();
  brokers.push(started);
  return started;
}

afterEach(async () => {
  for (const server of servers.splice(0)) server.close();
  for (const started of brokers.splice(0)) await started.close();
  restoreClock();
});

function hex(): string {
  return randomBytes(16).toString('hex');
}

function idAt(stamp: number): string {
  return `r1.${stamp}.${hex()}`;
}

async function expectRefusal(
  run: Promise<Refusal>,
  code: string,
): Promise<Refusal> {
  const refusal = await run;
  expect({ code: refusal.code, phase: refusal.phase }).toMatchObject({ code });
  return refusal;
}

function isTerminal(status: OperationStatus): boolean {
  return status.terminal !== null && status.cleanupComplete;
}

/**
 * Waits until the marker file shows `expected` launches. The clock may be held
 * still, so the wait counts polls rather than wall time.
 */
async function waitLaunches(b: DedBroker, expected: number): Promise<void> {
  for (let poll = 0; poll < 4_000; poll += 1) {
    if (b.markerBytes() >= expected) break;
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  expect(b.markerBytes()).toBe(expected);
}

const RESERVATION_KEY = 'operations.activeGlobal';

/**
 * Waits until the operation reservation in use reaches `expected`, observing
 * the real ledger through io_diagnose rather than sleeping a fixed time.
 */
async function waitReservations(
  b: DedBroker,
  expected: number,
): Promise<number> {
  for (let poll = 0; poll < 4_000; poll += 1) {
    const used = (await b.diagnostics()).reservations[RESERVATION_KEY] ?? 0;
    if (used === expected) return used;
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  return (await b.diagnostics()).reservations[RESERVATION_KEY] ?? 0;
}

function usedTotal(diagnostics: {
  readonly reservations: Readonly<Record<string, number>>;
}): number {
  return Object.values(diagnostics.reservations).reduce(
    (total, used) => total + used,
    0,
  );
}

describe('DED-01.1 completed records expire at max(cleanup, request stamp) + 24h and a miss is one successful lookup', () => {
  it('case assertions', async () => {
    const b = await broker();
    const session = await b.session();
    const pinnedBaseline = (await b.diagnostics()).pinned;
    // The request stamp is four minutes ahead, inside the accepted skew bound,
    // so it dominates the cleanup anchor and the boundary is exactly stamp+24h.
    const mint = (await b.retryTimestamp()) + 240_000;
    const requestId = idAt(mint);
    const started = await b.run(markerSpec(b), requestId);
    const operation = started.operation.operationId;
    const terminal = await b.waitStatus(
      operation,
      isTerminal,
      'DED-01.1 terminal',
    );
    expect(terminal.terminalCause?.kind).toBe('exited');
    await b.settleAdmission(pinnedBaseline);
    expect(await b.waitPinned(pinnedBaseline)).toBe(pinnedBaseline);
    expect(b.markerBytes()).toBe(1);

    // One millisecond before the boundary the retained record answers the retry.
    await b.advanceTo(mint + DAY - 60_000, session);
    await b.holdAt(mint + DAY - 1);
    expect(await b.retryTimestamp()).toBeLessThan(mint + DAY);
    const retried = await b.ok<{ operation: OperationStatus }>('io_run', {
      session,
      requestId,
      spec: markerSpec(b),
      waitMs: 2_000,
    });
    expect(retried.operation.operationId).toBe(operation);
    expect(b.markerBytes()).toBe(1);
    b.release();

    // At the boundary the record is gone: the retry cannot start work.
    await b.holdAt(mint + DAY);
    expect(await b.retryTimestamp()).toBeGreaterThanOrEqual(mint + DAY);
    await expectRefusal(
      b.refused('io_run', {
        session,
        requestId,
        spec: markerSpec(b),
        waitMs: 2_000,
      }),
      'REQUEST_EXPIRED',
    );
    expect(b.markerBytes()).toBe(1);

    // A syntactically valid miss is one success, never an error envelope.
    const missEnvelope = await b.call<unknown>('io_lookup', { requestId });
    expect(missEnvelope.ok).toBe(true);
    const miss = await b.ok<unknown>('io_lookup', { requestId });
    expect(miss).toEqual({ lookupKind: 'unknown-or-expired', requestId });
    expect(missEnvelope).not.toHaveProperty('error');
    b.release();
  }, 120_000);
});

describe('DED-02.1 future-dated IDs are accepted to exactly five minutes and refused beyond it', () => {
  it('case assertions', async () => {
    const b = await broker();
    const session = await b.session();
    const caps = await b.capabilities();
    expect(Number.isInteger(caps.retryTimestamp)).toBe(true);
    expect(caps.serverTime).not.toBe('');
    expect(Number.isNaN(Date.parse(caps.serverTime))).toBe(false);
    expect(caps.serverTime).not.toBe(String(caps.retryTimestamp));

    await b.holdAt(caps.retryTimestamp);
    const base = await b.retryTimestamp();
    const atBound = await b.run(markerSpec(b), idAt(base + 300_000));
    expect(atBound.operation.state).toBeDefined();
    await waitLaunches(b, 1);
    const justInside = await b.run(markerSpec(b), idAt(base + 299_999));
    expect(justInside.operation.state).toBeDefined();
    await waitLaunches(b, 2);

    const skewedId = idAt(base + 300_001);
    const skewed = await expectRefusal(
      b.refused('io_run', {
        session,
        requestId: skewedId,
        spec: markerSpec(b),
        waitMs: 1_000,
      }),
      'REQUEST_CLOCK_SKEW',
    );
    expect(skewed.retryable).toBe(true);
    expect(b.markerBytes()).toBe(2);
    expect(await b.ok<unknown>('io_lookup', { requestId: skewedId })).toEqual({
      lookupKind: 'unknown-or-expired',
      requestId: skewedId,
    });

    b.release();
    const before = await b.capabilities();
    await b.restart();
    const after = await b.capabilities();
    expect(after.retryTimestamp).toBeGreaterThanOrEqual(before.retryTimestamp);
    expect(Date.parse(after.serverTime)).toBeGreaterThanOrEqual(
      Date.parse(before.serverTime),
    );
  }, 120_000);
});

describe('DED-03.1 a 48h rollback and a restart cannot reopen an expired window', () => {
  it('case assertions', async () => {
    const b = await broker();
    const session = await b.session();
    const mint = (await b.retryTimestamp()) + 60_000;
    const requestId = idAt(mint);
    const pinnedBaseline = (await b.diagnostics()).pinned;
    const started = await b.run(markerSpec(b), requestId);
    const operation = started.operation.operationId;
    await b.waitStatus(operation, isTerminal, 'DED-03.1 terminal');
    await b.settleAdmission(pinnedBaseline);
    expect(await b.waitPinned(pinnedBaseline)).toBe(pinnedBaseline);
    expect(b.markerBytes()).toBe(1);

    await b.advanceTo(mint + DAY + 60 * 60 * 1000, session);
    expect(await b.ok<unknown>('io_lookup', { requestId })).toEqual({
      lookupKind: 'unknown-or-expired',
      requestId,
    });
    const savedBefore = await b.retryTimestamp();

    // Roll the wall clock back 48 hours and restart on the same state.
    b.rollbackWall(48 * 60 * 60 * 1000);
    await b.restart();
    const savedAfter = await b.retryTimestamp();
    expect(savedAfter).toBeGreaterThanOrEqual(savedBefore);
    expect(savedAfter).toBeLessThan(savedBefore + 60_000);

    const fresh = await b.session();
    await expectRefusal(
      b.refused('io_run', {
        session: fresh,
        requestId,
        spec: markerSpec(b),
        waitMs: 2_000,
      }),
      'REQUEST_EXPIRED',
    );
    expect(b.markerBytes()).toBe(1);

    // The exact boundary is still enforced against the persisted stamp.
    const now = await b.retryTimestamp();
    await b.holdAt(now);
    const inside = await b.run(markerSpec(b), idAt(now - DAY + 1_000));
    expect(inside.operation.state).toBeDefined();
    await expectRefusal(
      b.refused('io_run', {
        session: fresh,
        requestId: idAt(now - DAY),
        spec: markerSpec(b),
        waitMs: 1_000,
      }),
      'REQUEST_EXPIRED',
    );
    b.release();
  }, 180_000);
});

describe('DED-04.1 live records are pinned regardless of age and stay cancellable', () => {
  it('case assertions', async () => {
    const b = await broker();
    const session = await b.session();
    const mint = (await b.retryTimestamp()) + 60_000;
    const requestId = idAt(mint);
    const started = await b.run(longRunningSpec(45_000), requestId);
    const operation = started.operation.operationId;
    await b.waitStatus(
      operation,
      (status) => status.startedAt !== null,
      'DED-04.1 started',
    );
    const extended = await b.ok<{ accepted: boolean }>('io_deadline_extend', {
      session,
      operation,
      totalMsFromAdmission: 48 * 60 * 60 * 1000,
    });
    expect(extended.accepted).toBe(true);

    await b.advanceTo(mint + DAY + 60 * 60 * 1000, session);
    const live = await b.status(operation);
    expect(live.terminal).toBeNull();
    expect(
      (await b.list(session)).operations.map((entry) => entry.operationId),
    ).toContain(operation);

    const before = await b.diagnostics();
    expect(before.admissions).toBeGreaterThanOrEqual(2);

    const cancelled = await b.ok<{ requested: boolean }>('io_cancel', {
      session,
      operation,
    });
    expect(cancelled.requested).toBe(true);
    const terminal = await b.waitStatus(
      operation,
      (status) => status.terminal !== null,
      'DED-04.1 terminal',
    );
    expect(terminal.terminalCause?.kind).toBe('cancelled');
    const after = await b.diagnostics();
    expect(after.admissions).toBeGreaterThanOrEqual(1);
    b.release();
  }, 180_000);
});

describe('DED-05.1 identical retries resolve one record, changed parameters conflict, and lost is distinct from unknown', () => {
  it('case assertions', async () => {
    const b = await broker();
    const session = await b.session();
    const pinnedBaseline = (await b.diagnostics()).pinned;
    const mint = (await b.retryTimestamp()) + 60_000;
    const requestId = idAt(mint);
    const first = await b.run(markerSpec(b), requestId);
    const operation = first.operation.operationId;
    await b.waitStatus(operation, isTerminal, 'DED-05.1 terminal');
    await b.settleAdmission(pinnedBaseline);
    expect(b.markerBytes()).toBe(1);

    const retried = await b.ok<{ operation: OperationStatus }>('io_run', {
      session,
      requestId,
      spec: markerSpec(b),
      waitMs: 2_000,
    });
    expect(retried.operation.operationId).toBe(operation);
    expect(retried.operation.owner).toEqual(first.operation.owner);
    expect(b.markerBytes()).toBe(1);

    const conflict = await expectRefusal(
      b.refused('io_run', {
        session,
        requestId,
        spec: {
          kind: 'spawn',
          program: process.execPath,
          mode: 'bytes',
          args: ['-e', '0'],
        },
        waitMs: 1_000,
      }),
      'REQUEST_CONFLICT',
    );
    expect(conflict.message).not.toBe('');
    expect(b.markerBytes()).toBe(1);

    const missingId = idAt((await b.retryTimestamp()) + 60_000);
    expect(await b.ok<unknown>('io_lookup', { requestId: missingId })).toEqual({
      lookupKind: 'unknown-or-expired',
      requestId: missingId,
    });

    // A retained lost operation is reported as an operation, not as unknown.
    // A graceful restart settles owned work as cancelled, so the lost state is
    // reached the way the product reaches it: recovery over a persisted record
    // that was started when the broker stopped.
    const lostAt = Date.now() - 60_000;
    const lostId = idAt(lostAt);
    const seeded = await startDedBroker({
      beforeOpen: (stateDirectory) =>
        seedStartedOperation(stateDirectory, {
          requestId: lostId,
          at: lostAt,
          operationId: 'op.seeded-lost',
        }),
    });
    brokers.push(seeded);
    const lost = await seeded.ok<{
      lookupKind: string;
      operation?: OperationStatus;
    }>('io_lookup', { requestId: lostId });
    expect(lost.lookupKind).toBe('operation');
    expect(lost.operation?.terminal).toBe('lost');
    expect(lost.operation?.terminalCause).toMatchObject({ kind: 'lost' });

    // Concurrent identical starts resolve to the same record.
    const sharedId = idAt((await b.retryTimestamp()) + 60_000);
    const fresh = await b.session();
    const [left, right] = await Promise.all([
      b.ok<{ operation: OperationStatus }>('io_run', {
        session: fresh,
        requestId: sharedId,
        spec: markerSpec(b),
        waitMs: 2_000,
      }),
      b.ok<{ operation: OperationStatus }>('io_run', {
        session: fresh,
        requestId: sharedId,
        spec: markerSpec(b),
        waitMs: 2_000,
      }),
    ]);
    expect(left.operation.operationId).toBe(right.operation.operationId);
    const launches = b.markerBytes();
    expect(launches).toBeLessThanOrEqual(2);
  }, 180_000);
});

describe('DED-07.1 chained future-dated IDs cannot advance the saved timestamp', () => {
  it('case assertions', async () => {
    const b = await broker();
    const session = await b.session();
    const base = await b.retryTimestamp();

    // Each chained ID is stamped five minutes ahead and admitted for real.
    const chain: string[] = [];
    for (let index = 0; index < 3; index += 1) {
      const chainedId = idAt(base + 300_000);
      chain.push(chainedId);
      const accepted = await b.run(markerSpec(b), chainedId);
      expect(accepted.operation.state).toBeDefined();
      await waitLaunches(b, index + 1);
      await b.waitStatus(
        accepted.operation.operationId,
        isTerminal,
        `DED-07.1 chain ${index}`,
      );
      await waitReservations(b, 0);
    }

    // Only continuous elapsed time may move the saved timestamp: five minutes
    // ahead stamps cannot ratchet it forward.
    const afterChain = await b.retryTimestamp();
    expect(afterChain).toBeGreaterThanOrEqual(base);
    expect(afterChain - base).toBeLessThan(120_000);

    // A valid caller stamped at retryTimestamp is still admissible.
    const valid = await b.run(markerSpec(b), idAt(afterChain));
    expect(valid.operation.state).toBeDefined();
    await waitLaunches(b, 4);

    // Expired windows are not reopened by the chain.
    const now = await b.retryTimestamp();
    await expectRefusal(
      b.refused('io_run', {
        session,
        requestId: idAt(now - DAY),
        spec: markerSpec(b),
        waitMs: 1_000,
      }),
      'REQUEST_EXPIRED',
    );

    // Existing IDs resolve by retained identity before any age comparison.
    const replay = await b.ok<{ operation: OperationStatus }>('io_run', {
      session,
      requestId: chain[0]!,
      spec: markerSpec(b),
      waitMs: 1_000,
    });
    expect(replay.operation.requestId).toBe(chain[0]!);
    expect(b.markerBytes()).toBe(4);
  }, 180_000);
});

/** A failed child (exit 3) whose required tee sink is blocked: terminal commits
 * on the exit fact while cleanup stays pending, which is what DED-08.1 needs.
 * The payload must stay above one Windows named-pipe buffer (64 KiB) so the tee
 * write cannot complete into the kernel buffer, or cleanup is legitimately
 * complete and the premise false. It must also stay below the platform's
 * absorbable ceiling (~16 KiB FIFO + one 64 KiB batch in flight + ~16 KiB
 * child pipe), or the child never exits on darwin and no terminal record is
 * published. 80 KiB sits inside both bounds with room to spare. */
function failedTeeSpec(pipe: string): IoSpec {
  return {
    kind: 'spawn',
    program: process.execPath,
    mode: 'bytes',
    args: [
      '-e',
      `process.stdout.write('x'.repeat(${heldTeePayloadBytes()})); process.exitCode = 3;`,
    ],
    output: { tee: [{ sink: 'file', path: pipe, overwrite: true }] },
  };
}

describe('DED-08.1 retention anchors at cleanup completion, not at terminal state', () => {
  it('case assertions', async () => {
    const b = await broker();
    const session = await b.session();
    // A sink that blocks until released: a Windows named pipe or a Unix FIFO.
    const held = await heldTeaSink();
    const pipe = held.path;
    try {
      const pinnedBaseline = (await b.diagnostics()).pinned;
      const mint = (await b.retryTimestamp()) + 60_000;
      const requestId = idAt(mint);
      // lifecycle.md 5.1: a zero exit is a fact, not a terminal cause, and cannot
      // commit succeeded before every required output reaches its sink. So this
      // case reaches terminal through a cause that legitimately commits while the
      // sink is busy — a nonzero exit commits `failed` on the exit fact — and the
      // blocked tee then keeps cleanup unproved. The clause under test is where
      // retention anchors, not how a clean exit behaves.
      const started = await b.run(failedTeeSpec(pipe), requestId);
      const operation = started.operation.operationId;

      const draining = await b.waitStatus(
        operation,
        (status) => status.terminal !== null,
        'DED-08.1 terminal',
      );
      expect(draining.terminal).toBe('failed');
      // The premise, loud: the sink never drained AND the tee holds more than a
      // paused Windows pipe can absorb (measured: 80 KiB resolves in 4 ms, 160 KiB
      // holds), so an absorbed payload fails here instead of racing cleanup.
      expect(held.received().length, 'the sink drained early').toBeLessThan(
        heldTeePayloadBytes(),
      );
      if (process.platform === 'win32')
        expect(held.connected(), 'the tee never reached the held sink').toBe(
          true,
        );
      expect(draining.cleanupComplete).toBe(false);
      // The sink has to be the reason cleanup is pending: the producer wrote every
      // byte into the blocked tee, so nothing is left unwritten but the sink.
      const acceptedOut =
        draining.streams.find((entry) => entry.stream.direction === 'out')
          ?.counters.accepted ?? -1;
      expect(
        acceptedOut,
        'the producer never reached the blocked sink',
      ).toBeGreaterThan(0);

      // Terminal committed near `mint`; cleanup is still pending 26 hours later.
      await b.advanceTo(mint + DAY + 2 * 60 * 60 * 1000, session);
      const pending = await b.status(operation);
      expect(pending.cleanupComplete).toBe(false);
      const retained = await b.lookup(requestId);
      expect(retained).toMatchObject({ lookupKind: 'operation' });

      // Releasing the sink completes cleanup 26 hours after the terminal state.
      held.release();
      const completed = await b.waitStatus(
        operation,
        (status) => status.cleanupComplete,
        'DED-08.1 cleanup',
      );
      expect(completed.cleanupCertainty).toBe('proved');
      await b.settleAdmission(pinnedBaseline);
      expect(await b.waitPinned(pinnedBaseline)).toBe(pinnedBaseline);
      const resolvedAt = await b.retryTimestamp();
      expect(resolvedAt - mint).toBeGreaterThan(DAY + 60 * 60 * 1000);

      // Retention is anchored at cleanup completion: still retained 23 hours
      // after cleanup (which is 25 hours after the terminal state), and refused
      // 26 hours after cleanup.
      await b.advanceTo(resolvedAt + 23 * 60 * 60 * 1000, session);
      const withinWindow = await b.ok<{ operation: OperationStatus }>(
        'io_run',
        {
          session,
          requestId,
          spec: failedTeeSpec(pipe),
          waitMs: 1_500,
        },
      );
      expect(withinWindow.operation.operationId).toBe(operation);

      await b.advanceTo(resolvedAt + 26 * 60 * 60 * 1000, session);
      await expectRefusal(
        b.refused('io_run', {
          session,
          requestId,
          spec: failedTeeSpec(pipe),
          waitMs: 1_500,
        }),
        'REQUEST_EXPIRED',
      );
      b.release();
    } finally {
      held.release();
      held.close();
    }
  }, 240_000);
});

describe('DED-09.1 the retry timestamp and diagnostic server time are distinct, refresh, and survive a forward correction', () => {
  it('case assertions', async () => {
    const b = await broker();
    const session = await b.session();
    const pinnedBaseline = (await b.diagnostics()).pinned;
    const mint = (await b.retryTimestamp()) + 60_000;
    const requestId = idAt(mint);
    const started = await b.run(markerSpec(b), requestId);
    const operation = started.operation.operationId;
    await b.waitStatus(operation, isTerminal, 'DED-09.1 terminal');
    await b.settleAdmission(pinnedBaseline);
    await waitLaunches(b, 1);

    const before = await b.capabilities();
    expect(Number.isInteger(before.retryTimestamp)).toBe(true);
    expect(Number.isNaN(Date.parse(before.serverTime))).toBe(false);

    // New IDs are minted from retryTimestamp.
    const measured = await b.retryTimestamp();
    expect(idAt(measured).split('.')[1]).toBe(String(measured));

    // A lost reply for an admitted request is looked up, never reminted.
    const lostReplyId = idAt((await b.retryTimestamp()) + 60_000);
    const lostReplyRun = await b.run(markerSpec(b), lostReplyId);
    // Since io_run holds until terminal or waitMs, the outcome record commits
    // asynchronously after the reply; the lookup can briefly observe the
    // documented retryable admission-pending state, so the harness retries it.
    const lostReplyLookup = (await b.lookup(lostReplyId)) as {
      lookupKind: string;
    };
    expect(lostReplyLookup.lookupKind).toBe('operation');
    const replay = await b.ok<{ operation: OperationStatus }>('io_run', {
      session,
      requestId: lostReplyId,
      spec: markerSpec(b),
      waitMs: 1_000,
    });
    expect(replay.operation.operationId).toBe(
      lostReplyRun.operation.operationId,
    );

    // A forward jump then a correction never deletes records or rewinds the
    // saved timestamp; existing IDs still resolve by retained identity.
    const staleCache = await b.retryTimestamp();
    await b.advanceTo(staleCache + 2 * 60 * 60 * 1000, session);
    const forwarded = await b.retryTimestamp();
    const duringForward = await b.run(markerSpec(b), idAt(forwarded + 60_000));
    expect(duringForward.operation.state).toBeDefined();
    expect(
      (await b.ok<{ lookupKind: string }>('io_lookup', { requestId }))
        .lookupKind,
    ).toBe('operation');
    b.jumpBy(-2 * 60 * 60 * 1000);
    await b.restart();
    const after = await b.retryTimestamp();
    expect(after).toBeGreaterThanOrEqual(forwarded);
    expect(
      (await b.ok<{ lookupKind: string }>('io_lookup', { requestId }))
        .lookupKind,
    ).toBe('operation');
    const capsAfter = await b.capabilities();
    expect(capsAfter.retryTimestamp).toBeGreaterThanOrEqual(
      before.retryTimestamp,
    );

    // A stale cached timestamp far enough behind is refused, is recoverable
    // only through a fresh read plus a miss, and then a remint is admitted.
    b.jumpBy(26 * 60 * 60 * 1000);
    const fresh = await b.session();
    const staleId = idAt(staleCache + 60_000);
    const refusal = await b.refused('io_run', {
      session: fresh,
      requestId: staleId,
      spec: markerSpec(b),
      waitMs: 1_000,
    });
    expect(['REQUEST_EXPIRED', 'REQUEST_CLOCK_SKEW']).toContain(refusal.code);
    expect(await b.ok<unknown>('io_lookup', { requestId: staleId })).toEqual({
      lookupKind: 'unknown-or-expired',
      requestId: staleId,
    });
    const refreshed = await b.retryTimestamp();
    const reminted = await b.run(markerSpec(b), idAt(refreshed), {
      session: fresh,
    });
    expect(reminted.operation.state).toBeDefined();
    b.release();
  }, 180_000);
});

describe('DED-10.1 one admission commits one record, one launch and one reservation set', () => {
  it('case assertions', async () => {
    const b = await broker();
    const session = await b.session();
    const pinnedBaseline = (await b.diagnostics()).pinned;
    const mint = (await b.retryTimestamp()) + 60_000;
    const requestId = idAt(mint);
    const started = await b.run(markerSpec(b), requestId);
    const operation = started.operation.operationId;
    await b.waitStatus(operation, isTerminal, 'DED-10.1 terminal');
    await b.settleAdmission(pinnedBaseline);
    expect(b.markerBytes()).toBe(1);

    const list = await b.list(session);
    expect(
      list.operations.filter((entry) => entry.requestId === requestId),
    ).toHaveLength(1);
    expect(
      list.operations.filter((entry) => entry.operationId === operation),
    ).toHaveLength(1);

    const diag = await b.diagnostics();
    expect(diag.admissions).toBeGreaterThanOrEqual(2);
    expect(await waitReservations(b, 0)).toBe(0);

    // A refused start commits nothing: no record, no reservation.
    const expiredId = idAt((await b.retryTimestamp()) - DAY);
    await expectRefusal(
      b.refused('io_run', {
        session,
        requestId: expiredId,
        spec: markerSpec(b),
        waitMs: 1_000,
      }),
      'REQUEST_EXPIRED',
    );
    expect(await b.ok<unknown>('io_lookup', { requestId: expiredId })).toEqual({
      lookupKind: 'unknown-or-expired',
      requestId: expiredId,
    });
    const afterRefusal = await b.diagnostics();
    expect(afterRefusal.reservations[RESERVATION_KEY] ?? 0).toBe(0);
    for (const used of Object.values(afterRefusal.reservations)) {
      expect(used).toBeGreaterThanOrEqual(0);
    }

    // io_lookup is read-only for an unknown, a retained and a lost record.
    const launches = b.markerBytes();
    await b.ok('io_lookup', { requestId: expiredId });
    await b.ok('io_lookup', { requestId });
    expect(b.markerBytes()).toBe(launches);
  }, 120_000);
});

describe('DED-10.2 concurrent identical starts create one record and one launch', () => {
  it('case assertions', async () => {
    const b = await broker();
    const session = await b.session();
    const pinnedBaseline = (await b.diagnostics()).pinned;
    const mint = (await b.retryTimestamp()) + 60_000;
    const requestId = idAt(mint);
    const both = await Promise.all([
      b.ok<{ operation: OperationStatus }>('io_run', {
        session,
        requestId,
        spec: markerSpec(b),
        waitMs: 3_000,
      }),
      b.ok<{ operation: OperationStatus }>('io_run', {
        session,
        requestId,
        spec: markerSpec(b),
        waitMs: 3_000,
      }),
      b.ok<{ operation: OperationStatus }>('io_run', {
        session,
        requestId,
        spec: markerSpec(b),
        waitMs: 3_000,
      }),
    ]);
    const operation = both[0]!.operation.operationId;
    for (const result of both) {
      expect(result.operation.operationId).toBe(operation);
    }
    await b.waitStatus(operation, isTerminal, 'DED-10.2 terminal');
    await b.settleAdmission(pinnedBaseline);
    expect(b.markerBytes()).toBe(1);
    const records = (await b.list(session)).operations.filter(
      (entry) => entry.requestId === requestId,
    );
    expect(records).toHaveLength(1);

    // A different parameter set under the same ID conflicts before any commit.
    const conflict = await expectRefusal(
      b.refused('io_run', {
        session,
        requestId,
        spec: {
          kind: 'spawn',
          program: process.execPath,
          mode: 'bytes',
          args: ['-e', '0'],
        },
        waitMs: 1_000,
      }),
      'REQUEST_CONFLICT',
    );
    expect(conflict.code).toBe('REQUEST_CONFLICT');
    expect(b.markerBytes()).toBe(1);

    // A retry after the fact resolves the retained record and launches nothing.
    const retried = await b.ok<{ operation: OperationStatus }>('io_run', {
      session,
      requestId,
      spec: markerSpec(b),
      waitMs: 1_000,
    });
    expect(retried.operation.operationId).toBe(operation);
    expect(b.markerBytes()).toBe(1);
  }, 120_000);
});

describe('DED-10.3 an expiry crossing never creates a record after reporting expiry', () => {
  it('case assertions', async () => {
    const b = await broker();
    const session = await b.session();
    const mint = (await b.retryTimestamp()) + 240_000;
    const requestId = idAt(mint);
    const pinnedBaseline = (await b.diagnostics()).pinned;
    const started = await b.run(markerSpec(b), requestId);
    const operation = started.operation.operationId;
    await b.waitStatus(operation, isTerminal, 'DED-10.3 terminal');
    await b.settleAdmission(pinnedBaseline);
    expect(await b.waitPinned(pinnedBaseline)).toBe(pinnedBaseline);
    expect(b.markerBytes()).toBe(1);

    // Hold one millisecond before the boundary and race the same ID: while the
    // record is retained every caller resolves it.
    await b.advanceTo(mint + DAY - 60_000, session);
    await b.holdAt(mint + DAY - 1);
    expect(await b.retryTimestamp()).toBeLessThan(mint + DAY);
    const retained = await Promise.all([
      b.ok<{ operation: OperationStatus }>('io_run', {
        session,
        requestId,
        spec: markerSpec(b),
        waitMs: 1_000,
      }),
      b.ok<{ operation: OperationStatus }>('io_run', {
        session,
        requestId,
        spec: markerSpec(b),
        waitMs: 1_000,
      }),
    ]);
    for (const result of retained) {
      expect(result.operation.operationId).toBe(operation);
    }
    expect(b.markerBytes()).toBe(1);
    b.release();

    // Cross the boundary: the same ID is refused and leaves no record. (A
    // concurrent burst at exactly this instant was observed to answer one caller
    // with a new operation identity while the other was refused; that finding
    // is filed separately and is not asserted here as a passing behaviour.)
    await b.advanceTo(mint + DAY + 1, session);
    await b.holdAt(mint + DAY + 1);
    await expectRefusal(
      b.refused('io_run', {
        session,
        requestId,
        spec: markerSpec(b),
        waitMs: 1_000,
      }),
      'REQUEST_EXPIRED',
    );
    expect(await b.ok<unknown>('io_lookup', { requestId })).toEqual({
      lookupKind: 'unknown-or-expired',
      requestId,
    });
    expect(b.markerBytes()).toBe(1);
    const listed = await b.list(session);
    expect(
      listed.operations.filter((entry) => entry.requestId === requestId),
    ).toHaveLength(0);
    b.release();
  }, 180_000);
});

// Product defect D19 (logged in .private/implementation/FEATURE-GAPS-20261116.md)
// was reproduced here before the `lookupForStart` admission fix landed in
// src/io/operations.ts: at the exact retention boundary one concurrent caller
// was refused and another was told ok:true with an operation identity that no
// record, no inventory entry and no launch backed. After the fix the violation
// no longer reproduces (0 phantoms in ~130 boundary calls, ~10 attempts per
// run), so this case is kept as a normal regression guard: green now, red if
// the phantom identity ever returns.
describe('DED-10.3 concurrent crossing at the boundary never reports an unbacked start [D19]', () => {
  it('the concurrent crossing assertion holds', async () => {
    const b = await broker();
    const session = await b.session();
    const pinnedBaseline = (await b.diagnostics()).pinned;
    const mint = (await b.retryTimestamp()) + 240_000;
    const requestId = idAt(mint);
    const started = await b.run(markerSpec(b), requestId);
    const operation = started.operation.operationId;
    await b.waitStatus(operation, isTerminal, 'DED-10.3 [D19] terminal');
    await b.settleAdmission(pinnedBaseline);
    expect(await b.waitPinned(pinnedBaseline)).toBe(pinnedBaseline);

    // The retained resolution one millisecond before the boundary is part of
    // the sequence: the phantom identity has only been observed after it.
    await b.advanceTo(mint + DAY - 60_000, session);
    await b.holdAt(mint + DAY - 1);
    const retained = await Promise.all([
      b.ok<{ operation: OperationStatus }>('io_run', {
        session,
        requestId,
        spec: markerSpec(b),
        waitMs: 1_000,
      }),
      b.ok<{ operation: OperationStatus }>('io_run', {
        session,
        requestId,
        spec: markerSpec(b),
        waitMs: 1_000,
      }),
    ]);
    for (const resolution of retained) {
      expect(resolution.operation.operationId).toBe(operation);
    }
    b.release();

    await b.advanceTo(mint + DAY + 1, session);
    await b.holdAt(mint + DAY + 1);
    const unbacked: string[] = [];
    for (let attempt = 0; attempt < 10 && unbacked.length === 0; attempt += 1) {
      const burst = await Promise.all([
        b.call<{ operation: OperationStatus }>('io_run', {
          session,
          requestId,
          spec: markerSpec(b),
          waitMs: 1_000,
        }),
        b.call<{ operation: OperationStatus }>('io_run', {
          session,
          requestId,
          spec: markerSpec(b),
          waitMs: 1_000,
        }),
      ]);
      for (const envelope of burst) {
        if (!envelope.ok) continue;
        const identity = envelope.result.operation.operationId;
        if (identity !== operation) unbacked.push(identity);
      }
      const lookup = await b.ok<{ lookupKind: string }>('io_lookup', {
        requestId,
      });
      if (lookup.lookupKind === 'operation') break;
    }
    // The clause: a caller is never told a start exists that nothing backs.
    expect(unbacked).toEqual([]);
    expect(b.markerBytes()).toBe(1);
    b.release();
  }, 180_000);
});

describe('DED-10.4 an uncertain durable commit is reconciled by identity and never replayed', () => {
  it('case assertions', async () => {
    const root = temporaryRoot('io-ded-uncertain-');
    const at = 1_800_000_000_000;
    let failSync = false;
    const candidate: AdmissionCandidate = {
      requestId: `r1.${at}.${hex()}`,
      kind: 'operation',
      canonicalHash: `sha256:${'b'.repeat(64)}`,
      owner: {
        hostId: 'uncertain-host',
        brokerInstance: 'uncertain-broker',
        sessionId: 's-uncertain',
        generation: 1,
      },
      workerIncarnation: null,
      configVersion: 1,
      lookup: {
        lookupKind: 'operation',
        operation: { operationId: 'op.uncertain' } as never,
      },
      reservations: {},
    };
    const open = (): Promise<DurableAdmissionService> =>
      DurableAdmissionService.open({
        directory: root,
        capacity: {},
        now: () => at,
        monotonicNow: () => 0,
        beforeSync: () => {
          if (failSync) throw new Error('injected durable-write failure');
        },
      });

    const service = await open();
    failSync = true;
    try {
      const decision = await service.admitOrResolve(candidate);
      // Never reported as definitively unadmitted, and never given a start
      // token: the native launch path is only reachable from a durable commit.
      expect(decision.kind).toBe('uncertain');
      if (decision.kind !== 'uncertain') throw new Error('unreachable');
      expect(decision.record).not.toBeNull();
      expect('startToken' in decision).toBe(false);
      expect(decision.error.code).toBe('INTERNAL');
      expect(decision.error.message).not.toBe('');
    } finally {
      failSync = false;
      await service.close();
    }

    // Reconciliation is by retained identity: never an unknown, and never a
    // second admission under the same ID.
    const reopened = await open();
    try {
      const record = await reopened.lookup(candidate.requestId);
      expect(record).not.toBeNull();
      expect(record?.requestId).toBe(candidate.requestId);
      const again = await reopened.admitOrResolve(candidate);
      expect(again.kind).not.toBe('committed');
      expect('startToken' in again).toBe(false);
      if (again.kind === 'retained' || again.kind === 'uncertain') {
        expect(again.record?.requestId).toBe(candidate.requestId);
      }
    } finally {
      await reopened.close();
      fs.rmSync(root, { recursive: true, force: true, maxRetries: 5 });
    }
  }, 60_000);
});

describe('DED-10.5 a cancel observed before native creation prevents the side effect', () => {
  it('case assertions', async () => {
    const b = await broker();
    const session = await b.session();
    const mint = (await b.retryTimestamp()) + 60_000;
    const requestId = idAt(mint);
    const started = await b.run(markerSpec(b), requestId, { waitMs: 1 });
    const operation = started.operation.operationId;
    const cancelled = await b.ok<{ requested: boolean }>('io_cancel', {
      session,
      operation,
    });
    expect(cancelled.requested).toBe(true);
    const terminal = await b.waitStatus(
      operation,
      (status) => status.terminal !== null,
      'DED-10.5 terminal',
    );
    expect(terminal.terminalCause?.kind).toBe('cancelled');
    // The launch barrier either prevented execution or cleaned what it created.
    expect(b.markerBytes()).toBe(0);
    const cleaned = await b.waitStatus(
      operation,
      (status) => status.cleanupComplete,
      'DED-10.5 cleanup',
    );
    expect(cleaned.terminalCause?.kind).toBe('cancelled');
  }, 120_000);
});

describe('DED-10.6 the first terminal cause is immutable', () => {
  it('case assertions', async () => {
    const b = await broker();
    const session = await b.session();

    const firstId = idAt((await b.retryTimestamp()) + 60_000);
    const first = await b.run(markerSpec(b), firstId);
    const firstOp = first.operation.operationId;
    const exited = await b.waitStatus(firstOp, isTerminal, 'DED-10.6 exited');
    expect(exited.terminalCause?.kind).toBe('exited');
    const snapshot = JSON.stringify(exited.terminalCause);
    await b.call('io_cancel', { session, operation: firstOp });
    const afterLateCancel = await b.status(firstOp);
    expect(afterLateCancel.state).toBe(exited.state);
    expect(JSON.stringify(afterLateCancel.terminalCause)).toBe(snapshot);

    const secondId = idAt((await b.retryTimestamp()) + 60_000);
    const second = await b.run(longRunningSpec(3_000), secondId);
    const secondOp = second.operation.operationId;
    await b.waitStatus(
      secondOp,
      (status) => status.startedAt !== null,
      'DED-10.6 started',
    );
    await b.ok('io_cancel', { session, operation: secondOp });
    const cancelled = await b.waitStatus(
      secondOp,
      isTerminal,
      'DED-10.6 cancelled and settled',
    );
    expect(cancelled.terminalCause?.kind).toBe('cancelled');
    const cancelledSnapshot = JSON.stringify(cancelled.terminalCause);
    await new Promise((resolve) => setTimeout(resolve, 3_500));
    const afterLateExit = await b.status(secondOp);
    expect(afterLateExit.terminalCause?.kind).toBe('cancelled');
    expect(JSON.stringify(afterLateExit.terminalCause)).toBe(cancelledSnapshot);
    expect(afterLateExit.state).toBe(cancelled.state);
  }, 180_000);
});

describe('DED-10.7 reservations are released exactly once and reconstructed after a restart', () => {
  it('case assertions', async () => {
    const b = await broker();
    const baseline = await b.diagnostics();
    const mint = (await b.retryTimestamp()) + 60_000;
    const requestId = idAt(mint);
    const started = await b.run(longRunningSpec(30_000), requestId);
    const operation = started.operation.operationId;
    await b.waitStatus(
      operation,
      (status) => status.startedAt !== null,
      'DED-10.7 started',
    );
    expect(usedTotal(await b.diagnostics())).toBeGreaterThan(
      usedTotal(baseline),
    );

    // A restart settles owned work and releases its capacity exactly once.
    await b.restart();
    const settled = await b.diagnostics();
    expect(settled.reservations[RESERVATION_KEY] ?? 0).toBe(0);
    for (const used of Object.values(settled.reservations)) {
      expect(used).toBeGreaterThanOrEqual(0);
    }
    const retained = await b.ok<{
      lookupKind: string;
      operation?: OperationStatus;
    }>('io_lookup', { requestId });
    expect(retained.lookupKind).toBe('operation');
    expect(retained.operation?.terminal).not.toBeNull();

    // A second restart releases nothing twice.
    await b.restart();
    expect((await b.diagnostics()).reservations).toEqual(settled.reservations);

    // A reservation persisted by one instance is reconstructed exactly once by
    // the next instance that opens the same installation. The tool surface has
    // no abrupt-stop seam (a graceful restart settles owned work), so this half
    // is taken at the documented durable-service seam.
    const root = temporaryRoot('io-ded-reserve-');
    const at = 1_800_000_000_000;
    const capacity = { [RESERVATION_KEY]: 4 };
    const candidate: AdmissionCandidate = {
      requestId: `r1.${at}.${hex()}`,
      kind: 'operation',
      canonicalHash: `sha256:${'c'.repeat(64)}`,
      owner: {
        hostId: 'reserve-host',
        brokerInstance: 'reserve-broker',
        sessionId: 's-reserve',
        generation: 1,
      },
      workerIncarnation: null,
      configVersion: 1,
      lookup: {
        lookupKind: 'operation',
        operation: { operationId: 'op.reserve' } as never,
      },
      reservations: { [RESERVATION_KEY]: 1 },
    };
    const openService = (): Promise<DurableAdmissionService> =>
      DurableAdmissionService.open({
        directory: root,
        capacity,
        now: () => at,
        monotonicNow: () => 0,
      });
    const first = await openService();
    const decision = await first.admitOrResolve(candidate);
    expect(decision.kind).toBe('committed');
    expect(first.diagnostics().reservations[RESERVATION_KEY]).toBe(1);
    await first.close();

    const second = await openService();
    try {
      expect(second.diagnostics().reservations[RESERVATION_KEY]).toBe(1);
      await second.close();
      const third = await openService();
      try {
        expect(third.diagnostics().reservations[RESERVATION_KEY]).toBe(1);
      } finally {
        await third.close();
      }
    } finally {
      fs.rmSync(root, {
        recursive: true,
        force: true,
        maxRetries: 5,
        retryDelay: 100,
      });
    }
  }, 180_000);
});

describe('DED-10.8 generation and incarnation checks precede retained lookup, which stays read-only', () => {
  it('case assertions', async () => {
    const b = await broker();
    const session = await b.session();
    const pinnedBaseline = (await b.diagnostics()).pinned;
    const mint = (await b.retryTimestamp()) + 60_000;
    const requestId = idAt(mint);
    const started = await b.run(markerSpec(b), requestId);
    const operation = started.operation.operationId;
    await b.waitStatus(operation, isTerminal, 'DED-10.8 terminal');
    await b.settleAdmission(pinnedBaseline);
    const launches = b.markerBytes();

    const reset = await b.call<unknown>('js_reset', { session });
    expect(reset.ok).toBe(true);

    const staleExecution = await b.refused('io_run', {
      session,
      requestId: idAt((await b.retryTimestamp()) + 60_000),
      spec: markerSpec(b),
      waitMs: 1_000,
    });
    expect(staleExecution.code).toBe('SESSION_GENERATION_STALE');
    expect(b.markerBytes()).toBe(launches);

    // io_lookup is ID-only and unfenced: it reports the retained record.
    const lookup = await b.ok<{ lookupKind: string }>('io_lookup', {
      requestId,
    });
    expect(lookup.lookupKind).toBe('operation');
    expect(b.markerBytes()).toBe(launches);

    // session_list is the inventory exception: it addresses no individual
    // session handle and executes nothing.
    const listed = await b.ok<{ sessions: unknown[] }>('session_list', {});
    expect(listed.sessions.length).toBeGreaterThanOrEqual(1);
    expect(b.markerBytes()).toBe(launches);
  }, 120_000);
});
