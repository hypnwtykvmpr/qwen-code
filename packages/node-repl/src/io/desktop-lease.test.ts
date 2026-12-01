/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

import { describe, expect, it } from 'vitest';

import { DesktopLeaseCoordinator, desktopLockScope } from './desktop-lease.js';
import type { DesktopCaller } from './desktop-lease.js';
import type { CapabilitySet } from './types.js';
import { CAPABILITY_NAMES } from './types.js';

const alice: DesktopCaller = { sessionId: 's-a', generation: 3 };
const bob: DesktopCaller = { sessionId: 's-b', generation: 3 };

function capabilities(on = false): CapabilitySet {
  const features = {} as CapabilitySet['features'];
  for (const name of CAPABILITY_NAMES)
    features[name] =
      on && name === 'io.desktop.input'
        ? { supported: true }
        : { supported: false, reason: 'not-implemented' };
  return { features };
}

function setup(on = false) {
  let clock = 1_000;
  const coordinator = new DesktopLeaseCoordinator({
    hostId: 'host',
    brokerInstance: 'broker',
    now: () => clock,
    wallClock: () => new Date(1_700_000_000_000 + clock),
    capabilities: () => capabilities(on),
  });
  return {
    coordinator,
    advance: (ms: number) => {
      clock += ms;
    },
  };
}

async function held(caller = alice, on = false) {
  const runtime = setup(on);
  const lease = await runtime.coordinator.acquire({
    requestId: 'req-1',
    caller,
  });
  if (!lease.ok) throw new Error('expected a lease');
  return { ...runtime, lease: lease.value };
}

describe('desktop lease coordinator', () => {
  it('is exclusive and refuses every mutation from a non-holder', async () => {
    const { coordinator, lease } = await held();
    expect(
      await coordinator.acquire({ requestId: 'req-2', caller: bob }),
    ).toMatchObject({ ok: false, error: { code: 'ENDPOINT_BUSY' } });
    expect(
      await coordinator.release({ leaseId: lease.leaseId, caller: bob }),
    ).toMatchObject({ ok: false, error: { code: 'OPERATION_NOT_OWNED' } });
    expect(
      coordinator.renew({ leaseId: lease.leaseId, caller: bob, aheadMs: 10 }),
    ).toMatchObject({ ok: false, error: { code: 'OPERATION_NOT_OWNED' } });
    expect(
      await coordinator.handoff({
        leaseId: lease.leaseId,
        caller: bob,
        toSession: 's-b',
        toGeneration: 4,
        requestId: 'h-1',
      }),
    ).toMatchObject({ ok: false, error: { code: 'OPERATION_NOT_OWNED' } });
    expect(
      await coordinator.pause({ requestId: 'p-1', caller: bob }),
    ).toMatchObject({ ok: false, error: { code: 'OPERATION_NOT_OWNED' } });
    expect(
      await coordinator.release({ leaseId: lease.leaseId, caller: alice }),
    ).toMatchObject({ ok: true, value: { quiesced: true } });
  });

  it('distinguishes a stale generation from a foreign session', async () => {
    const { coordinator, lease } = await held();
    const stale: DesktopCaller = { sessionId: 's-a', generation: 2 };
    expect(
      await coordinator.release({ leaseId: lease.leaseId, caller: stale }),
    ).toMatchObject({
      ok: false,
      error: { code: 'SESSION_GENERATION_STALE' },
    });
  });

  it('never exposes a usable leaseId to a non-holder', async () => {
    const { coordinator, lease } = await held();
    const mine = coordinator.status({ caller: alice });
    expect(mine.ok && mine.value.holder?.leaseId).toBe(lease.leaseId);
    const theirs = coordinator.status({ caller: bob });
    expect(theirs.ok && theirs.value).toMatchObject({
      state: 'held',
      holder: { leaseId: '', owner: { sessionId: 's-a' } },
    });
    expect(
      await coordinator.release({ leaseId: '', caller: bob }),
    ).toMatchObject({ ok: false, error: { code: 'ARGUMENT_INVALID' } });
  });

  it('keys replay by owner and kind in one shared namespace', async () => {
    const { coordinator, lease } = await held();
    const replay = await coordinator.acquire({
      requestId: 'req-1',
      caller: alice,
    });
    expect(replay.ok && replay.value.leaseId).toBe(lease.leaseId);
    expect(
      await coordinator.acquire({ requestId: 'req-1', caller: bob }),
    ).toMatchObject({ ok: false, error: { code: 'REQUEST_CONFLICT' } });
    expect(
      await coordinator.pause({ requestId: 'req-1', caller: alice }),
    ).toMatchObject({ ok: false, error: { code: 'REQUEST_CONFLICT' } });
    expect(
      await coordinator.acquire({
        requestId: 'req-1',
        caller: { sessionId: 's-a', generation: 4 },
      }),
    ).toMatchObject({ ok: false, error: { code: 'REQUEST_CONFLICT' } });
  });

  it('replays a successful handoff idempotently before requiring the old lease', async () => {
    const { coordinator, lease } = await held();
    const first = await coordinator.handoff({
      leaseId: lease.leaseId,
      caller: alice,
      toSession: 's-b',
      toGeneration: 4,
      requestId: 'h-1',
    });
    expect(first.ok).toBe(true);
    if (!first.ok) return;
    const replay = await coordinator.handoff({
      leaseId: lease.leaseId,
      caller: alice,
      toSession: 's-b',
      toGeneration: 4,
      requestId: 'h-1',
    });
    expect(replay.ok && replay.value.leaseId).toBe(first.value.leaseId);
    expect(
      await coordinator.handoff({
        leaseId: lease.leaseId,
        caller: alice,
        toSession: 's-c',
        toGeneration: 4,
        requestId: 'h-1',
      }),
    ).toMatchObject({ ok: false, error: { code: 'REQUEST_CONFLICT' } });
  });

  it('frees only the exact lease an old drain retained', async () => {
    const { coordinator, lease } = await held();
    const firstRelease = await coordinator.release({
      leaseId: lease.leaseId,
      caller: alice,
    });
    expect(firstRelease.ok).toBe(true);
    const fresh = await coordinator.acquire({
      requestId: 'req-9',
      caller: bob,
    });
    expect(fresh.ok).toBe(true);
    // A stale release of the old id must not touch the new holder.
    expect(
      await coordinator.release({ leaseId: lease.leaseId, caller: alice }),
    ).toMatchObject({ ok: false, error: { code: 'OPERATION_NOT_OWNED' } });
    expect(
      coordinator.status({ caller: bob }).ok &&
        coordinator.status({ caller: bob }),
    ).toMatchObject({
      ok: true,
      value: { state: 'held', holder: { owner: { sessionId: 's-b' } } },
    });
  });

  it('fences a predecessor that kept the handed-off lease', async () => {
    const { coordinator, lease } = await held(alice, true);
    const moved = await coordinator.handoff({
      leaseId: lease.leaseId,
      caller: alice,
      toSession: 's-b',
      toGeneration: 3,
      requestId: 'h-1',
    });
    if (!moved.ok) throw new Error('expected a handoff');
    // The predecessor kernel still carries the successor's lease value, so an
    // action it admits must be refused rather than charged to the successor.
    expect(
      coordinator.admitAction({
        leaseId: moved.value.leaseId,
        caller: alice,
        capability: 'io.desktop.input',
      }),
    ).toMatchObject({ ok: false, error: { code: 'OPERATION_NOT_OWNED' } });
    expect(
      coordinator.admitAction({
        leaseId: moved.value.leaseId,
        caller: bob,
        capability: 'io.desktop.input',
      }).ok,
    ).toBe(true);
    // A predecessor settle must not release the successor's in-flight action.
    expect(
      coordinator.settleAction({ leaseId: moved.value.leaseId, caller: alice }),
    ).toBe(false);
    expect(coordinator.status({ caller: bob })).toMatchObject({
      ok: true,
      value: { inFlightActions: 1 },
    });
    expect(
      coordinator.settleAction({ leaseId: moved.value.leaseId, caller: bob }),
    ).toBe(true);
    expect(coordinator.status({ caller: bob })).toMatchObject({
      ok: true,
      value: { inFlightActions: 0 },
    });
  });

  it('refuses admission while a drain runs', async () => {
    const { coordinator, lease } = await held(alice, true);
    expect(
      coordinator.admitAction({
        leaseId: lease.leaseId,
        caller: alice,
        capability: 'io.desktop.input',
      }).ok,
    ).toBe(true);
    const releasing = coordinator.release({
      leaseId: lease.leaseId,
      caller: alice,
      quiesce: true,
    });
    await new Promise((resolve) => setTimeout(resolve, 5));
    expect(
      coordinator.admitAction({
        leaseId: lease.leaseId,
        caller: alice,
        capability: 'io.desktop.input',
      }),
    ).toMatchObject({ ok: false, error: { code: 'ENDPOINT_BUSY' } });
    coordinator.settleAction({ leaseId: lease.leaseId, caller: alice });
    await expect(releasing).resolves.toMatchObject({ ok: true });
  });

  it('settles abandoned actions and quarantines instead of wedging', async () => {
    const { coordinator, lease } = await held(alice, true);
    coordinator.admitAction({
      leaseId: lease.leaseId,
      caller: alice,
      capability: 'io.desktop.input',
    });
    coordinator.abandonActions({ leaseId: lease.leaseId, count: 1 });
    expect(coordinator.status({ caller: alice })).toMatchObject({
      ok: true,
      value: { state: 'uncertain', inFlightActions: 0 },
    });
    expect(
      coordinator.admitAction({
        leaseId: lease.leaseId,
        caller: alice,
        capability: 'io.desktop.input',
      }),
    ).toMatchObject({ ok: false, error: { code: 'ENDPOINT_BUSY' } });
    expect(
      await coordinator.release({ leaseId: lease.leaseId, caller: alice }),
    ).toMatchObject({ ok: true });
  });

  it('caps renewal, lapses on expiry and wakes a waiter', async () => {
    const { coordinator, lease, advance } = await held();
    expect(
      coordinator.renew({
        leaseId: lease.leaseId,
        caller: alice,
        aheadMs: 120_001,
      }),
    ).toMatchObject({
      ok: false,
      error: { code: 'ARGUMENT_INVALID', dimension: 'aheadMs' },
    });
    const waiting = coordinator.acquire({
      requestId: 'req-w',
      caller: bob,
      deadlineMs: 60_000,
    });
    advance(60_001);
    const woken = await waiting;
    expect(woken.ok).toBe(true);
    expect(coordinator.status({ caller: bob })).toMatchObject({
      ok: true,
      value: { state: 'held', holder: { owner: { sessionId: 's-b' } } },
    });
  });

  it('refuses admission without a live lease or the capability', async () => {
    const { coordinator, lease } = await held();
    expect(
      coordinator.admitAction({
        leaseId: lease.leaseId,
        caller: alice,
        capability: 'io.desktop.input',
      }),
    ).toMatchObject({
      ok: false,
      error: {
        code: 'CAPABILITY_UNAVAILABLE',
        capability: 'io.desktop.input',
      },
    });
    expect(
      coordinator.admitAction({
        leaseId: 'lease.unknown',
        caller: alice,
        capability: 'io.desktop.input',
      }),
    ).toMatchObject({ ok: false, error: { code: 'OPERATION_NOT_OWNED' } });
    expect(
      coordinator.admitAction({
        leaseId: lease.leaseId,
        caller: bob,
        capability: 'io.desktop.input',
      }),
    ).toMatchObject({ ok: false, error: { code: 'OPERATION_NOT_OWNED' } });
  });
});

describe('desktop lease with a native lock', () => {
  const makeLock = (outcome: Record<string, unknown>) => {
    const calls: string[] = [];
    return {
      calls,
      lock: {
        acquire: () => {
          calls.push('acquire');
          return outcome as never;
        },
        status: () => ({ ok: true, state: 'free', holder: null }) as never,
        release: () => {
          calls.push('release');
          return { ok: true, released: true } as never;
        },
      },
    };
  };
  const build = (lock: never) =>
    new DesktopLeaseCoordinator({
      hostId: 'host',
      brokerInstance: 'broker',
      now: () => 1000,
      wallClock: () => new Date(1_700_000_000_000),
      capabilities: () => capabilities(),
      lock,
    });
  it('uses the lock epoch and releases on release and pause', async () => {
    const fake = makeLock({
      ok: true,
      acquired: true,
      epoch: 7,
      prior: { state: 'absent' },
    });
    const coordinator = build(fake.lock as never);
    const lease = await coordinator.acquire({ requestId: 'r1', caller: alice });
    if (!lease.ok) throw new Error('expected lease');
    expect(lease.value.epoch).toBe('lock.7');
    expect(coordinator.status({ caller: alice })).toMatchObject({
      value: { epoch: 'lock.7' },
    });
    await coordinator.release({ leaseId: lease.value.leaseId, caller: alice });
    expect(fake.calls).toEqual(['acquire', 'release']);
    const again = await coordinator.acquire({ requestId: 'r2', caller: alice });
    if (!again.ok) throw new Error('expected lease');
    await coordinator.pause({ requestId: 'p1', caller: alice });
    expect(fake.calls.filter((c) => c === 'release')).toHaveLength(2);
  });
  it('refuses a busy lock with the holder and grants nothing', async () => {
    const fake = makeLock({
      ok: true,
      acquired: false,
      holder: { sessionId: 's-x', generation: 9 },
    });
    const coordinator = build(fake.lock as never);
    expect(
      await coordinator.acquire({ requestId: 'r1', caller: alice }),
    ).toMatchObject({
      ok: false,
      error: {
        code: 'ENDPOINT_BUSY',
        message: expect.stringContaining('s-x#9'),
      },
    });
    expect(coordinator.status({ caller: alice })).toMatchObject({
      value: { state: 'free' },
    });
  });
  it('reports an abandoned prior holder with unknown in flight', async () => {
    const fake = makeLock({
      ok: true,
      acquired: true,
      epoch: 3,
      prior: {
        state: 'known',
        left: 'abandoned',
        holder: {
          pid: 10,
          hostId: 'h',
          brokerInstance: 'b',
          sessionId: 's-z',
          generation: 2,
          acquiredAtWallMs: 1,
        },
      },
    });
    const coordinator = build(fake.lock as never);
    const lease = await coordinator.acquire({ requestId: 'r1', caller: alice });
    if (!lease.ok) throw new Error('expected lease');
    expect(lease.value.previousHolder).toMatchObject({
      left: 'abandoned',
      inFlight: 'unknown',
      identity: {
        pid: 10,
        hostId: 'h',
        brokerInstance: 'b',
        sessionId: 's-z',
        generation: 2,
        acquiredAt: expect.any(String),
      },
    });
    expect(coordinator.status({ caller: alice })).toMatchObject({
      value: { previousHolder: { left: 'abandoned' } },
    });
  });
  it('keeps the lock across an in-process handoff', async () => {
    const fake = makeLock({
      ok: true,
      acquired: true,
      epoch: 4,
      prior: { state: 'absent' },
    });
    const coordinator = build(fake.lock as never);
    const lease = await coordinator.acquire({ requestId: 'r1', caller: alice });
    if (!lease.ok) throw new Error('expected lease');
    const moved = await coordinator.handoff({
      leaseId: lease.value.leaseId,
      caller: alice,
      toSession: 's-b',
      toGeneration: 4,
      requestId: 'h1',
    });
    expect(moved.ok).toBe(true);
    expect(fake.calls).toEqual(['acquire']);
    expect(coordinator.status({ caller: bob })).toMatchObject({
      value: { holder: { owner: { sessionId: 's-b' } } },
    });
  });
});

describe('desktop lease handoff record', () => {
  const build = (lock: never) =>
    new DesktopLeaseCoordinator({
      hostId: 'host',
      brokerInstance: 'broker',
      now: () => 1000,
      wallClock: () => new Date(1_700_000_000_000),
      capabilities: () => capabilities(),
      lock,
    });
  const makeLock = (handoff: (...args: unknown[]) => unknown) => {
    const calls: unknown[][] = [];
    return {
      calls,
      lock: {
        acquire: () => ({
          ok: true,
          acquired: true,
          epoch: 4,
          prior: { state: 'absent' },
        }),
        status: () => ({ ok: true, state: 'free', holder: null }),
        release: () => ({ ok: true, released: true }),
        handoff: (...args: unknown[]) => {
          calls.push(args);
          return handoff(...args);
        },
      },
    };
  };
  const moved = (
    coordinator: DesktopLeaseCoordinator,
    leaseId: string,
    caller: DesktopCaller,
    toSession: string,
    toGeneration: number,
    requestId: string,
  ) =>
    coordinator.handoff({
      leaseId,
      caller,
      toSession,
      toGeneration,
      requestId,
    });

  it('rewrites the record for the successor and keeps one lock epoch base', async () => {
    const fake = makeLock(() => ({
      ok: true,
      handedOff: true,
      epoch: 4,
      holder: {},
    }));
    const coordinator = build(fake.lock as never);
    const lease = await coordinator.acquire({ requestId: 'r1', caller: alice });
    if (!lease.ok) throw new Error('expected lease');
    const first = await moved(
      coordinator,
      lease.value.leaseId,
      alice,
      's-b',
      4,
      'h1',
    );
    if (!first.ok) throw new Error('expected handoff');
    expect(first.value.epoch).toBe('lock.4.h1');
    expect(fake.calls[0]).toEqual([
      's-b',
      'host',
      'broker',
      4,
      first.value.leaseId,
      expect.any(Number),
    ]);
    const second = await moved(
      coordinator,
      first.value.leaseId,
      { sessionId: 's-b', generation: 4 },
      's-c',
      5,
      'h2',
    );
    if (!second.ok) throw new Error('expected handoff');
    // The base is the lock epoch, so handoffs do not accumulate segments.
    expect(second.value.epoch).toBe('lock.4.h2');
    expect(fake.calls[1]?.[4]).toBe(second.value.leaseId);
  });

  it('keeps the predecessor when the native record rewrite is refused', async () => {
    const fake = makeLock(() => ({
      ok: false,
      code: 'HANDLE_OPERATION_FAILED',
      message: 'replace holder record failed with code 5',
    }));
    const coordinator = build(fake.lock as never);
    const lease = await coordinator.acquire({ requestId: 'r1', caller: alice });
    if (!lease.ok) throw new Error('expected lease');
    expect(
      await moved(coordinator, lease.value.leaseId, alice, 's-b', 4, 'h1'),
    ).toMatchObject({
      ok: false,
      error: {
        code: 'CAPABILITY_UNAVAILABLE',
        capability: 'io.desktop.lease',
        certainty: 'uncertain',
      },
    });
    expect(coordinator.status({ caller: alice })).toMatchObject({
      ok: true,
      value: {
        state: 'held',
        holder: { leaseId: lease.value.leaseId, owner: { sessionId: 's-a' } },
      },
    });
  });

  it('refuses a throwing rewrite without losing the predecessor', async () => {
    const fake = makeLock(() => {
      throw new Error('locked by another thread');
    });
    const coordinator = build(fake.lock as never);
    const lease = await coordinator.acquire({ requestId: 'r1', caller: alice });
    if (!lease.ok) throw new Error('expected lease');
    expect(
      await moved(coordinator, lease.value.leaseId, alice, 's-b', 4, 'h1'),
    ).toMatchObject({
      ok: false,
      error: { code: 'CAPABILITY_UNAVAILABLE' },
    });
    expect(coordinator.status({ caller: alice })).toMatchObject({
      ok: true,
      value: { holder: { leaseId: lease.value.leaseId } },
    });
  });

  it('refuses a handoff across a changed login or display', async () => {
    let identity = { loginSession: 'L1', display: 'D1' };
    let rewrites = 0;
    const lock = {
      acquire: () => ({
        ok: true,
        acquired: true,
        epoch: 4,
        prior: { state: 'absent' },
        loginSession: 'L1',
        display: 'D1',
      }),
      status: () => ({ ok: true, state: 'free', holder: null }),
      release: () => ({ ok: true, released: true }),
      handoff: () => {
        rewrites += 1;
        return { ok: true, handedOff: true, epoch: 4, holder: {} };
      },
      identity: () => ({ ok: true, ...identity }),
    };
    const coordinator = build(lock as never);
    const lease = await coordinator.acquire({ requestId: 'r1', caller: alice });
    if (!lease.ok) throw new Error('expected lease');
    identity = { loginSession: 'L1', display: 'D2' };
    expect(
      await moved(coordinator, lease.value.leaseId, alice, 's-b', 4, 'h1'),
    ).toMatchObject({
      ok: false,
      error: { code: 'CAPABILITY_UNAVAILABLE', certainty: 'proved' },
    });
    expect(rewrites).toBe(0);
    expect(coordinator.status({ caller: alice })).toMatchObject({
      ok: true,
      value: { state: 'held', holder: { leaseId: lease.value.leaseId } },
    });

    // Back on the acquiring display, the same lease can hand over.
    identity = { loginSession: 'L1', display: 'D1' };
    const done = await moved(
      coordinator,
      lease.value.leaseId,
      alice,
      's-b',
      4,
      'h2',
    );
    if (!done.ok) throw new Error('expected handoff');
    expect(done.value.epoch).toBe('lock.4.h1');
    expect(rewrites).toBe(1);
  });

  it('hands off without the export using the recorded lock epoch', async () => {
    const fake = makeLock(() => ({ ok: true, handedOff: true, epoch: 4 }));
    const coordinator = new DesktopLeaseCoordinator({
      hostId: 'host',
      brokerInstance: 'broker',
      now: () => 1000,
      wallClock: () => new Date(1_700_000_000_000),
      capabilities: () => capabilities(),
      lock: {
        acquire: fake.lock.acquire,
        status: fake.lock.status,
        release: fake.lock.release,
      } as never,
    });
    const lease = await coordinator.acquire({ requestId: 'r1', caller: alice });
    if (!lease.ok) throw new Error('expected lease');
    const result = await moved(
      coordinator,
      lease.value.leaseId,
      alice,
      's-b',
      4,
      'h1',
    );
    if (!result.ok) throw new Error('expected handoff');
    expect(result.value.epoch).toBe('lock.4.h1');
    // The older addon has no export, so no record rewrite is attempted.
    expect(fake.calls).toHaveLength(0);
  });
});

describe('desktop lease corrections C1-C5', () => {
  const build = (lock?: never) =>
    new DesktopLeaseCoordinator({
      hostId: 'host',
      brokerInstance: 'broker',
      now: () => 1000,
      wallClock: () => new Date(1_700_000_000_000),
      capabilities: () => capabilities(),
      ...(lock === undefined ? {} : { lock }),
    });
  it('C1: a no-lock handoff bumps the epoch and clears the expiry timer', async () => {
    const coordinator = build();
    const lease = await coordinator.acquire({ requestId: 'r1', caller: alice });
    if (!lease.ok) throw new Error('expected lease');
    const before = coordinator.status({ caller: alice });
    const moved = await coordinator.handoff({
      leaseId: lease.value.leaseId,
      caller: alice,
      toSession: 's-b',
      toGeneration: 4,
      requestId: 'h1',
    });
    expect(moved.ok).toBe(true);
    const after = coordinator.status({ caller: bob });
    expect(before.ok && after.ok && after.value.epoch).not.toBe(
      before.ok && before.value.epoch,
    );
    expect(
      (coordinator as unknown as { expiryTimer: unknown }).expiryTimer,
    ).not.toBeNull();
  });
  it('C2: a lock handoff keeps the lock epoch as its base and stays distinct', async () => {
    const lock = {
      acquire: () => ({
        ok: true,
        acquired: true,
        epoch: 4,
        prior: { state: 'absent' },
      }),
      status: () => ({ ok: true, state: 'free', holder: null }),
      release: () => ({ ok: true, released: true }),
    };
    const coordinator = build(lock as never);
    const lease = await coordinator.acquire({ requestId: 'r1', caller: alice });
    if (!lease.ok) throw new Error('expected lease');
    const moved = await coordinator.handoff({
      leaseId: lease.value.leaseId,
      caller: alice,
      toSession: 's-b',
      toGeneration: 4,
      requestId: 'h1',
    });
    if (!moved.ok) throw new Error('expected handoff');
    expect(moved.value.epoch.startsWith('lock.4.h')).toBe(true);
    expect(moved.value.epoch).not.toBe(lease.value.epoch);
  });
  it('C4: a partial prior holder yields a null identity', async () => {
    const lock = {
      acquire: () => ({
        ok: true,
        acquired: true,
        epoch: 1,
        prior: { state: 'known', left: 'abandoned', holder: { pid: 3 } },
      }),
      status: () => ({ ok: true, state: 'free', holder: null }),
      release: () => ({ ok: true, released: true }),
    };
    const coordinator = build(lock as never);
    const lease = await coordinator.acquire({ requestId: 'r1', caller: alice });
    if (!lease.ok) throw new Error('expected lease');
    expect(lease.value.previousHolder).toEqual({
      identity: null,
      left: 'abandoned',
      inFlight: 'unknown',
    });
  });
  it('C5: pause and release complete when the native release throws', async () => {
    const lock = {
      acquire: () => ({
        ok: true,
        acquired: true,
        epoch: 2,
        prior: { state: 'absent' },
      }),
      status: () => ({ ok: true, state: 'free', holder: null }),
      release: () => {
        throw new Error('locked by another thread');
      },
    };
    const coordinator = build(lock as never);
    const first = await coordinator.acquire({ requestId: 'r1', caller: alice });
    if (!first.ok) throw new Error('expected lease');
    await expect(
      coordinator.release({ leaseId: first.value.leaseId, caller: alice }),
    ).resolves.toMatchObject({ ok: true });
    expect(coordinator.status({ caller: alice })).toMatchObject({
      value: { state: 'free' },
    });
    const second = await coordinator.acquire({
      requestId: 'r2',
      caller: alice,
    });
    if (!second.ok) throw new Error('expected lease');
    await expect(
      coordinator.pause({ requestId: 'p1', caller: alice }),
    ).resolves.toMatchObject({ ok: true });
    expect(coordinator.status({ caller: alice })).toMatchObject({
      value: { state: 'free' },
    });
  });
});

describe('desktop lease cancellation and carried uncertainty', () => {
  it('never grants a waiter whose request was cancelled', async () => {
    const { coordinator, lease } = await held();
    const controller = new AbortController();
    const waiting = coordinator.acquire({
      requestId: 'req-w',
      caller: bob,
      deadlineMs: 60_000,
      signal: controller.signal,
    });
    expect(coordinator.status({ caller: alice })).toMatchObject({
      value: { waiters: 1 },
    });
    controller.abort();
    expect(await waiting).toMatchObject({
      ok: false,
      error: { code: 'DEADLINE_EXPIRED' },
    });
    expect(coordinator.status({ caller: alice })).toMatchObject({
      value: { waiters: 0 },
    });
    await coordinator.release({ leaseId: lease.leaseId, caller: alice });
    expect(coordinator.status({ caller: bob })).toMatchObject({
      value: { state: 'free', holder: null },
    });
    expect(
      await coordinator.acquire({
        requestId: 'req-late',
        caller: bob,
        signal: controller.signal,
      }),
    ).toMatchObject({ ok: false, error: { code: 'DEADLINE_EXPIRED' } });
  });

  it('tells the next holder an abandoned predecessor left quiescence unknown', async () => {
    const { coordinator, lease, advance } = await held(alice, true);
    coordinator.admitAction({
      leaseId: lease.leaseId,
      caller: alice,
      capability: 'io.desktop.input',
    });
    coordinator.abandonActions({ leaseId: lease.leaseId, count: 1 });
    advance(30_001);
    const next = await coordinator.acquire({ requestId: 'req-2', caller: bob });
    if (!next.ok) throw new Error('expected a lease');
    expect(next.value.previousHolder).toEqual({
      identity: {
        pid: process.pid,
        hostId: 'host',
        brokerInstance: 'broker',
        sessionId: 's-a',
        generation: 3,
        acquiredAt: lease.acquiredAt,
      },
      left: 'abandoned',
      inFlight: 'unknown',
    });
    expect(coordinator.status({ caller: bob })).toMatchObject({
      value: { state: 'uncertain' },
    });
    expect(
      coordinator.admitAction({
        leaseId: next.value.leaseId,
        caller: bob,
        capability: 'io.desktop.input',
      }),
    ).toMatchObject({
      ok: false,
      error: { code: 'ENDPOINT_BUSY', certainty: 'uncertain' },
    });
    // The report is delivered once; a fresh acquisition after release is clean.
    await coordinator.release({ leaseId: next.value.leaseId, caller: bob });
    const clean = await coordinator.acquire({
      requestId: 'req-3',
      caller: bob,
    });
    if (!clean.ok) throw new Error('expected a lease');
    expect(clean.value.previousHolder).toBeUndefined();
    expect(
      coordinator.admitAction({
        leaseId: clean.value.leaseId,
        caller: bob,
        capability: 'io.desktop.input',
      }),
    ).toMatchObject({ ok: true });
  });

  it('carries the uncertainty through a release by the abandoned holder', async () => {
    const { coordinator, lease } = await held(alice, true);
    coordinator.admitAction({
      leaseId: lease.leaseId,
      caller: alice,
      capability: 'io.desktop.input',
    });
    coordinator.abandonActions({ leaseId: lease.leaseId, count: 1 });
    await coordinator.release({ leaseId: lease.leaseId, caller: alice });
    const next = await coordinator.acquire({ requestId: 'req-2', caller: bob });
    expect(next).toMatchObject({
      ok: true,
      value: { previousHolder: { left: 'abandoned', inFlight: 'unknown' } },
    });
  });

  it('quarantines a lease taken over a lock holder that abandoned its actions', async () => {
    const coordinator = new DesktopLeaseCoordinator({
      hostId: 'host',
      brokerInstance: 'broker',
      now: () => 1_000,
      capabilities: () => capabilities(true),
      lock: {
        acquire: () =>
          ({
            ok: true,
            acquired: true,
            epoch: 5,
            prior: { state: 'known', left: 'abandoned', holder: { pid: 7 } },
          }) as never,
        status: () => ({ ok: true, state: 'free', holder: null }) as never,
        release: () => ({ ok: true, released: true }) as never,
      },
    });
    const lease = await coordinator.acquire({ requestId: 'r', caller: alice });
    if (!lease.ok) throw new Error('expected a lease');
    expect(lease.value.previousHolder).toMatchObject({ inFlight: 'unknown' });
    expect(
      coordinator.admitAction({
        leaseId: lease.value.leaseId,
        caller: alice,
        capability: 'io.desktop.input',
      }),
    ).toMatchObject({
      ok: false,
      error: { code: 'ENDPOINT_BUSY', certainty: 'uncertain' },
    });
    coordinator.dispose();
  });

  it('admits through the gate predicate while the report stays unsupported', async () => {
    const coordinator = new DesktopLeaseCoordinator({
      hostId: 'host',
      brokerInstance: 'broker',
      now: () => 1_000,
      capabilities: () => capabilities(false),
      admits: (name) => name === 'io.desktop.input',
    });
    const lease = await coordinator.acquire({ requestId: 'r', caller: alice });
    if (!lease.ok) throw new Error('expected a lease');
    expect(
      coordinator.admitAction({
        leaseId: lease.value.leaseId,
        caller: alice,
        capability: 'io.desktop.input',
      }),
    ).toMatchObject({ ok: true });
    expect(
      coordinator.admitAction({
        leaseId: lease.value.leaseId,
        caller: alice,
        capability: 'io.desktop.screenshot',
      }),
    ).toMatchObject({
      ok: false,
      error: {
        code: 'CAPABILITY_UNAVAILABLE',
        capability: 'io.desktop.screenshot',
      },
    });
    coordinator.dispose();
  });
});

describe('desktop lease observations and login identity', () => {
  it('refuses an element reference observed before input outside the lease', async () => {
    const { coordinator, lease } = await held(alice, true);
    const observed = coordinator.admitAction({
      leaseId: lease.leaseId,
      caller: alice,
      capability: 'io.desktop.input',
    });
    if (!observed.ok) throw new Error('expected admission');
    coordinator.settleAction({ leaseId: lease.leaseId, caller: alice });
    const generation = observed.value.observation;
    expect(
      coordinator.admitAction({
        leaseId: lease.leaseId,
        caller: alice,
        capability: 'io.desktop.input',
        observation: generation,
      }),
    ).toMatchObject({ ok: true });
    coordinator.settleAction({ leaseId: lease.leaseId, caller: alice });
    coordinator.noteExternalInput({ source: 'legacy' });
    expect(
      coordinator.admitAction({
        leaseId: lease.leaseId,
        caller: alice,
        capability: 'io.desktop.input',
        observation: generation,
      }),
    ).toMatchObject({
      ok: false,
      error: {
        code: 'ARGUMENT_INVALID',
        dimension: 'element',
        message: expect.stringContaining(
          'Legacy input outside the desktop lease',
        ),
      },
    });
    expect(coordinator.status({ caller: alice })).toMatchObject({
      value: { state: 'held', inFlightActions: 0 },
    });
  });

  it('keys the lock scope by an injected login identity only', () => {
    expect(desktopLockScope('scope')).toBe('scope');
    expect(desktopLockScope('scope', { loginSession: '7', display: '' })).toBe(
      'scope_login-7',
    );
    expect(
      desktopLockScope('scope', { loginSession: 'a b', display: ':0.1' }),
    ).toBe('scope_login-a-b_display--0-1');
  });

  it('acquires under the injected identity and refuses a handoff after it changes', async () => {
    const scopes: string[] = [];
    let login = 'login-a';
    const coordinator = new DesktopLeaseCoordinator({
      hostId: 'host',
      brokerInstance: 'broker',
      now: () => 1_000,
      capabilities: () => capabilities(true),
      lockScope: 'base',
      identitySource: () => ({ loginSession: login, display: '' }),
      lock: {
        acquire: (scope: string) => {
          scopes.push(scope);
          return {
            ok: true,
            acquired: true,
            epoch: 1,
            prior: { state: 'absent' },
          };
        },
        status: () => ({ ok: true, state: 'free', holder: null }),
        release: () => ({ ok: true, released: true }),
      } as never,
    });
    const lease = await coordinator.acquire({ requestId: 'r', caller: alice });
    if (!lease.ok) throw new Error('expected a lease');
    expect(scopes).toEqual(['base_login-login-a']);
    login = 'login-b';
    expect(
      await coordinator.handoff({
        leaseId: lease.value.leaseId,
        caller: alice,
        toSession: 's-b',
        toGeneration: 3,
        requestId: 'h',
      }),
    ).toMatchObject({
      ok: false,
      error: { code: 'CAPABILITY_UNAVAILABLE', certainty: 'proved' },
    });
    coordinator.dispose();
  });
});
