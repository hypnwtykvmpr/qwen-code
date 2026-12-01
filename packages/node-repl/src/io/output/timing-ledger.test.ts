import { describe, expect, it } from 'vitest';

import { createDefaultLimits } from '../limits.js';
import { ResidentLedger } from './ledger.js';
import { TimingLedger, timingCaps } from './timing-ledger.js';

function timingLimits(
  overrides: Partial<ReturnType<typeof createDefaultLimits>['timing']> = {},
) {
  const base = createDefaultLimits();
  return { ...base, timing: { ...base.timing, ...overrides } };
}

describe('timing ledger', () => {
  it('reserves atomically across every scope and releases every scope', () => {
    const limits = timingLimits({
      bytesPerStream: 64,
      bytesPerOperation: 128,
      bytesPerSession: 128,
      bytesPerInstallation: 192,
    });
    const ledger = new TimingLedger(timingCaps(limits));
    const charge = {
      bytes: 64,
      streamKey: 'stream-a',
      requestId: 'request-a',
      sessionKey: 'session-a',
    };
    expect(ledger.tryReserve(charge)).toBe(true);
    expect(ledger.tryReserve(charge)).toBe(false);
    expect(ledger.usedBy(charge)).toEqual({
      stream: 64,
      operation: 64,
      session: 64,
      installation: 64,
    });
    ledger.release(charge);
    expect(ledger.usedBy(charge)).toEqual({
      stream: 0,
      operation: 0,
      session: 0,
      installation: 0,
    });
    expect(ledger.tryReserve(charge)).toBe(true);
  });

  it('shares the installation cap between streams without over-admitting', () => {
    const limits = timingLimits({ bytesPerInstallation: 96 });
    const ledger = new TimingLedger(timingCaps(limits));
    const first = {
      bytes: 64,
      streamKey: 'stream-a',
      requestId: 'request-a',
      sessionKey: 'session-a',
    };
    const second = {
      bytes: 64,
      streamKey: 'stream-b',
      requestId: 'request-b',
      sessionKey: 'session-b',
    };
    expect(ledger.tryReserve(first)).toBe(true);
    expect(ledger.tryReserve(second)).toBe(false);
    expect(ledger.usedBy(second).installation).toBe(64);
    // The refused reservation must not have charged any other scope.
    expect(ledger.usedBy(second)).toEqual({
      stream: 0,
      operation: 0,
      session: 0,
      installation: 64,
    });
  });

  it('never under-counts on a repeated release', () => {
    const limits = timingLimits({ bytesPerInstallation: 128 });
    const ledger = new TimingLedger(timingCaps(limits));
    const charge = {
      bytes: 64,
      streamKey: 'stream-a',
      requestId: 'request-a',
      sessionKey: 'session-a',
    };
    expect(ledger.tryReserve(charge)).toBe(true);
    ledger.release(charge);
    ledger.release(charge);
    expect(ledger.installationBytes).toBe(0);
    expect(ledger.tryReserve({ ...charge, bytes: 128 })).toBe(true);
  });

  it('keeps recovered charges visible so new growth is refused', () => {
    const limits = timingLimits({ bytesPerInstallation: 64 });
    const ledger = new TimingLedger(timingCaps(limits));
    const charge = {
      bytes: 64,
      streamKey: 'stream-a',
      requestId: 'request-a',
      sessionKey: 'session-a',
    };
    ledger.chargeRecovered(charge);
    expect(ledger.installationBytes).toBe(64);
    expect(ledger.tryReserve({ ...charge, bytes: 32 })).toBe(false);
    expect(ledger.tryReserve({ ...charge, streamKey: 'stream-b' })).toBe(false);
  });
});

describe('resident ledger', () => {
  it('does not free another charge when the same reservation is released twice', () => {
    const limits = createDefaultLimits();
    const ledger = new ResidentLedger(limits);
    const entry = {
      dimension: 'gap-disk' as const,
      streamKey: 'stream-a',
      sessionKey: 'session-a',
      amount: 100,
    };
    const other = {
      dimension: 'gap-disk' as const,
      streamKey: 'stream-a',
      sessionKey: 'session-a',
      amount: 50,
    };
    const first = ledger.tryReserve([entry]);
    const second = ledger.tryReserve([other]);
    expect(first.ok).toBe(true);
    expect(second.ok).toBe(true);
    if (!first.ok) {
      return;
    }
    ledger.release(first.reservation);
    ledger.release(first.reservation);
    expect(ledger.used('gap-disk', 'stream-a')).toBe(50);
    expect(ledger.total('gap-disk')).toBe(50);
  });

  it('refuses a single reservation past a scope and charges nothing', () => {
    const limits = createDefaultLimits();
    const ledger = new ResidentLedger(limits);
    const ok = ledger.tryReserve([
      {
        dimension: 'gap-disk',
        streamKey: 'stream-a',
        sessionKey: 'session-a',
        amount: limits.gaps.diskBytesPerStreamDirection,
      },
    ]);
    expect(ok.ok).toBe(true);
    const refused = ledger.tryReserve([
      {
        dimension: 'gap-disk',
        streamKey: 'stream-a',
        sessionKey: 'session-a',
        amount: 1,
      },
    ]);
    expect(refused.ok).toBe(false);
    expect(ledger.used('gap-disk', 'stream-a')).toBe(
      limits.gaps.diskBytesPerStreamDirection,
    );
  });

  it('keeps recovered bytes counted against later reservations', () => {
    const limits = createDefaultLimits();
    const ledger = new ResidentLedger(limits);
    ledger.chargeRecovered({
      dimension: 'gap-disk',
      streamKey: 'stream-a',
      sessionKey: 'session-a',
      amount: limits.gaps.diskBytesPerStreamDirection,
    });
    expect(
      ledger.tryReserve([
        {
          dimension: 'gap-disk',
          streamKey: 'stream-a',
          sessionKey: 'session-a',
          amount: 1,
        },
      ]).ok,
    ).toBe(false);
  });
});
