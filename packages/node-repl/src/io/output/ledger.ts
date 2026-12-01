/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Bounded resident-memory and handle accounting for one output store.
 *
 * Producer buffers, borrowed append batches, preview copies, gap indexes and
 * timing residency are charged against the same stream/session/installation
 * dimensions. Reservations are all-or-nothing and are released exactly once.
 */

import type { LimitSet, OperationError } from '../types.js';

export type LedgerDimension =
  | 'stream-bytes'
  | 'gap-resident'
  | 'timing-resident'
  | 'gap-disk'
  | 'stream-handles';

export interface LedgerEntry {
  readonly dimension: LedgerDimension;
  readonly streamKey: string;
  readonly sessionKey: string;
  readonly amount: number;
}

export interface LedgerReservation {
  readonly entries: readonly LedgerEntry[];
}

export type LedgerResult =
  | { ok: true; reservation: LedgerReservation }
  | { ok: false; error: OperationError };

export interface LedgerCap {
  readonly perStream: number;
  readonly perSession: number;
  readonly global: number;
  readonly dimension: keyof LimitSet | string;
}

export function ledgerCaps(
  limits: LimitSet,
): Record<LedgerDimension, LedgerCap> {
  return {
    'stream-bytes': {
      perStream: limits.bytes.queuedPerStream,
      perSession: limits.bytes.queuedPerSession,
      global: limits.bytes.queuedGlobal,
      dimension: 'bytes.queuedPerStream',
    },
    'gap-resident': {
      perStream: limits.gaps.residentBytesPerStreamDirection,
      perSession: limits.gaps.residentBytesPerSession,
      global: limits.gaps.residentBytesGlobal,
      dimension: 'gaps.residentBytesPerStreamDirection',
    },
    'timing-resident': {
      perStream: limits.timing.residentBytesPerStream,
      perSession: limits.timing.bytesPerSession,
      global: limits.timing.residentBytesGlobal,
      dimension: 'timing.residentBytesPerStream',
    },
    'gap-disk': {
      perStream: limits.gaps.diskBytesPerStreamDirection,
      perSession: limits.gaps.diskBytesPerSession,
      global: limits.gaps.diskBytesGlobal,
      dimension: 'gaps.diskBytesPerStreamDirection',
    },
    'stream-handles': {
      perStream: 1,
      perSession: limits.streams.perSession,
      global: limits.streams.global,
      dimension: 'streams.perSession',
    },
  };
}

function streamKeyOf(dimension: LedgerDimension, streamKey: string): string {
  return `${dimension}\u0000${streamKey}`;
}

function sessionKeyOf(dimension: LedgerDimension, sessionKey: string): string {
  return `${dimension}\u0000${sessionKey}`;
}

export class ResidentLedger {
  private readonly released = new WeakSet<LedgerReservation>();
  private readonly streamUsage = new Map<string, number>();
  private readonly sessionUsage = new Map<string, number>();
  private readonly globalUsage = new Map<LedgerDimension, number>();
  private readonly caps: Record<LedgerDimension, LedgerCap>;

  constructor(limits: LimitSet) {
    this.caps = ledgerCaps(limits);
  }

  used(dimension: LedgerDimension, streamKey: string): number {
    return this.streamUsage.get(streamKeyOf(dimension, streamKey)) ?? 0;
  }

  total(dimension: LedgerDimension): number {
    return this.globalUsage.get(dimension) ?? 0;
  }

  tryReserve(entries: readonly LedgerEntry[]): LedgerResult {
    const perStream = new Map<string, number>();
    const perSession = new Map<string, number>();
    const perDimension = new Map<LedgerDimension, number>();

    for (const entry of entries) {
      if (!Number.isSafeInteger(entry.amount) || entry.amount < 0) {
        return {
          ok: false,
          error: {
            code: 'ARGUMENT_INVALID',
            phase: 'admission',
            message:
              'a reservation amount must be an exact non-negative byte count',
            retryable: false,
          },
        };
      }
      const streamKey = streamKeyOf(entry.dimension, entry.streamKey);
      perStream.set(streamKey, (perStream.get(streamKey) ?? 0) + entry.amount);
      const sessionKey = sessionKeyOf(entry.dimension, entry.sessionKey);
      perSession.set(
        sessionKey,
        (perSession.get(sessionKey) ?? 0) + entry.amount,
      );
      perDimension.set(
        entry.dimension,
        (perDimension.get(entry.dimension) ?? 0) + entry.amount,
      );
    }

    for (const [key, amount] of perStream) {
      const [dimension, streamKey] = key.split('\u0000') as [
        LedgerDimension,
        string,
      ];
      const cap = this.caps[dimension];
      const used = this.used(dimension, streamKey);
      if (used + amount > cap.perStream) {
        return this.refuse(
          'stream',
          cap.dimension,
          used + amount,
          cap.perStream,
        );
      }
    }
    for (const [key, amount] of perSession) {
      const [dimension] = key.split('\u0000') as [LedgerDimension];
      const cap = this.caps[dimension];
      const used = this.sessionUsage.get(key) ?? 0;
      if (used + amount > cap.perSession) {
        return this.refuse(
          'session',
          cap.dimension,
          used + amount,
          cap.perSession,
        );
      }
    }
    for (const [dimension, amount] of perDimension) {
      const cap = this.caps[dimension];
      const used = this.globalUsage.get(dimension) ?? 0;
      if (used + amount > cap.global) {
        return this.refuse('global', cap.dimension, used + amount, cap.global);
      }
    }

    for (const [key, amount] of perStream) {
      this.streamUsage.set(key, (this.streamUsage.get(key) ?? 0) + amount);
    }
    for (const [key, amount] of perSession) {
      this.sessionUsage.set(key, (this.sessionUsage.get(key) ?? 0) + amount);
    }
    for (const [dimension, amount] of perDimension) {
      this.globalUsage.set(
        dimension,
        (this.globalUsage.get(dimension) ?? 0) + amount,
      );
    }
    return { ok: true, reservation: { entries: [...entries] } };
  }

  /** Account already-written managed bytes recovered at startup. */
  chargeRecovered(entry: LedgerEntry): void {
    if (!Number.isSafeInteger(entry.amount) || entry.amount <= 0) {
      return;
    }
    const streamKey = streamKeyOf(entry.dimension, entry.streamKey);
    this.streamUsage.set(
      streamKey,
      (this.streamUsage.get(streamKey) ?? 0) + entry.amount,
    );
    const sessionKey = sessionKeyOf(entry.dimension, entry.sessionKey);
    this.sessionUsage.set(
      sessionKey,
      (this.sessionUsage.get(sessionKey) ?? 0) + entry.amount,
    );
    this.globalUsage.set(
      entry.dimension,
      (this.globalUsage.get(entry.dimension) ?? 0) + entry.amount,
    );
  }

  release(reservation: LedgerReservation): void {
    // A reservation is released at most once; a repeated release must not
    // subtract another owner's charge in the same stream or session scope.
    if (this.released.has(reservation)) {
      return;
    }
    this.released.add(reservation);
    const perStream = new Map<string, number>();
    const perSession = new Map<string, number>();
    const perDimension = new Map<LedgerDimension, number>();
    for (const entry of reservation.entries) {
      const streamKey = streamKeyOf(entry.dimension, entry.streamKey);
      perStream.set(streamKey, (perStream.get(streamKey) ?? 0) + entry.amount);
      const sessionKey = sessionKeyOf(entry.dimension, entry.sessionKey);
      perSession.set(
        sessionKey,
        (perSession.get(sessionKey) ?? 0) + entry.amount,
      );
      perDimension.set(
        entry.dimension,
        (perDimension.get(entry.dimension) ?? 0) + entry.amount,
      );
    }
    for (const [key, amount] of perStream) {
      this.subtract(this.streamUsage, key, amount);
    }
    for (const [key, amount] of perSession) {
      this.subtract(this.sessionUsage, key, amount);
    }
    for (const [dimension, amount] of perDimension) {
      const next = (this.globalUsage.get(dimension) ?? 0) - amount;
      if (next <= 0) {
        this.globalUsage.delete(dimension);
      } else {
        this.globalUsage.set(dimension, next);
      }
    }
  }

  private subtract(
    map: Map<string, number>,
    key: string,
    amount: number,
  ): void {
    const next = (map.get(key) ?? 0) - amount;
    if (next <= 0) {
      map.delete(key);
    } else {
      map.set(key, next);
    }
  }

  private refuse(
    scope: string,
    dimension: string,
    needed: number,
    limit: number,
  ): LedgerResult {
    return {
      ok: false,
      error: {
        code: 'CAPACITY_EXCEEDED',
        phase: 'admission',
        // The numbers are what makes a refused capacity actionable: a config
        // below one capture's working set can never admit anything, and the
        // message says exactly how far below it is.
        message: `resident output capacity is exhausted at the ${scope} scope (this reservation needs ${needed} bytes; ${dimension} is ${limit})`,
        retryable: true,
        dimension,
        scope,
      },
    };
  }
}
