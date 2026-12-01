/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * One atomic ledger for durable timing-index bytes.
 *
 * File-backed indexes are bounded per stream, per operation, per session and per
 * installation before a record is written. Reservation is all-or-nothing, a stop
 * preserves the indexed prefix and the output, and recovered sidecars are charged
 * at their actual size so restart cannot under-count.
 */

import type { LimitSet } from '../types.js';

export interface TimingCharge {
  readonly bytes: number;
  readonly streamKey: string;
  readonly requestId: string;
  readonly sessionKey: string;
}

export interface TimingCaps {
  readonly perStream: number;
  readonly perOperation: number;
  readonly perSession: number;
  readonly perInstallation: number;
}

export function timingCaps(limits: LimitSet): TimingCaps {
  return {
    perStream: limits.timing.bytesPerStream,
    perOperation: limits.timing.bytesPerOperation,
    perSession: limits.timing.bytesPerSession,
    perInstallation: limits.timing.bytesPerInstallation,
  };
}

export class TimingLedger {
  private readonly streamUsage = new Map<string, number>();
  private readonly operationUsage = new Map<string, number>();
  private readonly sessionUsage = new Map<string, number>();
  private total = 0;

  constructor(private readonly caps: TimingCaps) {}

  get installationBytes(): number {
    return this.total;
  }

  get limits(): TimingCaps {
    return this.caps;
  }

  usedBy(
    charge: Pick<TimingCharge, 'streamKey' | 'requestId' | 'sessionKey'>,
  ): {
    stream: number;
    operation: number;
    session: number;
    installation: number;
  } {
    return {
      stream: this.streamUsage.get(charge.streamKey) ?? 0,
      operation: this.operationUsage.get(charge.requestId) ?? 0,
      session: this.sessionUsage.get(charge.sessionKey) ?? 0,
      installation: this.total,
    };
  }

  /** All-or-nothing reservation across every scope. */
  tryReserve(charge: TimingCharge): boolean {
    if (!Number.isSafeInteger(charge.bytes) || charge.bytes <= 0) {
      return false;
    }
    const used = this.usedBy(charge);
    if (
      used.stream + charge.bytes > this.caps.perStream ||
      used.operation + charge.bytes > this.caps.perOperation ||
      used.session + charge.bytes > this.caps.perSession ||
      used.installation + charge.bytes > this.caps.perInstallation
    ) {
      return false;
    }
    this.apply(charge, 1);
    return true;
  }

  release(charge: TimingCharge): void {
    // Releasing more than a scope holds would silently under-count, so the
    // stream scope (the charge owner) clamps and the total follows it.
    const held = this.streamUsage.get(charge.streamKey) ?? 0;
    const amount = Math.min(held, charge.bytes);
    if (amount <= 0) {
      return;
    }
    this.apply({ ...charge, bytes: amount }, -1);
  }

  /** Charge already-written sidecar bytes recovered at startup. */
  chargeRecovered(charge: TimingCharge): void {
    if (Number.isSafeInteger(charge.bytes) && charge.bytes > 0) {
      this.apply(charge, 1);
    }
  }

  private apply(charge: TimingCharge, direction: 1 | -1): void {
    for (const [map, key] of [
      [this.streamUsage, charge.streamKey],
      [this.operationUsage, charge.requestId],
      [this.sessionUsage, charge.sessionKey],
    ] as const) {
      const next = (map.get(key) ?? 0) + direction * charge.bytes;
      if (next <= 0) {
        map.delete(key);
      } else {
        map.set(key, next);
      }
    }
    this.total = Math.max(0, this.total + direction * charge.bytes);
  }
}
