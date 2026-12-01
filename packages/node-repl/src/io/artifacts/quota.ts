/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * One atomic installation-scoped artifact reservation ledger.
 *
 * Bytes are reserved before they are written, so concurrent writers cannot each
 * assume the same free space. Nothing is evicted implicitly, a failed or
 * uncertain deletion keeps its charge, and per-operation and per-installation
 * bounds are checked together.
 */

import type { OperationError } from '../types.js';

export interface QuotaReservation {
  readonly bytes: number;
  readonly requestId: string | null;
}

export interface QuotaUsage {
  readonly total: number;
  readonly byRequest: Readonly<Record<string, number>>;
}

export type QuotaResult =
  | { ok: true; reservation: QuotaReservation }
  | { ok: false; error: OperationError };

export interface ArtifactQuotaOptions {
  readonly installationBytes: number;
  readonly operationBytes: number;
  /** Usage reconstructed from recovered manifests and orphan evidence. */
  readonly recovered?: QuotaUsage;
}

export class ArtifactQuota {
  private total = 0;
  private recoveryFailure: string | null = null;
  private readonly byRequest = new Map<string, number>();

  constructor(private readonly options: ArtifactQuotaOptions) {
    this.total = options.recovered?.total ?? 0;
    for (const [requestId, bytes] of Object.entries(
      options.recovered?.byRequest ?? {},
    )) {
      this.byRequest.set(requestId, bytes);
    }
  }

  get installationLimit(): number {
    return this.options.installationBytes;
  }

  /** Scalar recovery coverage shared by every owner using this quota. */
  get recoveryComplete(): boolean {
    return this.recoveryFailure === null;
  }

  used(): number {
    return this.total;
  }

  usedBy(requestId: string | null): number {
    return requestId === null ? 0 : (this.byRequest.get(requestId) ?? 0);
  }

  snapshot(): QuotaUsage {
    return {
      total: this.total,
      byRequest: Object.fromEntries(this.byRequest),
    };
  }

  available(): number {
    if (this.recoveryFailure !== null) return 0;
    return Math.max(0, this.options.installationBytes - this.total);
  }

  /** An incomplete scan cannot lend its uncounted space to another storage owner. */
  markRecoveryIncomplete(reason: string): void {
    this.recoveryFailure ??= reason;
  }

  reserve(bytes: number, requestId: string | null): QuotaResult {
    if (!Number.isSafeInteger(bytes) || bytes < 0) {
      return {
        ok: false,
        error: {
          code: 'ARGUMENT_INVALID',
          phase: 'artifact',
          message: 'artifact quota increment must be an exact byte count',
          retryable: false,
        },
      };
    }
    if (this.recoveryFailure !== null) {
      return {
        ok: false,
        error: {
          code: 'ARTIFACT_QUOTA_EXCEEDED',
          phase: 'artifact',
          message:
            'Installation storage recovery is incomplete: ' +
            this.recoveryFailure,
          retryable: false,
          dimension: 'artifacts.perInstallationBytes',
          scope: 'installation',
        },
      };
    }
    const operationUsed = this.usedBy(requestId);
    if (operationUsed + bytes > this.options.operationBytes) {
      return {
        ok: false,
        error: {
          code: 'ARTIFACT_QUOTA_EXCEEDED',
          phase: 'artifact',
          message: `operation capture limit reached: requested ${bytes} bytes with ${Math.max(
            0,
            this.options.operationBytes - operationUsed,
          )} available`,
          retryable: false,
          dimension: 'artifacts.perOperationBytes',
          scope: requestId ?? 'installation',
        },
      };
    }
    if (this.total + bytes > this.options.installationBytes) {
      return {
        ok: false,
        error: {
          code: 'ARTIFACT_QUOTA_EXCEEDED',
          phase: 'artifact',
          message: `installation artifact quota reached: requested ${bytes} bytes with ${this.available()} available`,
          retryable: false,
          dimension: 'artifacts.perInstallationBytes',
          scope: 'installation',
        },
      };
    }
    this.total += bytes;
    if (requestId !== null) {
      this.byRequest.set(requestId, operationUsed + bytes);
    }
    return { ok: true, reservation: { bytes, requestId } };
  }

  release(reservation: QuotaReservation): void {
    const { bytes, requestId } = reservation;
    this.total = Math.max(0, this.total - bytes);
    if (requestId === null) {
      return;
    }
    const remaining = Math.max(0, this.usedBy(requestId) - bytes);
    if (remaining === 0) {
      this.byRequest.delete(requestId);
    } else {
      this.byRequest.set(requestId, remaining);
    }
  }

  /**
   * Account for bytes already on disk at startup. Recovered data is charged
   * even when it exceeds a bound that changed since it was written; refusing to
   * charge existing bytes would misreport available space.
   */
  chargeRecovered(bytes: number, requestId: string | null): void {
    if (!Number.isSafeInteger(bytes) || bytes <= 0) {
      return;
    }
    this.total += bytes;
    if (requestId !== null) {
      this.byRequest.set(requestId, this.usedBy(requestId) + bytes);
    }
  }
}
