/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

import type { OperationStatus, Owner } from './types.js';

/** Minimal read-only owner projection shared by every outward status path. */
export interface OwnerExpirySource {
  describeOwner?(
    owner: Owner,
  ): { readonly expiresAt: OperationStatus['expiresAt'] } | null;
}

/**
 * Outward clone carrying the current owning-session expiry. Only `expiresAt`
 * is replaced; owner, version, terminal, cleanup and every nested fact stay the
 * stored value. An absent, closed, foreign or reset owner projects null.
 */
export function withCurrentOwnerExpiry(
  status: OperationStatus,
  source: OwnerExpirySource | null | undefined,
): OperationStatus {
  const expiresAt = source?.describeOwner?.(status.owner)?.expiresAt ?? null;
  return { ...status, expiresAt };
}
