/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Retention anchors, receipt projection and readable-state rules.
 *
 * The retention deadline is the resolved anchor
 * `max(known of operationTerminalAt, finalizedAt, reconciledAt)` plus the
 * configured retention period, computed exactly once. While the owning terminal
 * instant or finalization is unknown the deadline stays null and the artifact is
 * pinned; cleanup completion is never substituted for either fact.
 */

import type {
  ArtifactManifest,
  ArtifactReceipt,
  ArtifactState,
  Iso8601,
  RetryTimestamp,
} from '../types.js';

export function isoFromRetry(timestamp: RetryTimestamp): Iso8601 {
  return new Date(timestamp).toISOString();
}

export function resolveRetentionDeadline(
  manifest: Pick<
    ArtifactManifest,
    'operationTerminalAt' | 'finalizedAt' | 'reconciledAt'
  >,
  retentionMs: number,
): RetryTimestamp | null {
  const { operationTerminalAt, finalizedAt, reconciledAt } = manifest;
  if (operationTerminalAt !== null) {
    // A live owner keeps its output pinned until the terminal instant is known
    // and the manifest is finalized or reconciled.
    const finalization = finalizedAt !== null ? finalizedAt : reconciledAt;
    if (finalization === null) {
      return null;
    }
    return Math.max(operationTerminalAt, finalization) + retentionMs;
  }
  // Reconciliation proves the owner is gone, so its own anchor resolves the
  // deadline instead of pinning a never-finalized orphan indefinitely.
  if (reconciledAt !== null) {
    return Math.max(reconciledAt, finalizedAt ?? 0) + retentionMs;
  }
  return null;
}

export function isReadableArtifactState(state: ArtifactState): boolean {
  return state === 'complete' || state === 'partial' || state === 'uncertain';
}

export function receiptFor(
  manifest: ArtifactManifest,
  localPath: string,
  pinnedUntil: Iso8601 | null = null,
): ArtifactReceipt {
  return {
    receiptId: manifest.artifactId,
    artifactId: manifest.artifactId,
    hostId: manifest.hostId,
    installationId: manifest.installationId,
    origin: manifest.origin,
    byteRange: { start: 0, end: manifest.byteRange.end },
    state: manifest.state,
    digest: manifest.digest,
    mediaType: manifest.mediaType,
    localPath,
    pinnedUntil,
    expiresAt: manifest.expiresAt,
    retentionDeadline: manifest.retentionDeadline,
    releasedAt: manifest.releasedAt,
  };
}
