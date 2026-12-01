/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

import type { CleanupScope } from './types.js';

/** Selected host ownership only; no configuration, paths or native tokens. */
export interface NativeDiagnosticOwner {
  readonly sessionId: string;
  readonly generation: number;
}

/** Why an observation could not be decided. Never a fabricated zero. */
export type NativeDiagnosticUnavailableReason =
  | 'not-instrumented'
  | 'clock-unavailable'
  | 'proof-unavailable';

export type NativeDiagnosticObservation<T> =
  | { readonly available: true; readonly value: T }
  | {
      readonly available: false;
      readonly reason: NativeDiagnosticUnavailableReason;
    };

/**
 * An observation that can carry the provable part of a value even when its
 * partition is undecided. The partial member is present only when the
 * underlying rows were observable; a consumer must never read it as a proved
 * value.
 */
export type NativeDiagnosticObservationWithPartial<T> =
  | { readonly available: true; readonly value: T }
  | {
      readonly available: false;
      readonly reason: NativeDiagnosticUnavailableReason;
      readonly partial?: T;
    };

/** Retained startup/native owner subject, not an OS process census. */
export interface NativeOwnerObservation {
  readonly owner: NativeDiagnosticOwner;
  readonly state: 'not-started' | 'starting' | 'owned' | 'retired';
  readonly incarnation: string | null;
  readonly cleanupScope: CleanupScope | null;
  /** The certainty the worker declared for that scope in the same HELLO. */
  readonly cleanupCertainty?: 'supported' | 'uncertain' | null;
  readonly cleanupRequested: boolean;
  readonly cleanupProved: boolean;
}

/** Age uses the provider's continuous host clock and first teardown intent. */
export interface NativeOperationCleanupObservation {
  readonly owner: NativeDiagnosticOwner;
  readonly operationId: string;
  readonly requested: boolean;
  readonly nativeProved: boolean;
  readonly ageMs: number | null;
  readonly objectiveMs: number;
}

export type NativeEndpointScope = 'identity' | 'whole' | 'in' | 'out';

export interface NativeEndpointScopeObservation {
  readonly owner: NativeDiagnosticOwner;
  readonly endpointId: string;
  readonly scope: NativeEndpointScope;
  readonly requested: boolean;
  readonly proved: boolean;
}

/**
 * Optional collaborator hook for legacy backends. Reads cached scope proof only:
 * no initialization, inspection, reconciliation or cleanup. Unknown identity is
 * unavailable, never proved absent. Proof excludes outer worker retirement.
 */
export interface NativeEndpointDiagnosticProvider {
  diagnosticNativeEndpoint?(input: {
    readonly endpointId: string;
    readonly scope: NativeEndpointScope;
  }): NativeDiagnosticObservation<{ readonly proved: boolean }>;
}

export interface NativeOwnerDiagnosticProvider {
  diagnosticNativeOwner?(): NativeDiagnosticObservation<NativeOwnerObservation>;
}

/** Exact retained router association; never reconstructed from composite keys. */
export interface NativeWorkerDiagnosticSubject {
  readonly native: NativeOwnerObservation;
  readonly operationId: string | null;
  readonly endpointIds: readonly string[];
}

/** Read an optional observer without acquiring or initializing native ownership. */
export function observeNativeOwner(
  provider: NativeOwnerDiagnosticProvider,
  expected: NativeDiagnosticOwner,
): NativeDiagnosticObservation<NativeOwnerObservation> {
  if (provider.diagnosticNativeOwner === undefined)
    return { available: false, reason: 'not-instrumented' };
  try {
    const observed = provider.diagnosticNativeOwner();
    if (!observed.available) return observed;
    const row = observed.value;
    if (
      row.owner.sessionId !== expected.sessionId ||
      row.owner.generation !== expected.generation
    )
      return { available: false, reason: 'proof-unavailable' };
    return {
      available: true,
      value: {
        owner: {
          sessionId: row.owner.sessionId,
          generation: row.owner.generation,
        },
        state: row.state,
        incarnation: row.incarnation,
        cleanupScope: row.cleanupScope,
        cleanupCertainty: row.cleanupCertainty,
        cleanupRequested: row.cleanupRequested,
        cleanupProved: row.cleanupProved,
      },
    };
  } catch {
    return { available: false, reason: 'proof-unavailable' };
  }
}

export function sameDiagnosticOwner(
  owner: NativeDiagnosticOwner,
  selector: NativeDiagnosticOwner | undefined,
): boolean {
  return (
    selector === undefined ||
    (owner.sessionId === selector.sessionId &&
      owner.generation === selector.generation)
  );
}
