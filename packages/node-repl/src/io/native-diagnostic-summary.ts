/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Pure composition of the observed native rows into `DiagnosticNativeSummary`.
 *
 * Inputs are the shared observation unions already produced by the router and
 * the operation/endpoint registries. This function performs no I/O, starts no
 * worker, touches no clock and never fabricates a zero: if a mandatory
 * observation is unavailable, or a represented child observation needed to
 * decide a parent partition is absent, the union is unavailable with its reason.
 *
 * Pending cleanup is partitioned so the same retention is not counted twice:
 * operation/barrier obligations first, then requested unproved endpoint subjects
 * grouped by exact owner and endpoint, then a requested unproved residual worker
 * only when its represented children have proved native cleanup.
 */

import type { CleanupScope } from './types.js';
import type { DiagnosticNativeSummary } from './diagnostics.js';
import type {
  NativeDiagnosticObservation,
  NativeDiagnosticObservationWithPartial,
  NativeDiagnosticOwner,
  NativeEndpointScopeObservation,
  NativeOperationCleanupObservation,
  NativeWorkerDiagnosticSubject,
} from './native-diagnostics.js';
import { sameDiagnosticOwner } from './native-diagnostics.js';

const MAX_DETAIL_ROWS = 32;

export interface NativeSummaryInputs {
  readonly workers: NativeDiagnosticObservation<
    readonly NativeWorkerDiagnosticSubject[]
  >;
  readonly operations: NativeDiagnosticObservation<
    readonly NativeOperationCleanupObservation[]
  >;
  /** One observation per endpoint/pipe registry; every one must be available. */
  readonly endpoints:
    | NativeDiagnosticObservation<readonly NativeEndpointScopeObservation[]>
    | ReadonlyArray<
        NativeDiagnosticObservation<readonly NativeEndpointScopeObservation[]>
      >;
  readonly selector?: NativeDiagnosticOwner;
  readonly rowLimit?: number;
}

/** The summary plus whether its cleanup partition was decided. */
export type NativeDiagnosticSummaryResult =
  NativeDiagnosticObservationWithPartial<DiagnosticNativeSummary>;

type Unavailable = Extract<
  NativeDiagnosticSummaryResult,
  { readonly available: false }
>;

type EndpointObservationList = ReadonlyArray<
  NativeDiagnosticObservation<readonly NativeEndpointScopeObservation[]>
>;

function isObservationList(
  input: NativeSummaryInputs['endpoints'],
): input is EndpointObservationList {
  return Array.isArray(input);
}

function endpointObservations(
  input: NativeSummaryInputs['endpoints'],
): EndpointObservationList {
  return isObservationList(input) ? input : [input];
}

/** Every association is keyed by exact owner and identifier, never by id alone. */
function subjectKey(owner: NativeDiagnosticOwner, id: string): string {
  return `${owner.sessionId}\u0000${owner.generation}\u0000${id}`;
}

function countedWorker(subject: NativeWorkerDiagnosticSubject): boolean {
  const native = subject.native;
  if (native.state === 'not-started') return false;
  if (native.state === 'retired' && native.cleanupProved) return false;
  return true;
}

function singleValue<T>(values: readonly T[]): T | null {
  return values.length === 1 ? values[0] : null;
}

function endpointObligations(
  rows: readonly NativeEndpointScopeObservation[],
  selector: NativeDiagnosticOwner | undefined,
): Map<string, boolean> {
  const groups = new Map<string, NativeEndpointScopeObservation[]>();
  for (const row of rows) {
    if (!sameDiagnosticOwner(row.owner, selector)) continue;
    const key = subjectKey(row.owner, row.endpointId);
    const group = groups.get(key) ?? [];
    group.push(row);
    groups.set(key, group);
  }

  const obligations = new Map<string, boolean>();
  for (const [key, group] of groups) {
    const requested = group.filter((row) => row.requested);
    if (requested.length === 0) continue;
    // A whole-endpoint proof covers its requested directions. Otherwise every
    // requested scope on this endpoint must be proved, including a requested
    // whole scope that has not proved yet.
    const wholeProved = group.some(
      (row) => row.scope === 'whole' && row.proved,
    );
    obligations.set(key, !wholeProved && !requested.every((row) => row.proved));
  }
  return obligations;
}

export function composeNativeDiagnosticSummary(
  input: NativeSummaryInputs,
): NativeDiagnosticSummaryResult {
  if (!input.workers.available) {
    return input.workers as Unavailable;
  }
  if (!input.operations.available) {
    return input.operations as Unavailable;
  }

  const endpointSets = endpointObservations(input.endpoints);
  const endpointRows: NativeEndpointScopeObservation[] = [];
  for (const observation of endpointSets) {
    if (!observation.available) return observation as Unavailable;
    endpointRows.push(...observation.value);
  }

  const selector = input.selector;
  const bound = Math.max(
    0,
    Math.min(input.rowLimit ?? MAX_DETAIL_ROWS, MAX_DETAIL_ROWS),
  );

  const subjects = input.workers.value.filter(
    (subject) =>
      sameDiagnosticOwner(subject.native.owner, selector) &&
      countedWorker(subject),
  );

  // Incarnation is a live observation: retained but retired subjects still count
  // toward total and cleanup, yet their cached handshake must not be reported as
  // a live incarnation. A live worker without a handshake, or no live worker at
  // all, contributes "unobserved".
  const liveSubjects = subjects.filter(
    (subject) =>
      subject.native.state === 'starting' || subject.native.state === 'owned',
  );
  const incarnations = [
    ...new Set(
      liveSubjects
        .map((subject) => subject.native.incarnation)
        .filter((value): value is string => value !== null),
    ),
  ];
  const anyUnobserved = liveSubjects.some(
    (subject) => subject.native.incarnation === null,
  );
  const incarnation =
    subjects.length === 0
      ? 'none'
      : liveSubjects.length === 0 || anyUnobserved
        ? 'unobserved'
        : incarnations.length === 1
          ? 'single'
          : 'multiple';
  // The cleanup scope names what a native owner performs; it is not a liveness
  // claim. A retired worker still names the scope it cleaned up, so a session
  // that finished its work keeps reporting it instead of losing the description
  // the moment the worker retires. Pending counting above stays limited to
  // counted subjects.
  const scopeSubjects = input.workers.value.filter((subject) =>
    sameDiagnosticOwner(subject.native.owner, selector),
  );
  const scopes = [
    ...new Set(
      scopeSubjects
        .map((subject) => subject.native.cleanupScope)
        .filter((value): value is CleanupScope => value !== null),
    ),
  ];

  // A represented child that cannot be decided leaves the partition unproved.
  // The provable subset is still reported and every partition-dependent number
  // is null: an undecided partition is never an observed zero.
  const unprovedPartition = (): NativeDiagnosticSummaryResult => ({
    available: false,
    reason: 'proof-unavailable',
    partial: {
      workers: { total: subjects.length, incarnation },
      workerIncarnation: incarnation === 'single' ? incarnations[0] : null,
      cleanupScope: singleValue(scopes),
      cleanupPending: null,
      stuckCleanup: null,
      stuckTotal: null,
      endpointPending: null,
      workerPending: null,
    },
  });

  const operationRows = input.operations.value.filter((row) =>
    sameDiagnosticOwner(row.owner, selector),
  );
  const operationsByKey = new Map<string, NativeOperationCleanupObservation>();
  for (const row of operationRows) {
    operationsByKey.set(subjectKey(row.owner, row.operationId), row);
  }
  const pendingOperations = operationRows.filter(
    (row) => row.requested && !row.nativeProved,
  );
  const pendingOperationKeys = new Set(
    pendingOperations.map((row) => subjectKey(row.owner, row.operationId)),
  );

  const obligations = endpointObligations(endpointRows, selector);
  const pendingEndpointKeys = new Set(
    [...obligations.entries()]
      .filter(([, pending]) => pending)
      .map(([key]) => key),
  );

  // An endpoint represented by a worker whose operation/barrier is still
  // unproved is covered by that obligation and is not counted again.
  const suppressedEndpointKeys = new Set<string>();
  for (const subject of subjects) {
    if (subject.operationId === null) continue;
    if (
      !pendingOperationKeys.has(
        subjectKey(subject.native.owner, subject.operationId),
      )
    )
      continue;
    for (const endpointId of subject.endpointIds) {
      suppressedEndpointKeys.add(subjectKey(subject.native.owner, endpointId));
    }
  }

  let cleanupPending = pendingOperations.length;
  let endpointPending = 0;
  for (const key of pendingEndpointKeys) {
    if (suppressedEndpointKeys.has(key)) continue;
    cleanupPending += 1;
    endpointPending += 1;
  }

  let workerPending = 0;
  for (const subject of subjects) {
    const native = subject.native;
    if (!native.cleanupRequested || native.cleanupProved) continue;

    if (subject.operationId !== null) {
      const operation = operationsByKey.get(
        subjectKey(native.owner, subject.operationId),
      );
      if (operation === undefined) {
        // Without the represented operation row the parent partition cannot be
        // decided; absence is not proof that its cleanup proved.
        return unprovedPartition();
      }
      if (operation.requested && !operation.nativeProved) continue;
      if (!operation.nativeProved) {
        // A healthy, never-requested operation is not positive native proof.
        return unprovedPartition();
      }
    }

    let childPending = false;
    let childUnproved = false;
    for (const endpointId of subject.endpointIds) {
      const key = subjectKey(native.owner, endpointId);
      if (pendingEndpointKeys.has(key)) {
        childPending = true;
        continue;
      }
      const rows = endpointRows.filter(
        (row) =>
          row.owner.sessionId === native.owner.sessionId &&
          row.owner.generation === native.owner.generation &&
          row.endpointId === endpointId,
      );
      if (rows.length === 0) {
        return unprovedPartition();
      }
      // The worker subject represents the whole owned endpoint. Only positive
      // whole (pipe) or identity (file binding) proof permits residual outer
      // worker classification; proved directional scopes alone do not, and an
      // aggregate of available rows is not proof of the owned handle.
      const ownedProof = rows.some(
        (row) =>
          row.proved && (row.scope === 'whole' || row.scope === 'identity'),
      );
      if (!ownedProof) childUnproved = true;
    }
    if (childUnproved) {
      return unprovedPartition();
    }
    if (childPending) continue;

    cleanupPending += 1;
    workerPending += 1;
  }

  const stuck = pendingOperations.filter(
    (row) =>
      row.ageMs !== null &&
      Number.isFinite(row.ageMs) &&
      row.ageMs >= row.objectiveMs,
  );
  const stuckRows = stuck.slice(0, bound).map((row) => ({
    operationId: row.operationId,
    ageMs: row.ageMs as number,
  }));

  return {
    available: true,
    value: {
      workers: { total: subjects.length, incarnation },
      workerIncarnation: incarnation === 'single' ? incarnations[0] : null,
      cleanupScope: singleValue(scopes),
      cleanupPending,
      stuckCleanup: stuckRows,
      stuckTotal: stuck.length,
      endpointPending,
      workerPending,
    },
  };
}

export { MAX_DETAIL_ROWS };
