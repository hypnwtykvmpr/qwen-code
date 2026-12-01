/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

import { randomBytes } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import type { AdmissionRecord } from './admission-types.js';
import type {
  DrainAdmissionCoordinator,
  DrainAdmissionSnapshot,
  DrainBeginCandidate,
  DrainBeginClaim,
  DrainBeginClaimResult,
  DrainBounds,
  DrainControlRecord,
  DrainFailure,
  DrainFreeze,
  DrainIdentity,
  DrainRecovery,
  DrainResult,
  DrainStoreCommit,
  DrainStoreWrite,
  DrainSubjectSource,
  DrainTarget,
} from './drain-contract.js';
import type { OperationError, RequestId } from './types.js';
import { isExactU64, isOwner, parseRequestIdTimestamp } from './validation.js';

interface NamespaceEntry {
  readonly claim: DrainBeginClaim;
  readonly candidate: DrainBeginCandidate;
  record: DrainControlRecord | null;
}

/** These callbacks run only under the ordinary admission transaction queue. */
export interface DrainAdmissionHost {
  readonly installationId: string;
  readonly brokerInstance: string;
  readonly bounds: DrainBounds;
  readonly maxClockSkewMs: number;
  serialize<T>(action: () => T | Promise<T>): Promise<T>;
  ready(): Promise<void>;
  now(): number;
  seedRetryTimestamp(floor: number): void;
  records(): readonly AdmissionRecord[];
  retained(record: AdmissionRecord, now: number): boolean;
}

const clone = <T>(value: T): T => structuredClone(value);
const ok = <T>(value: T): DrainResult<T> => ({ ok: true, value });
function failure(
  code: DrainFailure['code'],
  message: string,
  drainId?: string,
): DrainFailure {
  return {
    code,
    phase: 'drain',
    message,
    retryable: false,
    certainty: 'proved',
    retained: null,
    ...(drainId === undefined ? {} : { drainId, alternatives: [drainId] }),
  };
}
const sameIdentity = (a: DrainIdentity, b: DrainIdentity): boolean =>
  isDeepStrictEqual(a, b);

/** Shared request namespace and latch. No control-store I/O or native work. */
export class SerializedDrainAdmission implements DrainAdmissionCoordinator {
  private readonly entries = new Map<RequestId, NamespaceEntry>();
  private active: DrainIdentity | null = null;
  private latest: DrainIdentity | null = null;
  private latch: DrainIdentity | null = null;
  private frozen: DrainFreeze | null = null;

  constructor(private readonly host: DrainAdmissionHost) {}

  seedRecovery(recovery: DrainRecovery): Promise<DrainResult<void>> {
    return this.host.serialize(async () => {
      await this.host.ready();
      if (this.entries.size !== 0 || this.active !== null) {
        return {
          ok: false,
          error: failure('REQUEST_CONFLICT', 'Drain recovery is startup-only.'),
        };
      }
      if (
        !isExactU64(recovery.retryTimestamp) ||
        recovery.records.length > this.host.bounds.maxRecords
      ) {
        return {
          ok: false,
          error: failure(
            'CONTROL_CAPACITY',
            'Recovered drain state exceeds its bound.',
          ),
        };
      }
      const seen = new Set<string>();
      for (const record of recovery.records) {
        const id = record.candidate.identity;
        if (
          id.installationId !== this.host.installationId ||
          !record.lookupOnly ||
          seen.has(id.requestId) ||
          this.host
            .records()
            .some(
              (r) =>
                r.requestId === id.requestId &&
                this.host.retained(r, recovery.retryTimestamp),
            )
        ) {
          return {
            ok: false,
            error: failure(
              'REQUEST_CONFLICT',
              'Recovered request identities conflict.',
            ),
          };
        }
        seen.add(id.requestId);
      }
      this.host.seedRetryTimestamp(recovery.retryTimestamp);
      for (const record of recovery.records) {
        const candidate = clone(record.candidate);
        this.entries.set(candidate.identity.requestId, {
          candidate,
          claim: {
            identity: candidate.identity,
            canonicalHash: candidate.canonicalHash,
            token: '',
          },
          record: clone(record),
        });
      }
      return ok(undefined);
    });
  }

  claimBegin(candidate: DrainBeginCandidate): Promise<DrainBeginClaimResult> {
    // Detach before joining the queue; callers cannot mutate a queued claim.
    const captured = clone(candidate);
    return this.host.serialize(async () => {
      await this.host.ready();
      const id = captured.identity;
      const now = this.host.now();
      if (
        id.installationId !== this.host.installationId ||
        id.brokerInstance !== this.host.brokerInstance ||
        id.requestId !== captured.input.requestId ||
        parseRequestIdTimestamp(id.requestId) !== captured.requestIdTimestamp
      ) {
        return {
          kind: 'rejected',
          error: failure(
            'ARGUMENT_INVALID',
            'Drain begin identity is invalid.',
          ),
        };
      }
      this.prune(now);
      const existing = this.entries.get(id.requestId);
      if (existing !== undefined) {
        if (
          existing.candidate.canonicalHash !== captured.canonicalHash ||
          !isDeepStrictEqual(existing.candidate.input, captured.input)
        ) {
          return {
            kind: 'rejected',
            error: failure(
              'REQUEST_CONFLICT',
              'Request identity already names different drain parameters.',
            ),
          };
        }
        return existing.record === null
          ? { kind: 'pending', identity: clone(existing.claim.identity) }
          : { kind: 'retained', record: clone(existing.record) };
      }
      if (
        this.host
          .records()
          .some(
            (r) => r.requestId === id.requestId && this.host.retained(r, now),
          )
      ) {
        return {
          kind: 'rejected',
          error: failure(
            'REQUEST_CONFLICT',
            'Request identity already names an ordinary admission.',
          ),
        };
      }
      if (captured.requestIdTimestamp - now > this.host.maxClockSkewMs) {
        return {
          kind: 'rejected',
          error: failure(
            'REQUEST_CLOCK_SKEW',
            'Drain request timestamp is too far ahead.',
          ),
        };
      }
      if (
        now - captured.requestIdTimestamp >=
        this.host.bounds.requestRetentionMs
      ) {
        return {
          kind: 'rejected',
          error: failure(
            'REQUEST_EXPIRED',
            'Drain request is outside the retry window.',
          ),
        };
      }
      if (this.active !== null) {
        return {
          kind: 'rejected',
          error: failure(
            'DRAIN_ALREADY_ACTIVE',
            'A drain epoch is already active.',
            this.active.drainId,
          ),
        };
      }
      if (this.entries.size >= this.host.bounds.maxRecords) {
        return {
          kind: 'rejected',
          error: failure(
            'CONTROL_CAPACITY',
            'Drain request namespace capacity is reached.',
          ),
        };
      }
      const claim: DrainBeginClaim = {
        identity: clone(id),
        canonicalHash: captured.canonicalHash,
        token: randomBytes(16).toString('hex'),
      };
      this.entries.set(id.requestId, {
        claim,
        candidate: captured,
        record: null,
      });
      this.active = clone(id);
      return { kind: 'claimed', claim: clone(claim) };
    });
  }

  settleBeginClaim(
    claim: DrainBeginClaim,
    outcome: DrainStoreWrite,
  ): Promise<DrainResult<void>> {
    const captured = clone({ claim, outcome });
    return this.host.serialize(() => {
      const entry = this.entries.get(captured.claim.identity.requestId);
      if (
        entry === undefined ||
        !isDeepStrictEqual(entry.claim, captured.claim)
      ) {
        return {
          ok: false,
          error: failure(
            'REQUEST_CONFLICT',
            'Drain claim is not the retained claim.',
          ),
        };
      }
      if (captured.outcome.kind === 'rejected') {
        if (entry.record !== null || this.latch !== null) {
          return {
            ok: false,
            error: failure(
              'REQUEST_CONFLICT',
              'A retained drain cannot be withdrawn as an unused claim.',
            ),
          };
        }
        this.entries.delete(captured.claim.identity.requestId);
        if (this.active && sameIdentity(this.active, captured.claim.identity))
          this.active = null;
        return ok(undefined);
      }
      if (captured.outcome.kind === 'uncertain') return ok(undefined);
      return this.adopt(captured.outcome.commit);
    });
  }

  stopAndFreeze(
    reserved: DrainStoreCommit,
    sources: readonly DrainSubjectSource[],
  ): Promise<DrainResult<DrainFreeze>> {
    const captured = clone(reserved);
    const producers = [...sources];
    return this.host.serialize(async () => {
      await this.host.ready();
      const record = captured.record;
      const id = record.candidate.identity;
      const entry = this.entries.get(id.requestId);
      if (
        !this.active ||
        !sameIdentity(this.active, id) ||
        !entry?.record ||
        !isDeepStrictEqual(entry.record, record) ||
        record.lookupOnly ||
        record.decision !== null
      ) {
        return {
          ok: false,
          error: failure(
            'DRAIN_EPOCH_STALE',
            'Drain reservation is not the active undecided epoch.',
            id.drainId,
          ),
        };
      }
      if (this.frozen !== null && sameIdentity(this.frozen.identity, id))
        return ok(clone(this.frozen));
      const targets = new Map<string, DrainTarget>();
      try {
        for (const source of producers) {
          for (const target of source.capture()) {
            if (
              target.producer !== source.producer ||
              !isOwner(target.owner) ||
              target.owner.brokerInstance !== this.host.brokerInstance ||
              !target.operationId ||
              !target.requestId
            )
              throw new Error('invalid captured identity');
            const previous = targets.get(target.operationId);
            if (previous !== undefined && !isDeepStrictEqual(previous, target))
              throw new Error('conflicting captured identity');
            targets.set(target.operationId, clone(target));
            if (
              targets.size > record.budget.targetCapacity ||
              targets.size > this.host.bounds.maxTargets
            ) {
              return {
                ok: false,
                error: failure(
                  'CONTROL_CAPACITY',
                  'Frozen operation inventory exceeds the funded bound.',
                  id.drainId,
                ),
              };
            }
          }
        }
      } catch {
        return {
          ok: false,
          error: failure(
            'INTERNAL',
            'Owning operation inventory is unavailable.',
            id.drainId,
          ),
        };
      }
      // Every unresolved admission in this broker must still have its exact owner.
      // Old-broker records are lookup-only; they do not grant cancellation authority.
      for (const admitted of this.host.records()) {
        if (
          admitted.kind !== 'operation' ||
          admitted.lookup.lookupKind !== 'operation' ||
          admitted.owner?.brokerInstance !== this.host.brokerInstance ||
          (admitted.lifecycleResolvedAt !== null &&
            admitted.reservationsReleased)
        )
          continue;
        const target = targets.get(admitted.lookup.operation.operationId);
        if (
          target === undefined ||
          target.requestId !== admitted.requestId ||
          !isDeepStrictEqual(target.owner, admitted.owner) ||
          (admitted.workerIncarnation !== null &&
            target.workerIncarnation !== admitted.workerIncarnation)
        ) {
          return {
            ok: false,
            error: failure(
              'INTERNAL',
              'An unresolved admission has no exact owning drain subject.',
              id.drainId,
            ),
          };
        }
      }
      const frozen: DrainFreeze = {
        identity: clone(id),
        targets: [...targets.values()].sort((a, b) =>
          a.operationId.localeCompare(b.operationId),
        ),
      };
      // No awaits between this capture and publication of the latch.
      this.latch = clone(id);
      this.frozen = frozen;
      return ok(clone(frozen));
    });
  }

  publish(commit: DrainStoreCommit): Promise<DrainResult<void>> {
    const captured = clone(commit);
    return this.host.serialize(() => this.adopt(captured));
  }

  releaseLatch(commit: DrainStoreCommit): Promise<DrainResult<void>> {
    const captured = clone(commit);
    return this.host.serialize(() => {
      const record = captured.record;
      const id = record.candidate.identity;
      const entry = this.entries.get(id.requestId);
      if (
        !this.latest ||
        !sameIdentity(this.latest, id) ||
        (this.active !== null && !sameIdentity(this.active, id)) ||
        record.lookupOnly ||
        !entry?.record ||
        !isDeepStrictEqual(entry.record, record)
      ) {
        return {
          ok: false,
          error: failure(
            'DRAIN_EPOCH_STALE',
            'A stale drain cannot reopen admission.',
            id.drainId,
          ),
        };
      }
      if (
        record.decision === null ||
        (record.decision.kind !== 'abort' && !record.resumed)
      ) {
        return {
          ok: false,
          error: failure(
            'DRAIN_NOT_DECIDED',
            'Drain has no committed reopen authority.',
            id.drainId,
          ),
        };
      }
      if (
        record.decision.kind === 'cancel' &&
        (record.targets === null ||
          record.targets.some(
            (p) =>
              p.observation.kind !== 'observed' ||
              !isDeepStrictEqual(p.observation.target, p.target) ||
              !p.observation.lifecycleResolved ||
              !p.observation.cleanup.complete ||
              p.observation.cleanup.certainty !== 'proved',
          ))
      ) {
        return {
          ok: false,
          error: failure(
            'DRAIN_NOT_QUIESCENT',
            'Captured operation cleanup remains unproved.',
            id.drainId,
          ),
        };
      }
      if (this.latch !== null && !sameIdentity(this.latch, id)) {
        return {
          ok: false,
          error: failure(
            'DRAIN_EPOCH_STALE',
            'A newer drain owns the admission stop.',
            id.drainId,
          ),
        };
      }
      this.latch = null;
      this.active = null;
      this.frozen = null;
      return ok(undefined);
    });
  }

  snapshot(): DrainAdmissionSnapshot {
    return this.latch === null
      ? { stopped: false, latestEpoch: clone(this.latest) }
      : { stopped: true, identity: clone(this.latch) };
  }

  /** Called inside ordinary admission after retained identity resolution. */
  refuseFresh(requestId: RequestId): OperationError | null {
    this.prune(this.host.now());
    if (this.entries.has(requestId))
      return {
        code: 'REQUEST_CONFLICT',
        phase: 'admission',
        retryable: false,
        message: 'Request identity belongs to a dedicated drain record.',
      };
    if (this.latch !== null)
      return {
        code: 'CAPACITY_EXCEEDED',
        phase: 'admission',
        retryable: true,
        dimension: 'drain',
        scope: 'global',
        retryAfterMs: 250,
        message: 'Fresh work is stopped by the active drain epoch.',
        drainId: this.latch.drainId,
      };
    return null;
  }

  private adopt(commit: DrainStoreCommit): DrainResult<void> {
    const record = commit.record;
    const entry = this.entries.get(record.candidate.identity.requestId);
    const frozenTargets =
      this.frozen !== null &&
      sameIdentity(this.frozen.identity, record.candidate.identity)
        ? this.frozen.targets
        : null;
    if (
      !entry ||
      !sameIdentity(entry.claim.identity, record.candidate.identity) ||
      !isDeepStrictEqual(entry.candidate, record.candidate) ||
      !isExactU64(commit.retryTimestamp) ||
      (frozenTargets !== null &&
        record.targets !== null &&
        !isDeepStrictEqual(
          record.targets.map((p) => p.target),
          frozenTargets,
        )) ||
      (entry.record !== null &&
        (record.version < entry.record.version ||
          (record.version === entry.record.version &&
            !isDeepStrictEqual(record, entry.record))))
    ) {
      return {
        ok: false,
        error: failure(
          'REQUEST_CONFLICT',
          'Drain publication does not match the retained identity/version.',
        ),
      };
    }
    if (
      entry.record === null &&
      this.active !== null &&
      sameIdentity(this.active, record.candidate.identity)
    ) {
      this.latest = clone(record.candidate.identity);
    }
    entry.record = clone(record);
    this.host.seedRetryTimestamp(commit.retryTimestamp);
    return ok(undefined);
  }

  private prune(now: number): void {
    for (const [requestId, entry] of this.entries) {
      const record = entry.record;
      if (
        record?.lifecycleResolvedAt === null ||
        record == null ||
        (this.active !== null &&
          sameIdentity(this.active, entry.claim.identity))
      )
        continue;
      const since = Math.max(
        record.lifecycleResolvedAt,
        record.candidate.requestIdTimestamp,
      );
      if (now - since >= this.host.bounds.requestRetentionMs)
        this.entries.delete(requestId);
    }
  }
}
