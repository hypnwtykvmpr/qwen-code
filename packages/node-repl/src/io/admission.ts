/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Durable serialized admission and recovery for the managed-I/O broker.
 *
 * The public seam is `AdmissionService` from `admission-types.ts`. This module
 * does not execute work, launch processes, open endpoints, inspect request
 * content, or call back into registry/session locks. Callers keep the documented
 * lock order and recheck their revocation signal at the actual dispatch barrier.
 */

import { randomBytes } from 'node:crypto';
import {
  closeSync,
  fsyncSync,
  openSync,
  readFileSync,
  writeSync,
} from 'node:fs';
import { performance } from 'node:perf_hooks';
import { join } from 'node:path';
import { withSessionHandle } from '../sessions/handles.js';

import { JournalError, JournalStore } from './journal.js';
import { SerializedDrainAdmission } from './drain-admission.js';
import type {
  DrainAdmissionCoordinator,
  DrainBounds,
} from './drain-contract.js';
import type { JournalOpenResult, JournalRecovery } from './journal.js';
import type {
  AdmissionCandidate,
  AdmissionDecision,
  AdmissionEvent,
  AdmissionKind,
  AdmissionRecord,
  AdmissionService,
  AdmissionSnapshot,
  RecordExpectation,
  ReservationPlan,
  TransitionDecision,
} from './admission-types.js';
import type {
  LostReason,
  OperationError,
  Owner,
  RequestId,
  RetryTimestamp,
} from './types.js';
import {
  isExactU64,
  isOwner,
  isPlainObject,
  parseRequestIdTimestamp,
} from './validation.js';

const DEFAULT_MAX_RECORDS = 100_000;
const DEFAULT_RETENTION_MS = 86_400_000;
const DEFAULT_MAX_CLOCK_SKEW_MS = 300_000;
const DEFAULT_MAX_FRAME_BYTES = 262_144;
const DEFAULT_COMPACT_AT_BYTES = 8_388_608;
const INSTALLATION_ID_FILE = 'installation-id';
const INSTALLATION_ID_PATTERN = /^[0-9a-f]{32}$/;

const KINDS: ReadonlySet<string> = new Set<AdmissionKind>([
  'session',
  'evaluation',
  'operation',
  'endpoint',
  'drain',
]);

const EVENT_KINDS: ReadonlySet<string> = new Set([
  'dispatch',
  'terminal',
  'lost',
  'resolve',
]);

export interface AdmissionServiceOptions {
  /** Injected runtime-resolved installation directory. */
  readonly directory: string;
  /** Effective logical capacity per reservation key. */
  readonly capacity: Readonly<Record<string, number>>;
  readonly maxRecords?: number;
  readonly retentionMs?: number;
  readonly maxClockSkewMs?: number;
  readonly maxFrameBytes?: number;
  readonly maxJournalBytes?: number;
  readonly compactAtBytes?: number;
  /** Wall clock sampled once for the startup retry seed. */
  readonly now?: () => number;
  /** Continuous elapsed-time source within this broker. */
  readonly monotonicNow?: () => number;
  /** Development fault probe; runs after a journal write and before fsync. */
  readonly beforeSync?: () => void | Promise<void>;
  /** Optional observer of newly submitted durable decisions, never replay reads. */
  readonly diagnostics?: {
    timing(
      stage: 'admission',
      durationMs: number,
      owner?: { readonly sessionId: string; readonly generation: number },
    ): void;
  };
}

interface NormalizedCandidate extends AdmissionCandidate {
  readonly requestIdTimestamp: RetryTimestamp;
}

interface PublishedView {
  readonly records: ReadonlyMap<RequestId, AdmissionRecord>;
  readonly reservations: ReservationPlan;
}

/** Scalar observations of the last published journal view; no record payloads. */
export interface AdmissionDiagnostics {
  readonly admissions: number;
  readonly pinned: number;
  readonly cap: number;
  readonly drainRetained: number;
  /** Actual journal writes in progress, excluding not-yet-started queued work. */
  readonly pendingWrites: number;
  readonly reservations: ReservationPlan;
  readonly capacity: Readonly<Record<string, number>>;
}

type Rejection = { ok: false; error: OperationError };
type Acceptance = { ok: true; value: NormalizedCandidate };

function makeError(
  code: OperationError['code'],
  phase: OperationError['phase'],
  message: string,
  extra: Partial<OperationError> = {},
): OperationError {
  return { code, phase, message, retryable: false, ...extra };
}

function clone<T>(value: T): T {
  return structuredClone(value);
}

function lostLookupError(): OperationError {
  return makeError(
    'INTERNAL',
    'cleanup',
    'owning process was lost; retained data remains',
    { certainty: 'uncertain' },
  );
}

function projectLostLookup(
  lookup: AdmissionCandidate['lookup'],
  reason: LostReason,
): AdmissionCandidate['lookup'] {
  if (lookup.lookupKind === 'operation') {
    return {
      lookupKind: 'operation',
      operation: {
        ...lookup.operation,
        terminal: 'lost',
        terminalCause: { kind: 'lost', reason },
        outputComplete: false,
        cleanupComplete: false,
        cleanupCertainty: 'uncertain',
      },
    };
  }
  if (lookup.lookupKind === 'evaluation') {
    return {
      lookupKind: 'evaluation',
      evaluation: {
        ...lookup.evaluation,
        phase: 'terminal',
        terminal: 'lost',
      },
    };
  }
  if (lookup.lookupKind === 'session') {
    return {
      lookupKind: 'session',
      session: {
        ...lookup.session,
        state: 'closed',
        expiresAt: null,
        activeJobs: 0,
      },
    };
  }
  if (lookup.lookupKind === 'endpoint') {
    return {
      lookupKind: 'endpoint',
      endpoint: {
        ...lookup.endpoint,
        state: 'failed',
        error: lostLookupError(),
      },
    };
  }
  return {
    lookupKind: 'drain',
    drain: {
      ...lookup.drain,
      state: 'lost',
      admission: 'stopped',
      cleanup: {
        ...lookup.drain.cleanup,
        complete: false,
        certainty: 'uncertain',
      },
    },
  };
}

function projectLostRecord(
  record: AdmissionRecord,
  reason: LostReason,
): AdmissionRecord {
  return {
    ...record,
    phase: 'lost',
    version: record.version + 1,
    lookup: projectLostLookup(record.lookup, reason),
    lifecycleResolvedAt: null,
    reservationsReleased: false,
    lostReason: reason,
  };
}

function projectOutwardRecord(record: AdmissionRecord): AdmissionRecord {
  if (record.phase !== 'lost' || record.reservationsReleased) {
    return clone(record);
  }
  return {
    ...clone(record),
    lookup: projectLostLookup(record.lookup, record.lostReason ?? 'unknown'),
  };
}

function sameOwner(left: Owner | null, right: Owner | null): boolean {
  if (left === null || right === null) {
    return left === right;
  }
  return (
    left.hostId === right.hostId &&
    left.brokerInstance === right.brokerInstance &&
    left.sessionId === right.sessionId &&
    left.generation === right.generation
  );
}

function normalizeReservations(value: unknown): ReservationPlan | null {
  if (!isPlainObject(value)) {
    return null;
  }
  const plan: Record<string, number> = {};
  for (const [key, amount] of Object.entries(value)) {
    if (key.length === 0 || !isExactU64(amount)) {
      return null;
    }
    plan[key] = amount;
  }
  return plan;
}

function normalizeCandidate(candidate: unknown): Acceptance | Rejection {
  if (!isPlainObject(candidate)) {
    return {
      ok: false,
      error: makeError(
        'ARGUMENT_INVALID',
        'admission',
        'candidate is not an object',
      ),
    };
  }
  const value = candidate as unknown as Partial<AdmissionCandidate>;
  const requestIdTimestamp = parseRequestIdTimestamp(value.requestId);
  if (requestIdTimestamp === null) {
    return {
      ok: false,
      error: makeError(
        'ARGUMENT_INVALID',
        'admission',
        'requestId is not a supported canonical identity',
      ),
    };
  }
  if (typeof value.kind !== 'string' || !KINDS.has(value.kind)) {
    return {
      ok: false,
      error: makeError(
        'ARGUMENT_INVALID',
        'admission',
        'admission kind is invalid',
      ),
    };
  }
  if (
    typeof value.canonicalHash !== 'string' ||
    value.canonicalHash.length === 0
  ) {
    return {
      ok: false,
      error: makeError(
        'ARGUMENT_INVALID',
        'admission',
        'canonicalHash must be a non-empty digest string',
      ),
    };
  }
  if (!(value.owner === null || isOwner(value.owner))) {
    return {
      ok: false,
      error: makeError(
        'ARGUMENT_INVALID',
        'admission',
        'owner snapshot is invalid',
      ),
    };
  }
  if (
    !(
      value.workerIncarnation === null ||
      typeof value.workerIncarnation === 'string'
    )
  ) {
    return {
      ok: false,
      error: makeError(
        'ARGUMENT_INVALID',
        'admission',
        'workerIncarnation must be null or a string',
      ),
    };
  }
  if (!(value.configVersion === null || isExactU64(value.configVersion))) {
    return {
      ok: false,
      error: makeError(
        'ARGUMENT_INVALID',
        'admission',
        'configVersion must be null or an exact integer',
      ),
    };
  }
  if (!isPlainObject(value.lookup) || value.lookup.lookupKind !== value.kind) {
    return {
      ok: false,
      error: makeError(
        'ARGUMENT_INVALID',
        'admission',
        'lookup kind must match the admission kind',
      ),
    };
  }
  const reservations = normalizeReservations(value.reservations);
  if (reservations === null) {
    return {
      ok: false,
      error: makeError(
        'ARGUMENT_INVALID',
        'admission',
        'reservations must be non-negative exact integers',
      ),
    };
  }

  return {
    ok: true,
    value: {
      requestId: value.requestId as RequestId,
      kind: value.kind,
      canonicalHash: value.canonicalHash,
      owner: value.owner === null ? null : clone(value.owner),
      workerIncarnation: value.workerIncarnation,
      configVersion: value.configVersion,
      lookup: clone(value.lookup),
      reservations,
      requestIdTimestamp,
    },
  };
}

function normalizeExpectation(expected: unknown): RecordExpectation | null {
  if (!isPlainObject(expected)) {
    return null;
  }
  const value = expected as unknown as Partial<RecordExpectation>;
  if (
    typeof value.requestId !== 'string' ||
    value.requestId.length === 0 ||
    !isExactU64(value.version) ||
    !(value.owner === null || isOwner(value.owner)) ||
    !(
      value.workerIncarnation === null ||
      typeof value.workerIncarnation === 'string'
    )
  ) {
    return null;
  }
  return {
    requestId: value.requestId,
    version: value.version,
    owner: value.owner === null ? null : clone(value.owner),
    workerIncarnation: value.workerIncarnation,
  };
}

function normalizeEvent(event: unknown): AdmissionEvent | null {
  if (!isPlainObject(event)) {
    return null;
  }
  const value = event as unknown as Partial<AdmissionEvent>;
  if (typeof value.kind !== 'string' || !EVENT_KINDS.has(value.kind)) {
    return null;
  }
  if (!isPlainObject(value.lookup)) {
    return null;
  }
  const lookup = clone(value.lookup);
  if (value.kind === 'dispatch') {
    if (typeof value.startToken !== 'string' || value.startToken.length === 0) {
      return null;
    }
    return { kind: 'dispatch', startToken: value.startToken, lookup };
  }
  if (value.kind === 'terminal') {
    return { kind: 'terminal', lookup };
  }
  if (value.kind === 'lost') {
    return { kind: 'lost', lookup };
  }
  return { kind: 'resolve', lookup };
}

function loadInstallationId(directory: string): string {
  const path = join(directory, INSTALLATION_ID_FILE);
  try {
    const existing = readFileSync(path, 'utf8').trim();
    if (!INSTALLATION_ID_PATTERN.test(existing)) {
      throw new JournalError(
        'corrupt-journal',
        'installation identity file is invalid',
        { file: INSTALLATION_ID_FILE },
      );
    }
    return existing;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== 'ENOENT') {
      throw error;
    }
  }
  const created = randomBytes(16).toString('hex');
  try {
    const fd = openSync(path, 'wx');
    try {
      writeSync(fd, created);
      fsyncSync(fd);
    } finally {
      closeSync(fd);
    }
    return created;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'EEXIST') {
      const existing = readFileSync(path, 'utf8').trim();
      if (INSTALLATION_ID_PATTERN.test(existing)) {
        return existing;
      }
    }
    throw error;
  }
}

export class DurableAdmissionService implements AdmissionService {
  readonly installationId: string;

  private readonly journal: JournalStore;
  private readonly records = new Map<RequestId, AdmissionRecord>();
  private readonly reservations = new Map<string, number>();
  private readonly startTokens = new Map<string, RequestId>();
  private readonly tokenByRequest = new Map<RequestId, string>();
  private readonly capacity: Readonly<Record<string, number>>;
  private readonly maxRecords: number;
  private readonly retentionMs: number;
  private readonly maxClockSkewMs: number;
  private readonly wallNow: () => number;
  private readonly monotonicNow: () => number;
  private readonly wallSeed: number;
  private readonly monotonicStart: number;
  private lastRetry: number;
  private retryAdjustment = 0;
  private recovered = false;
  private storageFailed = false;
  private storageCause: unknown = null;
  private warning: string | null = null;
  private isClosed = false;
  private queue: Promise<unknown> = Promise.resolve();
  private published: PublishedView;
  private readonly pendingRequests = new Set<RequestId>();
  private ready: Promise<void> | null = null;
  private reservedJournalBytes = 0;
  private readonly diagnosticSink: AdmissionServiceOptions['diagnostics'];
  private drainAdmission: SerializedDrainAdmission | null = null;

  private constructor(
    options: AdmissionServiceOptions,
    journal: JournalStore,
    loaded: JournalOpenResult,
    installationId: string,
  ) {
    this.diagnosticSink = options.diagnostics;
    this.capacity = { ...options.capacity };
    for (const [key, value] of Object.entries(this.capacity)) {
      if (key.length === 0 || !isExactU64(value)) {
        throw new RangeError(
          'capacity entries must be non-negative exact integers',
        );
      }
    }
    this.maxRecords = options.maxRecords ?? DEFAULT_MAX_RECORDS;
    this.retentionMs = options.retentionMs ?? DEFAULT_RETENTION_MS;
    this.maxClockSkewMs = options.maxClockSkewMs ?? DEFAULT_MAX_CLOCK_SKEW_MS;
    if (!isExactU64(this.maxRecords)) {
      throw new RangeError('maxRecords must be a non-negative exact integer');
    }
    if (!isExactU64(this.retentionMs) || this.retentionMs === 0) {
      throw new RangeError('retentionMs must be a positive exact integer');
    }
    if (!isExactU64(this.maxClockSkewMs)) {
      throw new RangeError(
        'maxClockSkewMs must be a non-negative exact integer',
      );
    }

    this.wallNow = options.now ?? Date.now;
    this.monotonicNow = options.monotonicNow ?? (() => performance.now());
    this.journal = journal;
    this.installationId = installationId;
    for (const record of loaded.records) {
      this.retain(record);
    }
    for (const record of loaded.uncertain) {
      if (!this.records.has(record.requestId)) {
        this.retain(record);
      }
    }
    const wall = Math.floor(this.wallNow());
    this.wallSeed = Math.max(
      loaded.retryTimestamp,
      Number.isFinite(wall) ? wall : 0,
    );
    this.monotonicStart = this.monotonicNow();
    this.lastRetry = this.wallSeed;
    for (const record of this.records.values()) {
      if (!record.reservationsReleased) {
        this.addReservations(record.reservations);
      }
    }
    this.pruneExpiredMemory(this.retryTimestamp());
    this.published = this.buildView();
  }

  static async open(
    options: AdmissionServiceOptions,
  ): Promise<DurableAdmissionService> {
    const journal = await JournalStore.open({
      directory: options.directory,
      maxFrameBytes: options.maxFrameBytes ?? DEFAULT_MAX_FRAME_BYTES,
      maxJournalBytes: options.maxJournalBytes,
      compactAtBytes: options.compactAtBytes ?? DEFAULT_COMPACT_AT_BYTES,
      beforeSync: options.beforeSync,
      now: options.now,
    });
    try {
      const installationId = loadInstallationId(journal.directory);
      const service = new DurableAdmissionService(
        options,
        journal,
        journal.loaded,
        installationId,
      );
      try {
        await service.recover();
      } catch (error) {
        await service.close();
        throw error;
      }
      return service;
    } catch (error) {
      await journal.close();
      throw error;
    }
  }

  get storageRecovery(): Readonly<JournalRecovery> {
    return this.journal.recovery;
  }

  get storageWarning(): string | null {
    return this.warning;
  }

  get closed(): boolean {
    return this.isClosed;
  }

  get pendingRequestIds(): readonly RequestId[] {
    return [...this.pendingRequests];
  }

  /** One coordinator shares the ordinary request index and transaction queue. */
  createDrainCoordinator(options: {
    readonly brokerInstance: string;
    readonly bounds: DrainBounds;
  }): DrainAdmissionCoordinator {
    this.assertOpen();
    if (this.drainAdmission !== null)
      throw new Error('drain coordinator already exists');
    const coordinator = new SerializedDrainAdmission({
      installationId: this.installationId,
      brokerInstance: options.brokerInstance,
      bounds: structuredClone(options.bounds),
      maxClockSkewMs: this.maxClockSkewMs,
      serialize: (action) => this.enqueue(action),
      ready: async () => {
        this.assertOpen();
        await this.ensureRecoveredInternal();
        if (this.storageFailed)
          throw new Error('ordinary admission storage remains uncertain');
      },
      now: () => this.retryTimestamp(),
      seedRetryTimestamp: (floor) => {
        const current = this.retryTimestamp();
        if (floor > current) this.retryAdjustment += floor - current;
        this.lastRetry = Math.max(current, floor);
      },
      records: () => [...this.records.values()],
      retained: (record, now) => this.isRetained(record, now),
    });
    this.drainAdmission = coordinator;
    return coordinator;
  }

  /** Does not join the transaction queue, reconcile, prune, or read the disk. */
  diagnostics(): AdmissionDiagnostics {
    const view = this.published;
    const now = this.retryTimestamp();
    let admissions = 0;
    let pinned = 0;
    let drainRetained = 0;
    for (const record of view.records.values()) {
      if (!this.isRetained(record, now)) continue;
      admissions += 1;
      if (!record.reservationsReleased || record.lifecycleResolvedAt === null) {
        pinned += 1;
      }
      if (record.lookup.lookupKind === 'drain') drainRetained += 1;
    }
    return Object.freeze({
      admissions,
      pinned,
      cap: this.maxRecords,
      drainRetained,
      pendingWrites: this.pendingRequests.size,
      reservations: Object.freeze({ ...view.reservations }),
      capacity: Object.freeze({ ...this.capacity }),
    });
  }

  retryTimestamp(): RetryTimestamp {
    this.assertOpen();
    const sample = this.monotonicNow();
    const elapsed = Number.isFinite(sample)
      ? Math.max(0, Math.floor(sample - this.monotonicStart))
      : 0;
    const next = this.wallSeed + elapsed + this.retryAdjustment;
    if (next > this.lastRetry) {
      this.lastRetry = next;
    }
    return this.lastRetry;
  }

  admitOrResolve(candidate: AdmissionCandidate): Promise<AdmissionDecision> {
    const started = this.diagnosticNow();
    return this.enqueue(async () => {
      const decision = await this.admitOrResolveInternal(candidate);
      // Cache hits and pre-transaction refusals did not submit a durable write.
      if (
        decision.kind === 'committed' ||
        (decision.kind === 'uncertain' && decision.record !== null)
      ) {
        const finished = this.diagnosticNow();
        if (started !== null && finished !== null && finished >= started) {
          const owner = decision.record?.owner;
          try {
            this.diagnosticSink?.timing(
              'admission',
              finished - started,
              owner == null
                ? undefined
                : { sessionId: owner.sessionId, generation: owner.generation },
            );
          } catch {
            /* Observation cannot change a durable decision. */
          }
        }
      }
      return decision;
    });
  }

  /**
   * PRC-01: persist a provisional row before an operation handle is published.
   * Idempotent per request id; the full admission supersedes the same row in
   * place, and recovery marks an unsuperseded row lost.
   */
  ensureProvisional(
    candidate: AdmissionCandidate,
  ): Promise<
    { ok: true; record: AdmissionRecord } | { ok: false; error: OperationError }
  > {
    return this.enqueue(async () => {
      try {
        await this.ensureRecoveredInternal();
      } catch (error) {
        this.markStorageFailure(error);
        return { ok: false, error: this.storageError('admission', error) };
      }
      if (this.storageFailed)
        return {
          ok: false,
          error: this.storageError('admission', this.storageCause),
        };
      const normalized = normalizeCandidate(candidate);
      if (!normalized.ok) return { ok: false, error: normalized.error };
      const value = normalized.value;
      const now = this.retryTimestamp();
      const existing = this.records.get(value.requestId);
      if (existing !== undefined) {
        if (!sameIdentity(existing, value))
          return {
            ok: false,
            error: makeError(
              'REQUEST_CONFLICT',
              'admission',
              'requestId was already admitted with different canonical parameters',
            ),
          };
        return { ok: true, record: clone(existing) };
      }
      const drainRefusal = this.drainAdmission?.refuseFresh(value.requestId);
      if (drainRefusal != null) return { ok: false, error: drainRefusal };
      const ageRefusal = this.requestIdAgeRefusal(
        value.requestIdTimestamp,
        now,
      );
      if (ageRefusal !== null) return { ok: false, error: ageRefusal };
      this.pruneExpiredMemory(now);
      if (this.records.size >= this.maxRecords)
        return {
          ok: false,
          error: makeError(
            'CAPACITY_EXCEEDED',
            'admission',
            'retained admission record cap is reached',
            { dimension: 'records', scope: 'global' },
          ),
        };
      const record: AdmissionRecord = {
        requestId: value.requestId,
        kind: value.kind,
        canonicalHash: value.canonicalHash,
        owner: value.owner,
        workerIncarnation: null,
        configVersion: value.configVersion,
        lookup: value.lookup,
        // Capacity is reserved by the full admission, never twice.
        reservations: {},
        version: 1,
        phase: 'admitted',
        provisional: true,
        requestIdTimestamp: value.requestIdTimestamp,
        admittedAt: now,
        lifecycleResolvedAt: null,
        reservationsReleased: false,
      };
      let frameBytes: number;
      try {
        this.verifyFutureFrames(record);
        frameBytes = this.journal.measurePut(record, now);
      } catch (error) {
        const rejection = this.journalRejection(error, 'admission');
        if (rejection !== null) return { ok: false, error: rejection };
        throw error;
      }
      const reserve = this.journalReserve(record);
      if (!this.hasJournalRoom(frameBytes, reserve))
        await this.maybeCompact(true);
      if (!this.hasJournalRoom(frameBytes, reserve))
        return {
          ok: false,
          error: makeError(
            'CAPACITY_EXCEEDED',
            'admission',
            'ordinary journal capacity including reserved control space is exhausted',
            { dimension: 'journal-bytes', scope: 'global' },
          ),
        };
      try {
        await this.journal.appendPut(record, now);
      } catch (error) {
        const rejection = this.journalRejection(error, 'admission');
        if (rejection !== null) return { ok: false, error: rejection };
        this.markStorageFailure(error);
        return { ok: false, error: this.storageError('admission', error) };
      }
      this.retain(record);
      this.publish();
      await this.maybeCompact();
      return { ok: true, record: clone(record) };
    });
  }

  /** Best-effort: an unsuperseded provisional row becomes lost, never guessed. */
  abandonProvisional(requestId: RequestId): Promise<void> {
    return this.enqueue(async () => {
      if (this.storageFailed) return;
      const record = this.records.get(requestId);
      if (record === undefined || record.provisional !== true) return;
      try {
        const { provisional: _provisional, ...base } = record;
        // This broker abandoned the row in-process: it knows the owner is gone
        // and knows nothing about a restart, so it does not name one.
        const lost = projectLostRecord(base as AdmissionRecord, 'unknown');
        const updated = { ...lost, version: record.version + 1 };
        await this.journal.appendPut(updated, this.retryTimestamp());
        this.retain(updated);
        this.publish();
      } catch (error) {
        // The write stays best-effort, but a failed append leaves storage
        // uncertain, and that must be marked before this serialization
        // releases so no later writer trusts the journal. Recovery marks an
        // unsuperseded row lost on restart.
        this.markStorageFailure(error);
      }
    });
  }

  /**
   * Best-effort: resolve an unsuperseded provisional row as the refusal that
   * stopped it. A refused start is a durable outcome, not a loss.
   */
  refuseProvisional(
    requestId: RequestId,
    error: OperationError,
  ): Promise<void> {
    return this.enqueue(async () => {
      if (this.storageFailed) return;
      const record = this.records.get(requestId);
      if (record === undefined || record.provisional !== true) return;
      if (
        record.kind !== 'operation' ||
        record.lookup.lookupKind !== 'operation'
      )
        return;
      try {
        const { provisional: _provisional, ...base } = record;
        const now = this.retryTimestamp();
        const refusal = clone(error);
        const refused: AdmissionRecord = {
          ...base,
          version: record.version + 1,
          phase: 'terminal',
          lifecycleResolvedAt: now,
          reservationsReleased: true,
          refusal,
          lookup: {
            lookupKind: 'operation',
            operation: {
              ...record.lookup.operation,
              state: 'draining',
              terminal: 'failed',
              terminalCause: { kind: 'launch-failure', error: refusal },
              outputComplete: false,
              // Nothing ran: there is no effect to clean up and no stream to
              // finalize, so absence is proved rather than pending.
              cleanupComplete: true,
              cleanupCertainty: 'proved',
            },
          },
        };
        await this.journal.appendPut(refused, now);
        this.retain(refused);
        this.publish();
      } catch (error) {
        // Unrecorded refusal: replay falls back to the retained provisional
        // row. The failed append still leaves storage uncertain, so mark it
        // before this serialization releases.
        this.markStorageFailure(error);
      }
    });
  }

  private diagnosticNow(): number | null {
    if (this.diagnosticSink === undefined) return null;
    try {
      const sample = this.monotonicNow();
      return Number.isFinite(sample) ? sample : null;
    } catch {
      return null;
    }
  }

  precheckFresh(requestId: RequestId): Promise<OperationError | null> {
    return (async () => {
      this.assertOpen();
      const stamp = parseRequestIdTimestamp(requestId);
      // Syntax belongs to the caller's structural validation and to the
      // admission decision itself; the precheck never invents a refusal.
      if (stamp === null) return null;
      try {
        await this.ensureReady();
      } catch {
        // Storage failure is reported by the admission decision, never here.
        return null;
      }
      if (this.storageFailed || this.pendingRequests.has(requestId)) {
        return null;
      }
      const now = this.retryTimestamp();
      // A retained record resolves before any request-ID age check.
      const existing = this.records.get(requestId);
      if (existing !== undefined && this.isRetained(existing, now)) {
        return null;
      }
      return this.requestIdAgeRefusal(stamp, now);
    })();
  }

  lookup(requestId: RequestId): Promise<AdmissionRecord | null> {
    return (async () => {
      this.assertOpen();
      await this.ensureReady();
      if (this.pendingRequests.has(requestId)) {
        throw this.pendingError();
      }
      const record = this.published.records.get(requestId);
      if (record === undefined) {
        return null;
      }
      if (!this.isRetained(record, this.retryTimestamp())) return null;
      const result = clone(record);
      // Older journal entries have the same identity fields but predate the
      // returned handle. Derive it without changing or replaying the record.
      if (result.lookup.lookupKind === 'session') {
        const session = result.lookup.session;
        if (
          typeof session.hostId === 'string' &&
          typeof session.brokerInstance === 'string' &&
          typeof session.sessionId === 'string' &&
          Number.isSafeInteger(session.generation)
        ) {
          result.lookup.session = withSessionHandle(session);
        }
      }
      return result;
    })();
  }

  transition(
    expected: RecordExpectation,
    event: AdmissionEvent,
  ): Promise<TransitionDecision> {
    return this.enqueue(() => this.transitionInternal(expected, event));
  }

  recover(): Promise<AdmissionSnapshot> {
    return (async () => {
      this.assertOpen();
      await this.ensureReady();
      return this.snapshotInternal();
    })();
  }

  expire(): Promise<number> {
    return this.enqueue(async () => {
      this.assertOpen();
      if (this.storageFailed) {
        throw this.storageCause instanceof Error
          ? this.storageCause
          : new Error('admission storage is uncertain');
      }
      await this.ensureRecoveredInternal();
      return this.expireInternal();
    });
  }

  close(): Promise<void> {
    return this.enqueue(async () => {
      if (this.isClosed) {
        return;
      }
      this.isClosed = true;
      this.startTokens.clear();
      this.tokenByRequest.clear();
      await this.journal.close();
    });
  }

  private enqueue<T>(operation: () => Promise<T> | T): Promise<T> {
    const run = this.queue.then(operation, operation);
    this.queue = run.then(
      () => undefined,
      () => undefined,
    );
    return run;
  }

  private pendingError(): OperationError {
    return makeError(
      'INTERNAL',
      'admission',
      'admission commit is still pending',
      {
        retryable: true,
        certainty: 'uncertain',
        nextStep: 'retry lookup after the admission settles',
      },
    );
  }

  private ensureReady(): Promise<void> {
    if (this.recovered) {
      return Promise.resolve();
    }
    if (this.ready === null) {
      this.ready = this.enqueue(() => this.ensureRecoveredInternal()).catch(
        (error: unknown) => {
          this.ready = null;
          throw error;
        },
      );
    }
    return this.ready;
  }

  private buildView(): PublishedView {
    const records = new Map<RequestId, AdmissionRecord>();
    for (const [requestId, record] of this.records) {
      records.set(requestId, projectOutwardRecord(record));
    }
    return {
      records,
      reservations: Object.fromEntries(this.reservations) as ReservationPlan,
    };
  }

  private publish(): void {
    this.published = this.buildView();
  }

  private journalReserve(record: AdmissionRecord): number {
    if (record.reservationsReleased) return 0;
    const frames =
      record.phase === 'admitted' ? 3 : record.phase === 'started' ? 2 : 1;
    return frames * this.journal.maximumFrameBytes;
  }

  private retain(record: AdmissionRecord): void {
    const previous = this.records.get(record.requestId);
    this.reservedJournalBytes +=
      this.journalReserve(record) -
      (previous === undefined ? 0 : this.journalReserve(previous));
    this.records.set(record.requestId, record);
  }

  private verifyFutureFrames(record: AdmissionRecord): void {
    const bound = Number.MAX_SAFE_INTEGER;
    const projected = { ...record, version: bound };
    this.journal.measurePut(projected, bound);
    if (record.reservationsReleased) return;
    this.journal.measurePut(
      {
        ...projected,
        reservationsReleased: true,
        lifecycleResolvedAt: bound,
      },
      bound,
    );
    if (record.phase === 'admitted' || record.phase === 'started') {
      // Frame-size measurement only: the reason changes no measured byte count.
      const lost = { ...projectLostRecord(record, 'unknown'), version: bound };
      this.journal.measurePut(lost, bound);
      this.journal.measurePut(
        {
          ...lost,
          reservationsReleased: true,
          lifecycleResolvedAt: bound,
        },
        bound,
      );
    }
  }

  private hasJournalRoom(frameBytes = 0, additionalReserve = 0): boolean {
    return (
      frameBytes + additionalReserve <=
      this.journal.journalLimit -
        this.journal.fileBytes -
        this.reservedJournalBytes
    );
  }

  private assertOpen(): void {
    if (this.isClosed) {
      throw new Error('admission service is closed');
    }
  }

  private async admitOrResolveInternal(
    candidate: AdmissionCandidate,
  ): Promise<AdmissionDecision> {
    try {
      await this.ensureRecoveredInternal();
    } catch (error) {
      this.markStorageFailure(error);
      return {
        kind: 'uncertain',
        record: null,
        error: this.storageError('admission', error),
      };
    }
    if (this.storageFailed) {
      return {
        kind: 'uncertain',
        record: null,
        error: this.storageError('admission', this.storageCause),
      };
    }

    const normalized = normalizeCandidate(candidate);
    if (!normalized.ok) {
      return { kind: 'rejected', error: normalized.error };
    }
    const value = normalized.value;
    const now = this.retryTimestamp();
    const existing = this.records.get(value.requestId);
    // PRC-01: a provisional row from this same start is superseded in place by
    // the full admission, never treated as a duplicate and never doubled.
    const provisional =
      existing !== undefined && existing.provisional === true ? existing : null;
    if (provisional !== null && !sameIdentity(provisional, value)) {
      return {
        kind: 'rejected',
        error: makeError(
          'REQUEST_CONFLICT',
          'admission',
          'requestId was already admitted with different canonical parameters',
        ),
      };
    }

    if (
      existing !== undefined &&
      provisional === null &&
      this.isRetained(existing, now)
    ) {
      if (!sameIdentity(existing, value)) {
        return {
          kind: 'rejected',
          error: makeError(
            'REQUEST_CONFLICT',
            'admission',
            'requestId was already admitted with different canonical parameters',
          ),
        };
      }
      return { kind: 'retained', record: clone(existing) };
    }
    if (existing !== undefined && provisional === null) {
      this.records.delete(existing.requestId);
    }

    const drainRefusal = this.drainAdmission?.refuseFresh(value.requestId);
    if (drainRefusal != null) return { kind: 'rejected', error: drainRefusal };

    const ageRefusal = this.requestIdAgeRefusal(value.requestIdTimestamp, now);
    if (ageRefusal !== null) return { kind: 'rejected', error: ageRefusal };

    this.pruneExpiredMemory(now);
    if (this.records.size >= this.maxRecords) {
      return {
        kind: 'rejected',
        error: makeError(
          'CAPACITY_EXCEEDED',
          'admission',
          'retained admission record cap is reached',
          { dimension: 'records', scope: 'global' },
        ),
      };
    }
    const capacityError = this.checkReservations(value.reservations);
    if (capacityError !== null) {
      return { kind: 'rejected', error: capacityError };
    }

    const record: AdmissionRecord = {
      requestId: value.requestId,
      kind: value.kind,
      canonicalHash: value.canonicalHash,
      owner: value.owner,
      workerIncarnation: value.workerIncarnation,
      configVersion: value.configVersion,
      lookup: value.lookup,
      reservations: value.reservations,
      version: provisional === null ? 1 : provisional.version + 1,
      phase: 'admitted',
      requestIdTimestamp: value.requestIdTimestamp,
      admittedAt: now,
      lifecycleResolvedAt: null,
      reservationsReleased: false,
    };

    let frameBytes: number;
    try {
      this.verifyFutureFrames(record);
      frameBytes = this.journal.measurePut(record, now);
    } catch (error) {
      const rejection = this.journalRejection(error, 'admission');
      if (rejection !== null) {
        return { kind: 'rejected', error: rejection };
      }
      throw error;
    }
    const reserve = this.journalReserve(record);
    if (!this.hasJournalRoom(frameBytes, reserve))
      await this.maybeCompact(true);
    if (!this.hasJournalRoom(frameBytes, reserve)) {
      return {
        kind: 'rejected',
        error: makeError(
          'CAPACITY_EXCEEDED',
          'admission',
          'ordinary journal capacity including reserved control space is exhausted',
          { dimension: 'journal-bytes', scope: 'global' },
        ),
      };
    }

    this.pendingRequests.add(record.requestId);

    try {
      await this.journal.appendPut(record, now);
    } catch (error) {
      const rejection = this.journalRejection(error, 'admission');
      if (rejection !== null) {
        this.pendingRequests.delete(record.requestId);
        return { kind: 'rejected', error: rejection };
      }
      this.markStorageFailure(error);
      const evidence: AdmissionRecord = {
        ...record,
        phase: 'lost',
        lookup: projectLostLookup(record.lookup, 'unknown'),
      };
      this.pendingRequests.delete(record.requestId);
      this.retain(evidence);
      this.addReservations(record.reservations);
      this.publish();
      try {
        await this.journal.writeUncertain(evidence);
      } catch {
        this.warning =
          'uncertain admission evidence could not be persisted; a crashed process may not retain it';
      }
      return {
        kind: 'uncertain',
        record: clone(evidence),
        error: this.storageError('admission', error),
      };
    }

    this.pendingRequests.delete(record.requestId);
    this.retain(record);
    this.addReservations(record.reservations);
    const startToken = randomBytes(16).toString('hex');
    this.startTokens.set(startToken, record.requestId);
    this.tokenByRequest.set(record.requestId, startToken);
    this.publish();
    await this.maybeCompact();
    return { kind: 'committed', record: clone(record), startToken };
  }

  private async transitionInternal(
    expected: RecordExpectation,
    event: AdmissionEvent,
  ): Promise<TransitionDecision> {
    try {
      await this.ensureRecoveredInternal();
    } catch (error) {
      this.markStorageFailure(error);
      return {
        kind: 'uncertain',
        record: null,
        error: this.storageError('running', error),
      };
    }
    if (this.storageFailed) {
      return {
        kind: 'uncertain',
        record: null,
        error: this.storageError('running', this.storageCause),
      };
    }

    const normalizedExpected = normalizeExpectation(expected);
    if (normalizedExpected === null) {
      return {
        kind: 'rejected',
        error: makeError(
          'ARGUMENT_INVALID',
          'running',
          'record expectation is invalid',
        ),
      };
    }
    const normalizedEvent = normalizeEvent(event);
    if (normalizedEvent === null) {
      return {
        kind: 'rejected',
        error: makeError('ARGUMENT_INVALID', 'running', 'event is invalid'),
      };
    }
    const expectation = normalizedExpected;
    const record = this.records.get(expectation.requestId);
    const now = this.retryTimestamp();
    if (record === undefined) {
      return {
        kind: 'rejected',
        error: makeError(
          'OPERATION_UNKNOWN',
          'running',
          'no admission record exists for this requestId',
        ),
      };
    }
    if (!this.isRetained(record, now)) {
      return {
        kind: 'rejected',
        error: makeError(
          'REQUEST_EXPIRED',
          'running',
          'the retained admission record has expired',
        ),
      };
    }
    if (expectation.version !== record.version) {
      return {
        kind: 'rejected',
        error: makeError(
          'REQUEST_CONFLICT',
          'running',
          'record version does not match the expected version',
        ),
      };
    }
    if (!sameOwner(expectation.owner, record.owner)) {
      return {
        kind: 'rejected',
        error: makeError(
          'OPERATION_NOT_OWNED',
          'running',
          'record owner does not match the captured owner',
        ),
      };
    }
    if (expectation.workerIncarnation !== record.workerIncarnation) {
      return {
        kind: 'rejected',
        error: makeError(
          'NATIVE_HANDLE_STALE',
          'running',
          'record worker incarnation does not match the captured value',
          {
            nextStep:
              'inspect retained results; do not dispatch new work for the old incarnation',
          },
        ),
      };
    }
    if (normalizedEvent.lookup.lookupKind !== record.kind) {
      return {
        kind: 'rejected',
        error: makeError(
          'ARGUMENT_INVALID',
          'running',
          'event lookup kind must match the admission kind',
        ),
      };
    }

    let updated: AdmissionRecord;
    if (normalizedEvent.kind === 'dispatch') {
      if (record.phase !== 'admitted') {
        return {
          kind: 'rejected',
          error: makeError(
            'REQUEST_CONFLICT',
            'running',
            'dispatch requires an admitted record',
          ),
        };
      }
      if (
        this.startTokens.get(normalizedEvent.startToken) !== record.requestId
      ) {
        return {
          kind: 'rejected',
          error: makeError(
            'REQUEST_CONFLICT',
            'running',
            'start token is not valid for this record',
          ),
        };
      }
      updated = {
        ...record,
        phase: 'started',
        version: record.version + 1,
        lookup: normalizedEvent.lookup,
      };
    } else if (normalizedEvent.kind === 'terminal') {
      if (record.phase !== 'admitted' && record.phase !== 'started') {
        return {
          kind: 'rejected',
          error: makeError(
            'REQUEST_CONFLICT',
            'running',
            'terminal requires an admitted or started record',
          ),
        };
      }
      updated = {
        ...record,
        phase: 'terminal',
        version: record.version + 1,
        lookup: normalizedEvent.lookup,
      };
    } else if (normalizedEvent.kind === 'lost') {
      if (record.phase !== 'admitted' && record.phase !== 'started') {
        return {
          kind: 'rejected',
          error: makeError(
            'REQUEST_CONFLICT',
            'running',
            'lost requires an admitted or started record',
          ),
        };
      }
      updated = {
        ...record,
        phase: 'lost',
        version: record.version + 1,
        lookup: normalizedEvent.lookup,
      };
    } else {
      if (record.phase !== 'terminal' && record.phase !== 'lost') {
        return {
          kind: 'rejected',
          error: makeError(
            'REQUEST_CONFLICT',
            'cleanup',
            'resolve requires a terminal or lost record',
          ),
        };
      }
      if (record.reservationsReleased) {
        return {
          kind: 'rejected',
          error: makeError(
            'REQUEST_CONFLICT',
            'cleanup',
            'reservations were already released for this record',
          ),
        };
      }
      updated = {
        ...record,
        version: record.version + 1,
        lookup: normalizedEvent.lookup,
        lifecycleResolvedAt: now,
        reservationsReleased: true,
      };
    }

    try {
      this.verifyFutureFrames(updated);
    } catch (error) {
      const rejection = this.journalRejection(error, 'running');
      if (rejection !== null) return { kind: 'rejected', error: rejection };
      throw error;
    }
    this.pendingRequests.add(record.requestId);

    try {
      await this.journal.appendPut(updated, now);
    } catch (error) {
      const rejection = this.journalRejection(error, 'running');
      if (rejection !== null) {
        this.pendingRequests.delete(record.requestId);
        return { kind: 'rejected', error: rejection };
      }
      this.markStorageFailure(error);
      // A journal failure in this process says nothing about a restart.
      const evidence = projectLostRecord(record, 'unknown');
      this.pendingRequests.delete(record.requestId);
      this.retain(evidence);
      this.publish();
      return {
        kind: 'uncertain',
        record: clone(evidence),
        error: this.storageError('running', error),
      };
    }

    this.pendingRequests.delete(record.requestId);
    this.retain(updated);
    if (normalizedEvent.kind === 'dispatch') {
      this.startTokens.delete(normalizedEvent.startToken);
      this.tokenByRequest.delete(updated.requestId);
    } else {
      this.revokeStartToken(updated.requestId);
      if (normalizedEvent.kind === 'resolve') {
        this.releaseReservations(record.reservations);
        try {
          await this.journal.clearUncertain(updated.requestId);
        } catch {
          this.warning =
            'uncertainty marker cleanup failed; the durable journal record remains authoritative';
        }
      }
    }
    this.publish();
    await this.maybeCompact();
    return { kind: 'committed', record: clone(updated) };
  }

  private async ensureRecoveredInternal(): Promise<void> {
    if (this.recovered) {
      return;
    }
    for (const record of this.records.values()) this.verifyFutureFrames(record);
    if (!this.hasJournalRoom()) {
      await this.maybeCompact(true);
      if (!this.hasJournalRoom()) {
        throw new JournalError(
          'journal-too-large',
          'journal bounds cannot fund retained lifecycle transitions',
        );
      }
    }
    const now = this.retryTimestamp();
    for (const record of [...this.records.values()]) {
      if (record.phase !== 'admitted' && record.phase !== 'started') {
        continue;
      }
      // Startup recovery runs in a new broker: this is the one caller that
      // knows a restart happened, and the only one that names it.
      const lost = projectLostRecord(record, 'broker-restart');
      await this.journal.appendPut(lost, now);
      this.retain(lost);
    }
    this.recovered = true;
    this.publish();
    await this.maybeCompact();
  }

  private async expireInternal(): Promise<number> {
    const now = this.retryTimestamp();
    const expired: RequestId[] = [];
    for (const [requestId, record] of this.records) {
      if (this.isExpired(record, now)) {
        expired.push(requestId);
      }
    }
    if (expired.length === 0) {
      return 0;
    }
    for (const requestId of expired) {
      this.records.delete(requestId);
      this.revokeStartToken(requestId);
      try {
        await this.journal.clearUncertain(requestId);
      } catch {
        this.warning =
          'expired uncertainty marker cleanup failed; the marker is redundant once released';
      }
    }
    try {
      await this.journal.compact(
        [...this.records.values()],
        now,
        this.reservedJournalBytes,
      );
      this.warning = null;
    } catch {
      this.warning =
        'expired records remain in the authoritative journal until compaction succeeds';
    }
    this.publish();
    return expired.length;
  }

  private snapshotInternal(): AdmissionSnapshot {
    const now = this.retryTimestamp();
    return {
      retryTimestamp: now,
      records: [...this.published.records.values()]
        .filter((record) => this.isRetained(record, now))
        .map((record) => clone(record)),
      reservations: { ...this.published.reservations },
    };
  }

  /**
   * The request-ID age rule of a fresh admission: more than maxClockSkewMs
   * ahead of the retry timestamp is REQUEST_CLOCK_SKEW, and at or beyond the
   * retention window is REQUEST_EXPIRED. Both admitOrResolve and
   * precheckFresh apply exactly this rule.
   */
  private requestIdAgeRefusal(
    requestIdTimestamp: RetryTimestamp,
    now: RetryTimestamp,
  ): OperationError | null {
    if (requestIdTimestamp - now > this.maxClockSkewMs) {
      return makeError(
        'REQUEST_CLOCK_SKEW',
        'admission',
        'requestId timestamp is too far in the future',
        { retryable: true },
      );
    }
    if (now - requestIdTimestamp >= this.retentionMs) {
      return makeError(
        'REQUEST_EXPIRED',
        'admission',
        'requestId is at or beyond the retry-deduplication retention window',
      );
    }
    return null;
  }

  private isRetained(record: AdmissionRecord, now: RetryTimestamp): boolean {
    if (!record.reservationsReleased || record.lifecycleResolvedAt === null) {
      return true;
    }
    return (
      now <
      Math.max(record.lifecycleResolvedAt, record.requestIdTimestamp) +
        this.retentionMs
    );
  }

  private isExpired(record: AdmissionRecord, now: RetryTimestamp): boolean {
    return !this.isRetained(record, now);
  }

  private pruneExpiredMemory(now: RetryTimestamp): void {
    for (const [requestId, record] of this.records) {
      if (!this.isRetained(record, now)) {
        this.records.delete(requestId);
      }
    }
  }

  private checkReservations(plan: ReservationPlan): OperationError | null {
    for (const [key, amount] of Object.entries(plan)) {
      if (amount === 0) {
        continue;
      }
      const limit = this.capacity[key];
      if (limit === undefined) {
        return makeError(
          'CAPACITY_EXCEEDED',
          'admission',
          'no logical capacity is configured for this reservation key',
          { dimension: key, scope: 'global' },
        );
      }
      const used = this.reservations.get(key) ?? 0;
      if (used + amount > limit) {
        return makeError(
          'CAPACITY_EXCEEDED',
          'admission',
          'logical reservation capacity would be exceeded',
          { dimension: key, scope: 'global', retryable: true },
        );
      }
    }
    return null;
  }

  private addReservations(plan: ReservationPlan): void {
    for (const [key, amount] of Object.entries(plan)) {
      this.reservations.set(key, (this.reservations.get(key) ?? 0) + amount);
    }
  }

  private releaseReservations(plan: ReservationPlan): void {
    for (const [key, amount] of Object.entries(plan)) {
      const remaining = (this.reservations.get(key) ?? 0) - amount;
      if (remaining <= 0) {
        this.reservations.delete(key);
      } else {
        this.reservations.set(key, remaining);
      }
    }
  }

  private revokeStartToken(requestId: RequestId): void {
    const token = this.tokenByRequest.get(requestId);
    if (token !== undefined) {
      this.startTokens.delete(token);
      this.tokenByRequest.delete(requestId);
    }
  }

  private journalRejection(
    error: unknown,
    phase: OperationError['phase'],
  ): OperationError | null {
    if (!(error instanceof JournalError)) {
      return null;
    }
    if (error.code === 'frame-too-large') {
      return makeError(
        'CAPACITY_EXCEEDED',
        phase,
        'admission metadata exceeds the journal frame bound',
        { dimension: 'journal-frame', scope: 'global' },
      );
    }
    if (error.code === 'journal-too-large') {
      return makeError(
        'CAPACITY_EXCEEDED',
        phase,
        'admission journal byte budget is exhausted',
        { dimension: 'journal-bytes', scope: 'global', retryable: true },
      );
    }
    return null;
  }

  private markStorageFailure(error: unknown): void {
    this.storageFailed = true;
    this.storageCause = error;
  }

  private storageError(
    phase: OperationError['phase'],
    cause: unknown,
  ): OperationError {
    return makeError(
      'INTERNAL',
      phase,
      'admission storage is in an uncertain state',
      {
        retryable: false,
        scope:
          cause instanceof JournalError
            ? `journal:${cause.code}`
            : 'admission-journal',
        nextStep:
          'reopen the installation journal and verify the last durable frame before admitting or transitioning work',
      },
    );
  }

  private async maybeCompact(force = false): Promise<void> {
    if (!force && !this.journal.shouldCompact()) {
      return;
    }
    try {
      await this.journal.compact(
        [...this.records.values()],
        this.retryTimestamp(),
        this.reservedJournalBytes,
      );
      this.warning = null;
    } catch {
      this.warning =
        'journal compaction failed; the append log remains authoritative';
    }
  }
}

function sameIdentity(
  record: AdmissionRecord,
  candidate: NormalizedCandidate,
): boolean {
  return (
    record.kind === candidate.kind &&
    record.canonicalHash === candidate.canonicalHash &&
    record.configVersion === candidate.configVersion &&
    sameOwner(record.owner, candidate.owner)
  );
}
