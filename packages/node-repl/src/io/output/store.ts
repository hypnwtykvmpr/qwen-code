/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Installation-scoped output and artifact store.
 *
 * The store owns capture ingestion, bounded reads and previews, managed artifact
 * data, quota and retention. It is usable without a live session, reconstructs
 * manifests and quota before it resolves, and never fabricates completeness,
 * replay authority or an artifact identity.
 */

import { open as openFile, stat } from 'node:fs/promises';
import { resolve } from 'node:path';
import { performance } from 'node:perf_hooks';

import type {
  ArtifactOrigin,
  ArtifactReceipt,
  BoundedOutput,
  ExactU64,
  GapRecord,
  StreamRef,
  TimingCoverage,
  TimingUnavailableReason,
} from '../types.js';
import type {
  AdmissionDecision,
  AdmissionRecord,
  TransitionDecision,
} from '../admission-types.js';
import type {
  CapturePreparation,
  CaptureReadRequest,
  OutputCapture,
  OutputDiagnosticSnapshot,
  OutputPrepareOptions,
  OutputReadRequest,
  OutputReadResult,
  OutputReservation,
  OutputResult,
  OutputStore,
  OutputStoreContext,
  PreviewRequest,
} from '../output-contract.js';
import type { ExportOutcome } from '../artifacts/export.js';
import { exportManaged } from '../artifacts/export.js';
import type { OrphanEvidence, StoredArtifact } from '../artifacts/catalog.js';
import { ArtifactCatalog, originKey } from '../artifacts/catalog.js';
import { ArtifactQuota } from '../artifacts/quota.js';
import {
  isContained,
  managedPath,
  openManagedRoot,
  removeManagedFile,
  verifyManagedDirectory,
} from '../artifacts/paths.js';
import type { ManagedRoot } from '../artifacts/paths.js';
import { isReadableArtifactState } from '../artifacts/retention.js';
import { readGapSidecar } from '../artifacts/gaps.js';
import { isArtifactOrigin, isExactU64, isOwner } from '../validation.js';
import { Capture, captureStreamKey } from './capture-store.js';
import type { CaptureContext } from './capture-store.js';
import { ResidentLedger } from './ledger.js';
import type { LedgerReservation } from './ledger.js';
import { TimingLedger, timingCaps } from './timing-ledger.js';
import { normalizeCapturePolicy } from './policy.js';
import { previewPage, readPage } from './reader.js';
import type { ReadSource } from './reader.js';
import { TIMING_RECORD_BYTES, TimingIndex } from './timing.js';
import { observeOutputError, observeRendering } from './observer.js';

const ARTIFACT_PAGE_MAX = 100;

function fail(
  code: import('../types.js').ErrorCode,
  phase: import('../types.js').OperationError['phase'],
  message: string,
  extra: Partial<import('../types.js').OperationError> = {},
): import('../types.js').OperationError {
  return { code, phase, message, retryable: false, ...extra };
}

function sameOwner(
  a: AdmissionRecord['owner'],
  b: AdmissionRecord['owner'],
): boolean {
  if (a === null || b === null) {
    return a === b;
  }
  return (
    a.hostId === b.hostId &&
    a.brokerInstance === b.brokerInstance &&
    a.sessionId === b.sessionId &&
    a.generation === b.generation
  );
}

function sameResource(
  record: AdmissionRecord,
  origin: ArtifactOrigin,
): boolean {
  const lookup = record.lookup;
  return origin.kind === 'operation'
    ? record.kind === 'operation' &&
        lookup.lookupKind === 'operation' &&
        lookup.operation.operationId === origin.operationId
    : record.kind === 'endpoint' &&
        lookup.lookupKind === 'endpoint' &&
        lookup.endpoint.endpointId === origin.endpointId;
}

function streamNameFor(stream: StreamRef): 'stdout' | 'stderr' | 'terminal' {
  switch (stream.kind) {
    case 'process-stderr':
      return 'stderr';
    case 'terminal-output':
    case 'terminal-input':
      return 'terminal';
    default:
      return 'stdout';
  }
}

function streamRefForOrigin(
  origin: ArtifactOrigin,
  finalOffset: ExactU64 | null,
): StreamRef {
  const kind =
    origin.kind === 'operation'
      ? origin.name === 'stderr'
        ? 'process-stderr'
        : origin.name === 'terminal'
          ? 'terminal-output'
          : 'process-stdout'
      : origin.endpointKind === 'file-source'
        ? 'file-source'
        : 'pipe';
  return {
    owner: origin.owner,
    workerIncarnation: origin.workerIncarnation,
    operationId: origin.kind === 'operation' ? origin.operationId : null,
    endpointId: origin.kind === 'endpoint' ? origin.endpointId : null,
    streamNumber: origin.streamNumber,
    kind,
    direction: 'out',
    media:
      origin.kind === 'operation' && origin.name === 'terminal'
        ? 'terminal'
        : 'bytes',
    halfClose: 'unsupported',
    finalOffset,
  };
}

function nameForOrigin(
  origin: ArtifactOrigin,
): 'stdout' | 'stderr' | 'terminal' {
  if (origin.kind === 'operation') {
    return origin.name;
  }
  return 'stdout';
}

function validatePreparation(
  preparation: CapturePreparation,
  limits: import('../types.js').LimitSet,
): import('../types.js').OperationError | null {
  if (!isArtifactOrigin(preparation.origin)) {
    return fail(
      'ARGUMENT_INVALID',
      'admission',
      'capture origin is not canonical',
    );
  }
  const { origin, stream } = preparation;
  if (!isOwner(stream.owner) || !sameOwner(stream.owner, origin.owner)) {
    return fail(
      'ARGUMENT_INVALID',
      'admission',
      'capture stream owner does not match the capture origin',
    );
  }
  if (stream.workerIncarnation !== origin.workerIncarnation)
    return fail(
      'ARGUMENT_INVALID',
      'admission',
      'capture stream incarnation does not match its origin',
    );
  if (
    stream.direction !== 'out' ||
    !isExactU64(stream.streamNumber) ||
    stream.streamNumber !== origin.streamNumber
  ) {
    return fail(
      'ARGUMENT_INVALID',
      'admission',
      'capture stream identity is inconsistent',
    );
  }
  if (origin.kind === 'operation') {
    if (stream.operationId !== origin.operationId) {
      return fail(
        'ARGUMENT_INVALID',
        'admission',
        'a captured stream must address the same operation as its origin',
      );
    }
  } else if (stream.endpointId !== origin.endpointId) {
    return fail(
      'ARGUMENT_INVALID',
      'admission',
      'a captured stream must address the same endpoint as its origin',
    );
  }
  if (stream.media !== 'bytes' && stream.media !== 'terminal') {
    return fail(
      'ARGUMENT_INVALID',
      'admission',
      'capture media is not canonical',
    );
  }
  if (
    !isExactU64(preparation.producerBufferedBytes) ||
    !isExactU64(preparation.maxBatchBytes) ||
    preparation.maxBatchBytes === 0 ||
    preparation.maxBatchBytes > limits.bytes.rawChunkMax
  ) {
    return fail(
      'ARGUMENT_INVALID',
      'admission',
      'producer buffer bounds must be exact byte counts within the raw chunk ceiling',
      { dimension: 'bytes.rawChunkMax' },
    );
  }
  return null;
}

type TombstoneOutcome =
  | { ok: true; releasedAt: string }
  | { ok: false; error: import('../types.js').OperationError };

class Reservation implements OutputReservation {
  readonly captures: readonly OutputCapture[];

  private state:
    | 'prepared'
    | 'admitted'
    | 'opened'
    | 'released'
    | 'uncertain'
    | 'resolved' = 'prepared';
  private bound: AdmissionRecord | null = null;
  private opening: Promise<OutputResult<void>> | null = null;
  private closing = false;
  private readonly closeController = new AbortController();

  constructor(
    private readonly store: DurableOutputStore,
    private readonly internal: readonly Capture[],
    private readonly releaseInternalBuffers: () => void,
  ) {
    this.captures = internal;
  }

  settleAdmission(decision: AdmissionDecision): OutputResult<void> {
    const record = decision.kind === 'rejected' ? null : decision.record;
    if (decision.kind === 'rejected') {
      if (this.state === 'prepared') {
        this.releaseUnopened();
        return { ok: true, value: undefined };
      }
      return {
        ok: false,
        error: fail(
          'REQUEST_CONFLICT',
          'admission',
          'a rejection cannot be applied after binding',
        ),
      };
    }
    if (record === null) {
      if (decision.kind === 'uncertain') this.state = 'uncertain';
      return {
        ok: false,
        error: fail(
          'INTERNAL',
          'admission',
          'an admission decision carried no record',
          {
            certainty: 'uncertain',
          },
        ),
      };
    }
    if (record.requestId !== this.internal[0]!.origin.requestId) {
      return {
        ok: false,
        error: fail(
          'REQUEST_CONFLICT',
          'admission',
          'the decision addresses another request',
        ),
      };
    }
    if (!sameOwner(record.owner, this.internal[0]!.origin.owner)) {
      return {
        ok: false,
        error: fail(
          'REQUEST_CONFLICT',
          'admission',
          'the decision addresses another owner',
        ),
      };
    }
    if (this.bound !== null) {
      return this.bound.requestId === record.requestId &&
        this.bound.version === record.version &&
        sameOwner(this.bound.owner, record.owner)
        ? { ok: true, value: undefined }
        : {
            ok: false,
            error: fail(
              'REQUEST_CONFLICT',
              'admission',
              'a conflicting admission decision was supplied',
            ),
          };
    }

    if (decision.kind === 'retained') {
      if (this.state === 'uncertain') {
        const origin = this.internal[0]!.origin;
        if (
          !sameResource(record, origin) ||
          record.workerIncarnation !== origin.workerIncarnation
        ) {
          return {
            ok: false,
            error: fail(
              'REQUEST_CONFLICT',
              'admission',
              'the retained record does not match the uncertain resource',
            ),
          };
        }
        // A late retained result reconciles identity, not cleanup or dispatch.
        // This reservation may still own native work from the uncertain call.
        this.bound = structuredClone(record);
        return { ok: true, value: undefined };
      }
      this.releaseUnopened();
      return { ok: true, value: undefined };
    }
    if (decision.kind === 'uncertain') {
      this.bound = structuredClone(record);
      this.state = 'uncertain';
      return { ok: true, value: undefined };
    }
    this.bound = structuredClone(record);
    this.state = 'admitted';
    return { ok: true, value: undefined };
  }

  rollbackUnsubmitted(): OutputResult<void> {
    if (this.state !== 'prepared') {
      return {
        ok: false,
        error: fail(
          'REQUEST_CONFLICT',
          'admission',
          'only an unsubmitted reservation can be rolled back',
        ),
      };
    }
    this.releaseUnopened();
    return { ok: true, value: undefined };
  }

  openSinks(
    dispatch: Extract<TransitionDecision, { kind: 'committed' }>,
    signal: AbortSignal,
  ): Promise<OutputResult<void>> {
    if (this.closing)
      return Promise.resolve({
        ok: false,
        error: fail(
          'OPERATION_TERMINAL',
          'close',
          'Sink cleanup has already started.',
        ),
      });
    if (this.opening === null) {
      this.opening = this.runOpening(
        dispatch,
        AbortSignal.any([signal, this.closeController.signal]),
      );
    }
    return this.opening;
  }

  private async runOpening(
    dispatch: Extract<TransitionDecision, { kind: 'committed' }>,
    signal: AbortSignal,
  ): Promise<OutputResult<void>> {
    if (this.state !== 'admitted' || this.bound === null) {
      return {
        ok: false,
        error: fail(
          'REQUEST_CONFLICT',
          'launch',
          'sink opening requires a newly committed admission',
        ),
      };
    }
    const authority = this.openingAuthority(dispatch.record);
    if (authority !== null) {
      return { ok: false, error: authority };
    }
    for (const capture of this.internal) {
      if (signal.aborted) {
        await capture.closeUnopened();
        return {
          ok: false,
          error: fail(
            'OPERATION_TERMINAL',
            'launch',
            'sink opening was revoked before capture creation',
            { certainty: 'proved' },
          ),
        };
      }
      const failure = await capture.open(signal);
      if (failure !== null) {
        await capture.closeUnopened();
        return { ok: false, error: failure };
      }
    }
    this.state = 'opened';
    return { ok: true, value: undefined };
  }

  private openingAuthority(
    record: AdmissionRecord,
  ): import('../types.js').OperationError | null {
    const bound = this.bound;
    if (bound === null) {
      return fail(
        'REQUEST_CONFLICT',
        'launch',
        'no admission is bound to this reservation',
      );
    }
    if (
      record.requestId !== bound.requestId ||
      record.kind !== bound.kind ||
      !sameOwner(record.owner, bound.owner) ||
      record.workerIncarnation !== bound.workerIncarnation ||
      record.configVersion !== bound.configVersion
    ) {
      return fail(
        'REQUEST_CONFLICT',
        'launch',
        'the dispatch decision does not belong to this capture identity',
      );
    }
    if (record.phase !== 'started' || record.version <= bound.version) {
      return fail(
        'REQUEST_CONFLICT',
        'launch',
        'a committed dispatch transition is required before sinks are created',
      );
    }
    return null;
  }

  async releaseAfterResolution(
    record: AdmissionRecord,
  ): Promise<OutputResult<void>> {
    if (this.state === 'released') {
      return {
        ok: false,
        error: fail(
          'REQUEST_CONFLICT',
          'cleanup',
          'a released reservation holds no transient credits to settle',
        ),
      };
    }
    if (record.requestId !== this.internal[0]!.origin.requestId) {
      return {
        ok: false,
        error: fail(
          'REQUEST_CONFLICT',
          'cleanup',
          'the record addresses another request',
        ),
      };
    }
    if (!sameOwner(record.owner, this.internal[0]!.origin.owner)) {
      return {
        ok: false,
        error: fail(
          'REQUEST_CONFLICT',
          'cleanup',
          'the record addresses another owner',
        ),
      };
    }
    if (record.lifecycleResolvedAt === null) {
      return {
        ok: false,
        error: fail(
          'REQUEST_CONFLICT',
          'cleanup',
          'transient credits are released only after a durable lifecycle resolution',
        ),
      };
    }
    if (
      !record.reservationsReleased ||
      !sameResource(record, this.internal[0]!.origin) ||
      (record.phase !== 'terminal' && record.phase !== 'lost') ||
      record.workerIncarnation !== this.internal[0]!.origin.workerIncarnation ||
      (this.bound !== null &&
        (record.kind !== this.bound.kind ||
          record.configVersion !== this.bound.configVersion ||
          record.canonicalHash !== this.bound.canonicalHash ||
          record.version < this.bound.version ||
          (record.version === this.bound.version &&
            !(
              (this.bound.phase === 'terminal' ||
                this.bound.phase === 'lost') &&
              this.bound.phase === record.phase &&
              this.bound.reservationsReleased &&
              this.bound.lifecycleResolvedAt !== null &&
              this.bound.lifecycleResolvedAt === record.lifecycleResolvedAt
            )))) ||
      this.internal.some(
        (capture) => capture.pendingOperations > 0 || capture.ownsOpenHandles,
      )
    )
      return {
        ok: false,
        error: fail(
          'REQUEST_CONFLICT',
          'cleanup',
          'Resolution must match the captured record after owned I/O and handle cleanup.',
        ),
      };
    const deadline =
      record.lifecycleResolvedAt +
      this.store.limits.records.completedRetentionMs;
    for (const capture of this.internal) {
      capture.releaseTransient();
      capture.setRetirementDeadline(deadline);
    }
    this.releaseInternalBuffers();
    this.state = 'resolved';
    return { ok: true, value: undefined };
  }

  async closeSinks(): Promise<
    OutputResult<{ complete: boolean; pending: StreamRef[] }>
  > {
    this.closing = true;
    this.closeController.abort();
    for (const capture of this.internal) capture.stopIntake();
    const deadline =
      performance.now() + this.store.limits.cancellation.cleanupObjectiveMs;
    const openingSettled =
      this.opening === null || (await settleWithin(this.opening, deadline));
    const pending: StreamRef[] = [];
    for (const capture of this.internal) {
      const settled = await settleWithin(capture.settleIo(), deadline);
      if (settled && capture.pendingOperations === 0 && capture.ownsOpenHandles)
        await settleWithin(capture.releaseHandles(), deadline);
      if (
        !openingSettled ||
        !settled ||
        capture.pendingOperations > 0 ||
        capture.ownsOpenHandles
      )
        pending.push(capture.stream);
    }
    return { ok: true, value: { complete: pending.length === 0, pending } };
  }

  private releaseUnopened(): void {
    this.state = 'released';
    for (const capture of this.internal) {
      capture.discardPrepared();
      this.store.forget(capture.stream);
    }
    this.releaseInternalBuffers();
  }
}

/** Development fault probes; the production factory passes none. */
export interface OutputStoreProbes {
  /** Await here while an append credit is still outstanding. */
  readonly holdAppend?: () => Promise<void>;
  /** Await here while finalization is in flight. */
  readonly holdFinalize?: () => Promise<void>;
  /** Await here while a receipt read/export pin is held. */
  readonly holdReceiptIo?: () => Promise<void>;
  /**
   * Replace one capture data write with this OS error, so a deterministic
   * disk-full path can be asserted. The production factory passes none, and no
   * MCP input reaches this probe.
   */
  readonly writeFault?: () => NodeJS.ErrnoException | null;
  /**
   * Interval of the background retention sweep in milliseconds; null disables
   * it so a test can drive expireArtifacts() alone. Defaults to
   * RETENTION_SWEEP_MS.
   */
  readonly retentionSweepMs?: number | null;
}

/**
 * Production reclamation cadence (artifacts.md section 4, ART-07): expired
 * artifacts, overdue tombstones and expired orphan evidence are deleted and
 * their quota returned without waiting for a caller to touch them.
 */
export const RETENTION_SWEEP_MS = 1_000;

export interface OutputStoreDiagnostics {
  readonly recoveryWarnings: readonly string[];
  readonly quarantined: readonly string[];
  readonly orphanEvidence: number;
  readonly artifactCount: number;
  readonly quotaUsed: number;
  readonly quotaLimit: number;
  readonly captureCount: number;
  readonly closed: boolean;
  readonly recoveryComplete: boolean;
  readonly timingBytes: number;
  readonly timingLimit: number;
  readonly gapDiskBytes: number;
}

export class DurableOutputStore implements OutputStore {
  private readonly captures = new Map<string, Capture>();
  private readonly pendingReadCleanup = new Set<{
    close: () => Promise<void>;
    releasePin: () => void;
    stream: StreamRef;
    retiring: Promise<void> | null;
  }>();
  private readonly deletions = new Map<string, Promise<TombstoneOutcome>>();
  private readonly recoveryWarnings: string[];
  private readonly quarantined: string[];
  private readonly recoveryComplete: boolean;
  private readonly timingLedger: TimingLedger;
  private closed = false;
  private sweepTimer: NodeJS.Timeout | null = null;
  private sweeping: Promise<void> | null = null;

  private constructor(
    private readonly context: OutputStoreContext,
    readonly limits: import('../types.js').LimitSet,
    private readonly root: ManagedRoot,
    private readonly ledger: ResidentLedger,
    private readonly quota: ArtifactQuota,
    private readonly catalog: ArtifactCatalog,
    private readonly gapDiskLedger: ResidentLedger,
    timingLedger: TimingLedger,
    private readonly probes: OutputStoreProbes,
    report: { warnings: string[]; quarantined: string[]; complete: boolean },
  ) {
    this.recoveryWarnings = [...report.warnings];
    this.quarantined = [...report.quarantined];
    this.recoveryComplete = report.complete;
    this.timingLedger = timingLedger;
  }

  static async open(
    context: OutputStoreContext,
    probes: OutputStoreProbes = {},
  ): Promise<DurableOutputStore> {
    const root = openManagedRoot(context.directory);
    const limits = context.limits;
    const quota =
      context.artifactQuota ??
      new ArtifactQuota({
        installationBytes: limits.artifacts.perInstallationBytes,
        operationBytes: limits.artifacts.perOperationBytes,
      });
    const timingLedger = new TimingLedger(timingCaps(limits));
    const gapDiskLedger = new ResidentLedger(limits);
    const { catalog, report } = await ArtifactCatalog.load({
      ...(context.diagnostics === undefined
        ? {}
        : { diagnostics: context.diagnostics }),
      root,
      installationId: context.installationId,
      hostId: context.hostId,
      retentionMs: limits.artifacts.retentionMs,
      readPinMs: limits.artifacts.readPinMs,
      now: context.retryTimestamp,
      quota,
      maxRecoveryRecords: limits.records.maxRecords,
      maxActivePins: limits.operations.activeGlobal,
    });
    if (!report.complete) quota.markRecoveryIncomplete('output catalog');

    // Recovered sidecars are charged at their actual size into the same ledgers
    // fresh captures use, so restart accounting cannot under-count.
    for (const record of catalog.all()) {
      if (record.timingCharge !== null) {
        timingLedger.chargeRecovered(record.timingCharge);
      }
      if (record.gapBytes > 0) {
        const origin = record.manifest.origin;
        gapDiskLedger.chargeRecovered({
          dimension: 'gap-disk',
          streamKey: originKey(origin),
          sessionKey: `${origin.owner.sessionId}#${origin.owner.generation}`,
          amount: record.gapBytes,
        });
      }
    }

    const store = new DurableOutputStore(
      context,
      limits,
      root,
      new ResidentLedger(limits),
      quota,
      catalog,
      gapDiskLedger,
      timingLedger,
      probes,
      report,
    );
    store.startRetentionSweep(
      probes.retentionSweepMs === undefined
        ? RETENTION_SWEEP_MS
        : probes.retentionSweepMs,
    );
    return store;
  }

  /**
   * Bounded periodic reclamation. One sweep runs at a time; the timer is
   * unreferenced so it never keeps the process alive, and close() stops it.
   * Pins, active exports and unfinalized producers are honoured by
   * expireArtifacts() itself, and a failed deletion stays charged and is
   * retried on the next tick.
   */
  private startRetentionSweep(intervalMs: number | null): void {
    if (
      intervalMs === null ||
      !Number.isSafeInteger(intervalMs) ||
      intervalMs <= 0
    ) {
      return;
    }
    this.sweepTimer = setInterval(() => {
      void this.sweepRetention();
    }, intervalMs);
    this.sweepTimer.unref();
    // Startup reclaims anything that became overdue while the store was down.
    void this.sweepRetention();
  }

  private sweepRetention(): Promise<void> {
    if (this.closed) {
      return Promise.resolve();
    }
    this.sweeping ??= this.expireArtifacts()
      .then(
        () => undefined,
        (error: unknown) => {
          observeOutputError(
            this.context.diagnostics,
            null,
            error,
            'artifact',
            0,
          );
        },
      )
      .finally(() => {
        this.sweeping = null;
      });
    return this.sweeping;
  }

  diagnostics(): OutputStoreDiagnostics {
    const snapshot = this.diagnosticSnapshot();
    return {
      recoveryWarnings: [...this.recoveryWarnings],
      quarantined: [...this.quarantined],
      orphanEvidence: snapshot.orphanEvidence,
      artifactCount: snapshot.artifactCount,
      quotaUsed: snapshot.quotaUsed,
      quotaLimit: snapshot.quotaLimit,
      captureCount: snapshot.captureCount,
      closed: snapshot.closed,
      recoveryComplete: snapshot.recoveryComplete,
      timingBytes: this.timingLedger.installationBytes,
      timingLimit: this.timingLedger.limits.perInstallation,
      gapDiskBytes: this.gapDiskLedger.total('gap-disk'),
    };
  }

  diagnosticSnapshot(): OutputDiagnosticSnapshot {
    const catalog = this.catalog.diagnosticSnapshot();
    return {
      artifactCount: catalog.artifactCount,
      oldestExpiresAt: catalog.oldestExpiresAt,
      orphanEvidence: catalog.orphanEvidence,
      quotaUsed: this.quota.used(),
      quotaLimit: this.quota.installationLimit,
      recoveryComplete: this.recoveryComplete && this.quota.recoveryComplete,
      captureCount: this.captures.size,
      closed: this.closed,
      dimensions: [
        {
          name: 'bytes.queuedGlobal',
          used: this.ledger.total('stream-bytes'),
          limit: this.limits.bytes.queuedGlobal,
          scope: 'global',
        },
        {
          name: 'gaps.residentBytesGlobal',
          used: this.ledger.total('gap-resident'),
          limit: this.limits.gaps.residentBytesGlobal,
          scope: 'global',
        },
        {
          name: 'timing.residentBytesGlobal',
          used: this.ledger.total('timing-resident'),
          limit: this.limits.timing.residentBytesGlobal,
          scope: 'global',
        },
        {
          name: 'gaps.diskBytesGlobal',
          used: this.gapDiskLedger.total('gap-disk'),
          limit: this.limits.gaps.diskBytesGlobal,
          scope: 'global',
        },
        {
          name: 'timing.bytesPerInstallation',
          used: this.timingLedger.installationBytes,
          limit: this.timingLedger.limits.perInstallation,
          scope: 'global',
        },
      ],
    };
  }

  get retryTimestamp(): () => ExactU64 {
    return this.context.retryTimestamp;
  }

  forget(stream: StreamRef): void {
    this.captures.delete(captureStreamKey(stream));
  }

  prepare(
    captures: readonly CapturePreparation[],
    options?: OutputPrepareOptions,
  ): OutputResult<OutputReservation> {
    if (this.closed) {
      return {
        ok: false,
        error: fail(
          'OPERATION_TERMINAL',
          'admission',
          'the output store is closed',
        ),
      };
    }
    if (!this.recoveryComplete) {
      return {
        ok: false,
        error: fail(
          'RESOURCE_LIMIT',
          'admission',
          'artifact quota reconstruction is incomplete; fresh captures are refused until the store directory is reconciled',
          { dimension: 'records.maxRecords', scope: 'installation' },
        ),
      };
    }
    if (!Array.isArray(captures) || captures.length === 0) {
      return {
        ok: false,
        error: fail(
          'ARGUMENT_INVALID',
          'admission',
          'at least one capture must be prepared',
        ),
      };
    }
    const created: Capture[] = [];
    const keys = new Set<string>();
    for (const preparation of captures) {
      const invalid = validatePreparation(preparation, this.limits);
      if (invalid !== null) {
        this.disposeAll(created);
        return { ok: false, error: invalid };
      }
      const first = captures[0]!.origin;
      if (
        preparation.origin.requestId !== first.requestId ||
        !sameOwner(preparation.origin.owner, first.owner) ||
        preparation.origin.workerIncarnation !== first.workerIncarnation ||
        preparation.origin.kind !== first.kind ||
        (first.kind === 'operation' &&
          preparation.origin.kind === 'operation' &&
          preparation.origin.operationId !== first.operationId) ||
        (first.kind === 'endpoint' &&
          preparation.origin.kind === 'endpoint' &&
          preparation.origin.endpointId !== first.endpointId)
      ) {
        this.disposeAll(created);
        return {
          ok: false,
          error: fail(
            'REQUEST_CONFLICT',
            'admission',
            'captures in one reservation must share one admitted resource',
          ),
        };
      }
      const key = captureStreamKey(preparation.stream);
      if (keys.has(key) || this.captures.has(key)) {
        this.disposeAll(created);
        return {
          ok: false,
          error: fail(
            'STREAM_OPEN_CONFLICT',
            'admission',
            'a capture already exists for this stream',
          ),
        };
      }
      keys.add(key);
      const policy = normalizeCapturePolicy(preparation.output, this.limits);
      if (!policy.ok) {
        this.disposeAll(created);
        return { ok: false, error: policy.error };
      }
      const capture = Capture.create(this.captureContext(), {
        origin: preparation.origin,
        stream: preparation.stream,
        policy: policy.policy,
        producerBufferedBytes: preparation.producerBufferedBytes,
        maxBatchBytes: preparation.maxBatchBytes,
      });
      if (!capture.ok) {
        this.disposeAll(created);
        return { ok: false, error: capture.error };
      }
      created.push(capture.capture);
    }
    const internal = options?.internalBuffers;
    let bufferReservation: LedgerReservation | null = null;
    if (internal !== undefined) {
      const origin = captures[0]!.origin;
      const amounts = internal?.perBufferBytes;
      if (
        origin.kind !== 'operation' ||
        !Array.isArray(amounts) ||
        amounts.length > this.limits.processes.pipelineStages - 1 ||
        Array.from(amounts).some(
          (amount) => !isExactU64(amount) || amount === 0,
        )
      ) {
        this.disposeAll(created);
        return {
          ok: false,
          error: fail(
            'ARGUMENT_INVALID',
            'admission',
            'internal buffers require an operation and bounded positive capacities',
          ),
        };
      }
      const reserved = this.ledger.tryReserve(
        amounts.map((amount, index) => ({
          dimension: 'stream-bytes' as const,
          streamKey: JSON.stringify([
            'operation-buffer',
            origin.owner.hostId,
            origin.owner.brokerInstance,
            origin.owner.sessionId,
            origin.owner.generation,
            origin.operationId,
            index,
          ]),
          sessionKey: `${origin.owner.sessionId}#${origin.owner.generation}`,
          amount,
        })),
      );
      if (!reserved.ok) {
        this.disposeAll(created);
        return reserved;
      }
      bufferReservation = reserved.reservation;
    }
    for (const capture of created) {
      this.captures.set(captureStreamKey(capture.stream), capture);
    }
    const reservation = new Reservation(this, created, () => {
      if (bufferReservation !== null) {
        this.ledger.release(bufferReservation);
        bufferReservation = null;
      }
    });
    return { ok: true, value: reservation };
  }

  private captureContext(): CaptureContext {
    return {
      ...(this.context.diagnostics === undefined
        ? {}
        : { diagnostics: this.context.diagnostics }),
      limits: this.limits,
      root: this.root,
      installationId: this.context.installationId,
      hostId: this.context.hostId,
      backend: this.context.backend,
      version: this.context.version,
      ledger: this.ledger,
      gapDiskLedger: this.gapDiskLedger,
      timingLedger: this.timingLedger,
      quota: this.quota,
      catalog: this.catalog,
      retryTimestamp: this.context.retryTimestamp,
      ...(this.probes.holdAppend === undefined
        ? {}
        : { holdAppend: this.probes.holdAppend }),
      ...(this.probes.holdFinalize === undefined
        ? {}
        : { holdFinalize: this.probes.holdFinalize }),
      ...(this.probes.writeFault === undefined
        ? {}
        : { writeFault: this.probes.writeFault }),
      wallClock: () => Date.now(),
      utcOffsetMinutes: () => -new Date().getTimezoneOffset(),
    };
  }

  private disposeAll(captures: readonly Capture[]): void {
    for (const capture of captures) {
      capture.discardPrepared();
      this.captures.delete(captureStreamKey(capture.stream));
    }
  }

  /**
   * artifacts.md section 4: a resolved retentionDeadline is authoritative and
   * set exactly once, so an elapsed deadline expires the artifact even before
   * the periodic sweep tombstones it. Reading the tombstone alone would serve
   * bytes whose `expiresAt` is already in the past.
   */
  private retentionElapsed(record: StoredArtifact): boolean {
    const deadline = record.manifest.retentionDeadline;
    return deadline !== null && deadline <= this.context.retryTimestamp();
  }

  // ---- reads -----------------------------------------------------------

  async read(
    request: OutputReadRequest,
  ): Promise<OutputResult<OutputReadResult>> {
    if (this.closed)
      return {
        ok: false,
        error: fail(
          'OPERATION_TERMINAL',
          'read',
          'The output store is closed.',
        ),
      };
    const capture = this.captures.get(captureStreamKey(request.stream));
    if (capture !== undefined) {
      const unpin = capture.pin();
      try {
        return await readPage(capture.readSource(), request, this.limits);
      } finally {
        unpin();
      }
    }
    const record = this.catalog.findByStream(request.stream);
    if (record === undefined) {
      return {
        ok: false,
        error: fail(
          'OUTPUT_NOT_RETAINED',
          'read',
          'no retained capture or managed artifact matches this stream',
        ),
      };
    }
    return this.readRecord(record, request);
  }

  private async readRecord(
    record: StoredArtifact,
    request: CaptureReadRequest,
  ): Promise<OutputResult<OutputReadResult>> {
    const readable =
      isReadableArtifactState(record.manifest.state) &&
      !this.retentionElapsed(record);
    if (!readable) {
      return {
        ok: false,
        error:
          record.manifest.state === 'released'
            ? fail(
                'ARTIFACT_RELEASED',
                'artifact',
                'the artifact was explicitly released',
              )
            : fail(
                'ARTIFACT_EXPIRED',
                'artifact',
                'the artifact retention period elapsed',
              ),
      };
    }
    const pin = this.catalog.acquirePin(record.manifest.artifactId);
    if (pin === null) {
      return {
        ok: false,
        error: fail(
          'ARTIFACT_PIN_CONFLICT',
          'artifact',
          this.catalog.pinsRevoked
            ? 'the store is closing and no longer grants read pins'
            : 'a bounded read pin cannot be granted while deletion or another read owns this artifact',
          {
            retryable: !this.catalog.pinsRevoked,
            retryAfterMs: this.limits.artifacts.readPinMs,
          },
        ),
      };
    }
    let close: (() => Promise<void>) | null = null;
    try {
      await this.probes.holdReceiptIo?.();
      const source = await this.artifactSource(record);
      if (!source.ok) {
        return { ok: false, error: source.error };
      }
      close = source.close;
      return await readPage(source.value, request, this.limits);
    } finally {
      await this.closeRead(
        close,
        () => pin.release(),
        streamRefForOrigin(record.manifest.origin, null),
      );
    }
  }

  private async closeRead(
    close: (() => Promise<void>) | null,
    releasePin: () => void,
    stream: StreamRef,
  ): Promise<void> {
    try {
      await close?.();
    } catch (error) {
      // The pin bounds this retained owner and prevents deletion while its exact
      // handle is still open. Reconciliation retries the same close operation.
      this.pendingReadCleanup.add({
        close: close!,
        releasePin,
        stream,
        retiring: null,
      });
      throw error;
    }
    releasePin();
  }

  private async artifactSource(
    record: StoredArtifact,
  ): Promise<
    | { ok: true; value: ReadSource; close(): Promise<void> }
    | { ok: false; error: import('../types.js').OperationError }
  > {
    let dataPath: string;
    try {
      dataPath = managedPath(this.root, record.manifest.data.file);
    } catch (error) {
      return {
        ok: false,
        error: fail(
          'INTERNAL',
          'artifact',
          error instanceof Error ? error.message : 'managed path refused',
          { certainty: 'uncertain' },
        ),
      };
    }
    const manifest = record.manifest;
    const stream = streamRefForOrigin(manifest.origin, manifest.byteRange.end);
    const gapEvidence = await readGapSidecar(
      record.gapPath,
      stream,
      this.limits.gaps.diskBytesPerStreamDirection,
      (error) =>
        observeOutputError(
          this.context.diagnostics,
          manifest.origin,
          error,
          'read',
        ),
    );
    let timing: TimingIndex | null = null;
    let pendingTimingClose: (() => Promise<void>) | null = null;
    try {
      await stat(record.timingPath);
      timing = await TimingIndex.openExisting(
        record.timingPath,
        TIMING_RECORD_BYTES,
        this.limits.timing.bytesPerStream,
        (close) => {
          pendingTimingClose = close;
        },
      );
    } catch (error) {
      if ((error as NodeJS.ErrnoException | null)?.code !== 'ENOENT')
        observeOutputError(
          this.context.diagnostics,
          manifest.origin,
          error,
          'read',
        );
      timing = null;
    }
    const refusal: TimingUnavailableReason | null =
      stream.media === 'terminal' ? 'terminal' : null;
    const openHandles = new Set<import('node:fs/promises').FileHandle>();
    const source: ReadSource = {
      ...(this.context.diagnostics === undefined
        ? {}
        : {
            onRendering: (duration: number) =>
              observeRendering(
                this.context.diagnostics,
                stream.owner,
                duration,
              ),
          }),
      retainedEnd: manifest.byteRange.end,
      // A manifested artifact is finalized or reconciled: its retained end is
      // the end of the recorded data, never a live edge.
      complete: true,
      retained: true,
      media: stream.media,
      stream,
      readBytes: async (start, length) => {
        if (length <= 0) {
          return new Uint8Array(0);
        }
        let handle;
        try {
          handle = await openFile(dataPath, 'r');
          openHandles.add(handle);
        } catch (error) {
          observeOutputError(
            this.context.diagnostics,
            manifest.origin,
            error,
            'read',
          );
          return null;
        }
        try {
          const buffer = Buffer.allocUnsafe(length);
          const { bytesRead } = await handle.read(buffer, 0, length, start);
          return new Uint8Array(buffer.subarray(0, bytesRead));
        } catch (error) {
          observeOutputError(
            this.context.diagnostics,
            manifest.origin,
            error,
            'read',
          );
          throw error;
        } finally {
          await handle.close().catch((error: unknown) => {
            observeOutputError(
              this.context.diagnostics,
              manifest.origin,
              error,
              'cleanup',
            );
            throw error;
          });
          openHandles.delete(handle);
        }
      },
      gapRanges: (): readonly GapRecord[] => gapEvidence?.ranges ?? [],
      timingWindow: async (start, end) => {
        try {
          return timing === null ? null : await timing.window(start, end);
        } catch (error) {
          observeOutputError(
            this.context.diagnostics,
            manifest.origin,
            error,
            'read',
          );
          throw error;
        }
      },
      timingCoverage: (): TimingCoverage =>
        timing === null
          ? {
              state: 'unavailable',
              reason: 'missing-sidecar',
              indexedThrough: null,
              retainedRecords: 0,
              retainedBytes: 0,
              residentBytes: 0,
            }
          : timing.coverage(
              manifest.byteRange.end,
              manifest.state === 'complete',
              refusal,
            ),
      timingRefusal: () => refusal,
    };
    return {
      ok: true,
      value: source,
      close: async () => {
        const errors: unknown[] = [];
        if (pendingTimingClose !== null) {
          try {
            await pendingTimingClose();
            pendingTimingClose = null;
          } catch (error) {
            errors.push(error);
          }
        }
        for (const handle of openHandles) {
          try {
            await handle.close();
            openHandles.delete(handle);
          } catch (error) {
            errors.push(error);
          }
        }
        try {
          await timing?.close();
        } catch (error) {
          errors.push(error);
        }
        if (errors.length) {
          const error = new AggregateError(
            errors,
            'Artifact read cleanup is pending.',
          );
          observeOutputError(
            this.context.diagnostics,
            manifest.origin,
            error,
            'cleanup',
          );
          throw error;
        }
      },
    };
  }

  async preview(request: PreviewRequest): Promise<OutputResult<BoundedOutput>> {
    if (this.closed)
      return {
        ok: false,
        error: fail(
          'OPERATION_TERMINAL',
          'read',
          'The output store is closed.',
        ),
      };
    if (
      !Array.isArray(request.cursors) ||
      request.cursors.length === 0 ||
      !isExactU64(request.maxBytes) ||
      !isExactU64(request.maxEstimatedTokens) ||
      !isExactU64(request.maxEncodedBytes)
    ) {
      return {
        ok: false,
        error: fail(
          'ARGUMENT_INVALID',
          'read',
          'preview budgets must be exact non-negative counts',
        ),
      };
    }
    if (request.maxEncodedBytes === 0) {
      // The envelope itself has a positive encoded size; a zero encoded cap
      // cannot contain even an empty result.
      return {
        ok: false,
        error: fail(
          'RESPONSE_TOO_LARGE',
          'read',
          'An encoded preview requires a positive encoded budget.',
          { dimension: 'managed.resultMaxBytes' },
        ),
      };
    }
    const render = request.render ?? 'raw';
    const encodedEnvelope = (
      entries: BoundedOutput['streams'],
      bytes: number,
      tokens: number,
    ): number =>
      Buffer.byteLength(
        JSON.stringify({
          streams: entries,
          budget: { bytes, estimatedTokens: tokens },
        }),
        'utf8',
      );
    if (encodedEnvelope([], 0, 0) > request.maxEncodedBytes)
      return {
        ok: false,
        error: fail(
          'RESPONSE_TOO_LARGE',
          'read',
          'The encoded preview budget cannot contain its mandatory envelope.',
          { dimension: 'managed.resultMaxBytes' },
        ),
      };
    if (request.maxBytes === 0 || request.maxEstimatedTokens === 0) {
      return {
        ok: true,
        value: { streams: [], budget: { bytes: 0, estimatedTokens: 0 } },
      };
    }
    if (
      request.cursors.some(
        (cursor) =>
          cursor.stageIndex !== undefined &&
          (!Number.isSafeInteger(cursor.stageIndex) ||
            cursor.stageIndex < 0 ||
            cursor.stageIndex >= 16),
      )
    )
      return {
        ok: false,
        error: fail(
          'ARGUMENT_INVALID',
          'read',
          'Preview stage indices must be exact pipeline indices.',
        ),
      };
    const count = request.cursors.length;
    const perStreamBytes = Math.max(
      1,
      Math.floor(Math.min(request.maxBytes, request.maxEncodedBytes) / count),
    );
    const perStreamTokens = Math.max(
      1,
      Math.floor(request.maxEstimatedTokens / count),
    );
    const withIdentity = (
      entry: BoundedOutput['streams'][number],
      index: number,
    ): BoundedOutput['streams'][number] => {
      const cursor = request.cursors[index];
      if (cursor === undefined) return entry;
      entry.streamNumber = cursor.stream.streamNumber;
      if (cursor.stageIndex !== undefined) entry.stageIndex = cursor.stageIndex;
      return entry;
    };
    const visibleOf = (entry: BoundedOutput['streams'][number]): number =>
      entry.render === 'lines'
        ? Buffer.byteLength(entry.renderedText ?? '', 'utf8')
        : Buffer.byteLength(entry.text, 'utf8');
    const incompleteObservation = (
      entry: BoundedOutput['streams'][number],
      index: number,
    ): boolean =>
      entry.cursor === request.cursors[index]?.cursor && !entry.truncated;
    const rendered = async (
      index: number,
      sourceBytes: number,
      maxTokens: number,
    ): Promise<
      | {
          ok: true;
          entry: BoundedOutput['streams'][number];
          visible: number;
        }
      | { ok: false; error: import('../types.js').OperationError }
    > => {
      const cursor = request.cursors[index];
      if (cursor === undefined) {
        return {
          ok: false,
          error: fail('ARGUMENT_INVALID', 'read', 'Preview cursor is missing.'),
        };
      }
      const resolved = await this.previewSource(cursor.stream);
      if (!resolved.ok) return { ok: false, error: resolved.error };
      const unpin = resolved.pin === null ? null : resolved.pin();
      try {
        let attemptBytes = Math.max(1, sourceBytes);
        let attemptTokens = Math.max(1, maxTokens);
        let entry: BoundedOutput['streams'][number] | null = null;
        // A budget-blocked page that consumes no source must widen to the
        // smallest displayable unit; it must never be accepted as progress.
        for (let widen = 0; widen < 3; widen += 1) {
          const outcome = await previewPage(
            resolved.source,
            {
              name: resolved.name,
              cursor: cursor.cursor,
              render,
              maxBytes: attemptBytes,
              maxTokens: attemptTokens,
              disposition: resolved.disposition,
            },
            this.limits,
          );
          if ('refused' in outcome) {
            return { ok: false, error: outcome.refused };
          }
          entry = withIdentity(outcome.entry, index);
          const remains = resolved.source.retainedEnd > cursor.cursor;
          if (!remains || entry.cursor !== cursor.cursor) break;
          // A genuine incomplete-input observation (for example a pending
          // delimiter half) is preserved; a budget block is widened.
          if (!entry.truncated && visibleOf(entry) === 0) break;
          const wider = Math.min(
            resolved.source.retainedEnd - cursor.cursor,
            Math.max(4, attemptBytes * 4),
          );
          if (wider <= attemptBytes) break;
          attemptBytes = wider;
          attemptTokens = Math.max(attemptTokens, 4);
        }
        if (entry === null) {
          return {
            ok: false,
            error: fail(
              'RESPONSE_TOO_LARGE',
              'read',
              'The encoded output budget cannot display the next unit.',
              { dimension: 'managed.resultMaxBytes' },
            ),
          };
        }
        if (
          resolved.source.retainedEnd > cursor.cursor &&
          entry.cursor === cursor.cursor &&
          !incompleteObservation(entry, index)
        ) {
          return {
            ok: false,
            error: fail(
              'RESPONSE_TOO_LARGE',
              'read',
              'The encoded output budget cannot display the next unit.',
              { dimension: 'managed.resultMaxBytes' },
            ),
          };
        }
        return { ok: true, entry, visible: visibleOf(entry) };
      } finally {
        unpin?.();
        await resolved.close?.();
      }
    };

    // Phase 1: render every stream once at the ample split. A budget that
    // already fits is returned without any second render or filesystem pass.
    const first: Array<{
      entry: BoundedOutput['streams'][number];
      visible: number;
    }> = [];
    for (let index = 0; index < count; index += 1) {
      const attempt = await rendered(index, perStreamBytes, perStreamTokens);
      if (!attempt.ok) return { ok: false, error: attempt.error };
      first.push({ entry: attempt.entry, visible: attempt.visible });
    }
    const firstBytes = first.reduce((sum, item) => sum + item.visible, 0);
    const firstTokens = first.reduce(
      (sum, item) => sum + Math.ceil(item.visible / 4),
      0,
    );
    const firstEnvelope = encodedEnvelope(
      first.map((item) => item.entry),
      firstBytes,
      firstTokens,
    );
    if (
      firstBytes <= request.maxBytes &&
      firstTokens <= request.maxEstimatedTokens &&
      firstEnvelope <= request.maxEncodedBytes
    ) {
      return {
        ok: true,
        value: {
          streams: first.map((item) => item.entry),
          budget: { bytes: firstBytes, estimatedTokens: firstTokens },
        },
      };
    }

    // Phase 2: reserve every mandatory skeleton, then share what is left. A
    // greedy prefix must not spend the budget a later skeleton needs.
    const skeletons = first.map((item, index) => ({
      ...item.entry,
      cursor: request.cursors[index]?.cursor ?? item.entry.cursor,
      text: '',
      renderedText: item.entry.render === 'lines' ? '' : null,
    }));
    const skeletonEnvelope = encodedEnvelope(skeletons, 0, 0);
    if (skeletonEnvelope > request.maxEncodedBytes) {
      return {
        ok: false,
        error: fail(
          'RESPONSE_TOO_LARGE',
          'read',
          'The encoded preview budget cannot contain the required stream metadata.',
          { dimension: 'managed.resultMaxBytes' },
        ),
      };
    }
    const singleSkeleton = skeletons.map((skeleton) =>
      encodedEnvelope([skeleton], 0, 0),
    );
    const escaped = first.map((item, index) =>
      Math.max(
        0,
        encodedEnvelope(
          [item.entry],
          item.visible,
          Math.ceil(item.visible / 4),
        ) - (singleSkeleton[index] ?? 0),
      ),
    );
    const presentation = Math.min(
      request.maxEncodedBytes - skeletonEnvelope,
      request.maxBytes,
      request.maxEstimatedTokens * 4,
    );
    if (presentation <= 0) {
      return {
        ok: false,
        error: fail(
          'RESPONSE_TOO_LARGE',
          'read',
          'The encoded output budget cannot fit the next stream preview.',
          { dimension: 'managed.resultMaxBytes' },
        ),
      };
    }
    const escapedTotal = escaped.reduce((sum, value) => sum + value, 0);
    let caps = first.map((item, index) => {
      if (item.visible === 0) return perStreamBytes;
      const share =
        escapedTotal === 0
          ? presentation / count
          : (presentation * (escaped[index] ?? 0)) / escapedTotal;
      const scaled = Math.floor(
        (perStreamBytes * share) / Math.max(1, escaped[index] ?? 0),
      );
      return Math.max(1, Math.min(perStreamBytes, scaled));
    });
    for (let pass = 0; pass < 4; pass += 1) {
      const attempts: Array<{
        entry: BoundedOutput['streams'][number];
        visible: number;
      }> = [];
      for (let index = 0; index < count; index += 1) {
        const attempt = await rendered(
          index,
          caps[index] ?? 1,
          perStreamTokens,
        );
        if (!attempt.ok) return { ok: false, error: attempt.error };
        attempts.push({ entry: attempt.entry, visible: attempt.visible });
      }
      const bytes = attempts.reduce((sum, item) => sum + item.visible, 0);
      const tokens = attempts.reduce(
        (sum, item) => sum + Math.ceil(item.visible / 4),
        0,
      );
      const envelope = encodedEnvelope(
        attempts.map((item) => item.entry),
        bytes,
        tokens,
      );
      if (
        bytes <= request.maxBytes &&
        tokens <= request.maxEstimatedTokens &&
        envelope <= request.maxEncodedBytes
      ) {
        return {
          ok: true,
          value: {
            streams: attempts.map((item) => item.entry),
            budget: { bytes, estimatedTokens: tokens },
          },
        };
      }
      const escapedNow = Math.max(0, envelope - skeletonEnvelope);
      const scale = Math.min(
        1,
        presentation / Math.max(1, escapedNow),
        request.maxBytes / Math.max(1, bytes),
        (request.maxEstimatedTokens * 4) / Math.max(1, bytes),
      );
      let changed = false;
      caps = caps.map((cap) => {
        const next = Math.max(1, Math.floor(cap * scale));
        if (next !== cap) changed = true;
        return next;
      });
      if (!changed) break;
    }
    return {
      ok: false,
      error: fail(
        'RESPONSE_TOO_LARGE',
        'read',
        'The encoded output budget cannot fit the next stream preview.',
        { dimension: 'managed.resultMaxBytes' },
      ),
    };
  }

  private async previewSource(stream: StreamRef): Promise<
    | {
        ok: true;
        source: ReadSource;
        name: 'stdout' | 'stderr' | 'terminal';
        disposition: BoundedOutput['streams'][number]['disposition'];
        pin: (() => () => void) | null;
        close: (() => Promise<void>) | null;
      }
    | { ok: false; error: import('../types.js').OperationError }
  > {
    const capture = this.captures.get(captureStreamKey(stream));
    if (capture !== undefined) {
      return {
        ok: true,
        source: capture.readSource(),
        name: streamNameFor(stream),
        disposition: capture.snapshot().status.disposition,
        pin: () => capture.pin(),
        close: null,
      };
    }
    const record = this.catalog.findByStream(stream);
    if (record === undefined) {
      return {
        ok: false,
        error: fail(
          'OUTPUT_NOT_RETAINED',
          'read',
          'no retained capture or managed artifact matches this stream',
        ),
      };
    }
    if (
      !isReadableArtifactState(record.manifest.state) ||
      this.retentionElapsed(record)
    ) {
      return {
        ok: false,
        error:
          record.manifest.state === 'released'
            ? fail(
                'ARTIFACT_RELEASED',
                'read',
                'the artifact was explicitly released',
              )
            : fail(
                'ARTIFACT_EXPIRED',
                'read',
                'the artifact retention period elapsed',
              ),
      };
    }
    const pin = this.catalog.acquirePin(record.manifest.artifactId);
    if (pin === null)
      return {
        ok: false,
        error: fail(
          'ARTIFACT_PIN_CONFLICT',
          'read',
          'A bounded artifact preview pin is unavailable.',
        ),
      };
    try {
      const source = await this.artifactSource(record);
      if (!source.ok) {
        pin.release();
        return { ok: false, error: source.error };
      }
      return {
        ok: true,
        source: source.value,
        name: nameForOrigin(record.manifest.origin),
        disposition:
          record.manifest.state === 'complete' ? 'complete' : 'partial',
        pin: null,
        close: () => this.closeRead(source.close, () => pin.release(), stream),
      };
    } catch (error) {
      pin.release();
      throw error;
    }
  }

  async artifact(
    receipt: ArtifactReceipt['receiptId'],
  ): Promise<OutputResult<import('../types.js').ArtifactView>> {
    const record = this.catalog.get(receipt);
    if (record === undefined) {
      return {
        ok: false,
        error: fail(
          'ARTIFACT_NOT_FOUND',
          'artifact',
          'no managed artifact matches this receipt',
        ),
      };
    }
    const readable =
      isReadableArtifactState(record.manifest.state) &&
      !this.retentionElapsed(record);
    if (!readable) {
      return {
        ok: false,
        error:
          record.manifest.state === 'released'
            ? fail(
                'ARTIFACT_RELEASED',
                'artifact',
                'the artifact was explicitly released',
              )
            : fail(
                'ARTIFACT_EXPIRED',
                'artifact',
                'the artifact retention period elapsed',
              ),
      };
    }
    const pin = this.catalog.acquirePin(receipt);
    if (pin === null)
      return {
        ok: false,
        error: fail(
          'ARTIFACT_PIN_CONFLICT',
          'artifact',
          'An artifact preview pin is unavailable.',
          { retryable: !this.catalog.pinsRevoked },
        ),
      };
    let close: (() => Promise<void>) | null = null;
    try {
      await this.probes.holdReceiptIo?.();
      const source = await this.artifactSource(record);
      if (!source.ok) return { ok: false, error: source.error };
      close = source.close;
      const budget = Math.min(
        this.limits.bytes.modelPreviewDefault,
        this.limits.managed.resultMaxBytes,
      );
      const outcome = await previewPage(
        source.value,
        {
          name: nameForOrigin(record.manifest.origin),
          cursor: 0,
          render: 'raw',
          maxBytes: budget,
          maxTokens: this.limits.bytes.modelPreviewTokenBudget,
          disposition:
            record.manifest.state === 'complete' ? 'complete' : 'partial',
        },
        this.limits,
      );
      if ('refused' in outcome) {
        return { ok: false, error: outcome.refused };
      }
      const visible = Buffer.byteLength(outcome.entry.text, 'utf8');
      return {
        ok: true,
        value: {
          artifact: this.catalog.receipt(
            record,
            this.catalog.pinnedUntil(receipt),
          ),
          preview: {
            streams: [outcome.entry],
            budget: { bytes: visible, estimatedTokens: Math.ceil(visible / 4) },
          },
        },
      };
    } finally {
      await this.closeRead(
        close,
        () => pin.release(),
        streamRefForOrigin(record.manifest.origin, null),
      );
    }
  }

  async readArtifact(
    request: CaptureReadRequest & { receipt: ArtifactReceipt['receiptId'] },
  ): Promise<OutputResult<OutputReadResult & { artifact: ArtifactReceipt }>> {
    const record = this.catalog.get(request.receipt);
    if (record === undefined) {
      return {
        ok: false,
        error: fail(
          'ARTIFACT_NOT_FOUND',
          'artifact',
          'no managed artifact matches this receipt',
        ),
      };
    }
    const outcome = await this.readRecord(record, request);
    if (!outcome.ok) {
      return outcome;
    }
    const current = this.catalog.get(request.receipt);
    if (current === undefined) {
      return {
        ok: false,
        error: fail(
          'ARTIFACT_EXPIRED',
          'artifact',
          'the artifact expired during the read',
        ),
      };
    }
    return {
      ok: true,
      value: {
        ...outcome.value,
        artifact: this.catalog.receipt(
          current,
          this.catalog.pinnedUntil(request.receipt),
        ),
      },
    };
  }

  async listArtifacts(
    request: {
      cursor?: ArtifactReceipt['receiptId'];
      state?: ArtifactReceipt['state'];
    } = {},
  ): Promise<
    OutputResult<{ artifacts: ArtifactReceipt[]; nextCursor: string | null }>
  > {
    const pageMax = Math.min(
      this.limits.records.paginationMax,
      ARTIFACT_PAGE_MAX,
    );
    return {
      ok: true,
      value: this.catalog.list({
        ...(request.cursor === undefined ? {} : { cursor: request.cursor }),
        ...(request.state === undefined ? {} : { state: request.state }),
        pageMax,
      }),
    };
  }

  async exportArtifact(request: {
    receipt: ArtifactReceipt['receiptId'];
    destination: string;
    overwrite?: boolean;
    digest?: 'sha-256';
  }): Promise<
    OutputResult<{
      receiptId: string;
      localPath: string;
      bytes: ExactU64;
      digest: ArtifactReceipt['digest'];
    }>
  > {
    const record = this.catalog.get(request.receipt);
    if (record === undefined) {
      return {
        ok: false,
        error: fail(
          'ARTIFACT_NOT_FOUND',
          'artifact',
          'no managed artifact matches this receipt',
        ),
      };
    }
    if (
      !isReadableArtifactState(record.manifest.state) ||
      this.retentionElapsed(record)
    ) {
      return {
        ok: false,
        error:
          record.manifest.state === 'released'
            ? fail(
                'ARTIFACT_RELEASED',
                'artifact',
                'the artifact was explicitly released',
              )
            : fail(
                'ARTIFACT_EXPIRED',
                'artifact',
                'the artifact retention period elapsed',
              ),
      };
    }
    if (
      typeof request.destination !== 'string' ||
      request.destination.length === 0
    ) {
      return {
        ok: false,
        error: fail(
          'ARGUMENT_INVALID',
          'artifact',
          'destination must be a non-empty path',
        ),
      };
    }
    const destination = resolve(request.destination);
    let source: string;
    try {
      source = managedPath(this.root, record.manifest.data.file);
    } catch (error) {
      return {
        ok: false,
        error: fail(
          'INTERNAL',
          'artifact',
          error instanceof Error ? error.message : 'managed path refused',
          { certainty: 'uncertain' },
        ),
      };
    }
    if (isContained(this.root, destination)) {
      return {
        ok: false,
        error: fail(
          'ARGUMENT_INVALID',
          'artifact',
          'the destination must be outside the managed artifact root',
        ),
      };
    }
    const pin = this.catalog.acquirePin(request.receipt);
    if (pin === null) {
      return {
        ok: false,
        error: fail(
          'ARTIFACT_PIN_CONFLICT',
          'artifact',
          this.catalog.pinsRevoked
            ? 'the store is closing and no longer grants read pins'
            : 'a bounded read pin cannot be granted while deletion or another read owns this artifact',
          {
            retryable: !this.catalog.pinsRevoked,
            retryAfterMs: this.limits.artifacts.readPinMs,
          },
        ),
      };
    }
    let closeRetained = false;
    try {
      await this.probes.holdReceiptIo?.();
      const outcome: ExportOutcome = await exportManaged({
        source,
        destination,
        overwrite: request.overwrite === true,
        digestRequested: request.digest === 'sha-256',
        expectedDigest: record.manifest.digest,
        retainClose: (close) => {
          closeRetained = true;
          this.pendingReadCleanup.add({
            close: async () => {
              try {
                await close();
              } catch (error) {
                observeOutputError(
                  this.context.diagnostics,
                  record.manifest.origin,
                  error,
                  'cleanup',
                );
                throw error;
              }
            },
            releasePin: () => pin.release(),
            stream: streamRefForOrigin(record.manifest.origin, null),
            retiring: null,
          });
        },
      });
      if (!outcome.ok) {
        observeOutputError(
          this.context.diagnostics,
          record.manifest.origin,
          outcome.error,
          'artifact',
        );
        return { ok: false, error: outcome.error };
      }
      return {
        ok: true,
        value: {
          receiptId: record.manifest.artifactId,
          localPath: destination,
          bytes: outcome.bytes,
          digest: outcome.digest,
        },
      };
    } finally {
      if (!closeRetained) pin.release();
    }
  }

  async releaseArtifact(
    receipt: ArtifactReceipt['receiptId'],
  ): Promise<
    OutputResult<{ receiptId: string; state: 'released'; releasedAt: string }>
  > {
    const record = this.catalog.get(receipt);
    if (record === undefined) {
      return {
        ok: false,
        error: fail(
          'ARTIFACT_NOT_FOUND',
          'artifact',
          'no managed artifact matches this receipt',
        ),
      };
    }
    if (record.manifest.state === 'expired') {
      return {
        ok: false,
        error: fail(
          'ARTIFACT_EXPIRED',
          'artifact',
          'the retention period elapsed; the receipt is an expired tombstone',
        ),
      };
    }
    // Already released: the tombstone is the answer, and no further deletion
    // or quota return may happen.
    const releasedAnswer = () => ({
      ok: true as const,
      value: {
        receiptId: record.manifest.artifactId,
        state: 'released' as const,
        releasedAt:
          record.manifest.releasedAt ??
          new Date(this.context.retryTimestamp()).toISOString(),
      },
    });
    const released = () => record.manifest.state === 'released';
    if (released()) return releasedAnswer();
    await this.catalog.settleWrites(record.manifest.artifactId);
    // A concurrent release of this receipt may have started or finished its
    // deletion while this call waited: join it, never precheck against its I/O.
    if (released()) return releasedAnswer();
    const inFlight = this.deletions.get(record.manifest.artifactId);
    if (inFlight === undefined) {
      const blocked = this.deletionPrecheck(record);
      if (blocked !== null) {
        return { ok: false, error: blocked };
      }
    }
    const outcome = await (inFlight ??
      this.serializedDeletion(record.manifest.artifactId, () =>
        this.tombstone(record, 'released'),
      ));
    if (!outcome.ok) {
      return { ok: false, error: outcome.error };
    }
    return {
      ok: true,
      value: {
        receiptId: record.manifest.artifactId,
        state: 'released',
        releasedAt: outcome.releasedAt,
      },
    };
  }

  /**
   * One deletion at a time per artifact. A repeated or concurrent release of the
   * same receipt joins the in-flight deletion instead of returning its quota a
   * second time.
   */
  private serializedDeletion(
    receiptId: string,
    run: () => Promise<TombstoneOutcome>,
  ): Promise<TombstoneOutcome> {
    const existing = this.deletions.get(receiptId);
    if (existing !== undefined) {
      return existing;
    }
    const promise = (async () => {
      try {
        const result = await run();
        if (!result.ok)
          observeOutputError(
            this.context.diagnostics,
            this.catalog.get(receiptId)?.manifest.origin ?? null,
            result.error,
            'artifact',
          );
        return result;
      } catch (error) {
        observeOutputError(
          this.context.diagnostics,
          this.catalog.get(receiptId)?.manifest.origin ?? null,
          error,
          'artifact',
        );
        throw error;
      } finally {
        this.deletions.delete(receiptId);
      }
    })();
    this.deletions.set(receiptId, promise);
    return promise;
  }

  private deletionPrecheck(
    record: StoredArtifact,
  ): import('../types.js').OperationError | null {
    if (
      this.catalog.activePins(record.manifest.artifactId) > 0 ||
      this.catalog.ownsIo(record.manifest.artifactId)
    ) {
      return fail(
        'ARTIFACT_PIN_CONFLICT',
        'artifact',
        'an active read or export reference prevents deletion',
        { retryable: true, retryAfterMs: this.limits.artifacts.readPinMs },
      );
    }
    const stream = streamRefForOrigin(record.manifest.origin, null);
    const capture = this.captures.get(captureStreamKey(stream));
    if (
      capture !== undefined &&
      (!capture.isFinalized ||
        capture.pendingOperations > 0 ||
        capture.pinned > 0 ||
        capture.ownsReadHandles)
    ) {
      return fail(
        'ARTIFACT_PIN_CONFLICT',
        'artifact',
        'the producing capture still owns pending I/O or finalization',
        { retryable: true, retryAfterMs: this.limits.artifacts.readPinMs },
      );
    }
    return null;
  }

  private async tombstone(
    record: StoredArtifact,
    state: 'released' | 'expired',
  ): Promise<TombstoneOutcome> {
    const receiptId = record.manifest.artifactId;
    const alreadyTombstoned =
      record.manifest.state === 'released' ||
      record.manifest.state === 'expired';
    const releasedAt = record.manifest.releasedAt ?? new Date().toISOString();

    // artifacts.md section 4: cleanup never follows a swapped symlink,
    // junction or reparse point. A directory that is no longer the opened
    // store directory refuses the whole release before the tombstone is
    // written through it, and the charge stays.
    try {
      verifyManagedDirectory(this.root);
    } catch {
      // serializedDeletion observes the returned failure once.
      return {
        ok: false,
        error: fail(
          'INTERNAL',
          'artifact',
          'the managed artifact directory is not the verified store directory; nothing was deleted and the charge is retained',
          {
            certainty: 'proved',
            partialOutput: { retainedBytes: record.chargedBytes },
          },
        ),
      };
    }

    if (!alreadyTombstoned) {
      record.manifest = { ...record.manifest, state, releasedAt };
      this.catalog.markDeleting(receiptId, true);
      try {
        await this.catalog.persist(record);
      } catch (error) {
        this.catalog.markDeleting(receiptId, false);
        return {
          ok: false,
          error: fail(
            'INTERNAL',
            'artifact',
            error instanceof Error
              ? error.message
              : 'the tombstone could not be persisted',
            { certainty: 'uncertain' },
          ),
        };
      }
    } else {
      this.catalog.markDeleting(receiptId, true);
    }

    try {
      let deleted = true;
      for (const path of [
        record.dataPath,
        record.timingPath,
        record.gapPath,
        record.originPath,
      ]) {
        try {
          // Resolved, identity-verified deletion of a direct managed child;
          // a link entry is unlinked as a link and never followed.
          await removeManagedFile(this.root, path);
        } catch {
          // Refused or failed: the failure below keeps the charge and is
          // observed once by serializedDeletion.
          deleted = false;
        }
      }
      if (!deleted) {
        return {
          ok: false,
          error: fail(
            'INTERNAL',
            'artifact',
            'managed data could not be deleted; the charge is retained',
            {
              certainty: 'uncertain',
              partialOutput: { retainedBytes: record.chargedBytes },
            },
          ),
        };
      }
      if (record.chargedBytes > 0) {
        this.quota.release({
          bytes: record.chargedBytes,
          requestId: record.manifest.origin.requestId,
        });
        record.chargedBytes = 0;
        this.catalog.noteCharge(receiptId, 0);
      }
      if (record.timingCharge !== null) {
        this.timingLedger.release(record.timingCharge);
        record.timingCharge = null;
        this.catalog.noteTimingCharge(receiptId, null);
      }
      if (record.gapBytes > 0) {
        const origin = record.manifest.origin;
        this.gapDiskLedger.release({
          entries: [
            {
              dimension: 'gap-disk',
              streamKey: originKey(origin),
              sessionKey: `${origin.owner.sessionId}#${origin.owner.generation}`,
              amount: record.gapBytes,
            },
          ],
        });
        record.gapBytes = 0;
        this.catalog.noteGapBytes(receiptId, 0);
      }
      return { ok: true, releasedAt };
    } finally {
      this.catalog.markDeleting(receiptId, false);
    }
  }

  async expireArtifacts(): Promise<OutputResult<ExactU64>> {
    const now = this.context.retryTimestamp();
    let expired = 0;
    for (const record of this.catalog.all()) {
      const tombstoned =
        record.manifest.state === 'released' ||
        record.manifest.state === 'expired';
      if (tombstoned) {
        // A crash between the tombstone and the deletion leaves the charge
        // behind; retry the verified deletion so the quota matches the disk.
        if (record.chargedBytes > 0) {
          const cleaned = await this.serializedDeletion(
            record.manifest.artifactId,
            () => this.tombstone(record, 'expired'),
          );
          if (cleaned.ok) {
            expired += 1;
          }
        }
        continue;
      }
      const deadline = record.manifest.retentionDeadline;
      if (
        deadline === null ||
        deadline > now ||
        !isReadableArtifactState(record.manifest.state)
      ) {
        continue;
      }
      if (this.deletionPrecheck(record) !== null) {
        continue;
      }
      const outcome = await this.serializedDeletion(
        record.manifest.artifactId,
        () => this.tombstone(record, 'expired'),
      );
      if (outcome.ok) {
        expired += 1;
      }
    }
    for (const evidence of this.catalog.expiredEvidence(now)) {
      const released = await this.removeEvidence(evidence);
      if (released) {
        expired += 1;
      }
    }
    return { ok: true, value: expired };
  }

  private async removeEvidence(evidence: OrphanEvidence): Promise<boolean> {
    let removed = true;
    let failure: unknown;
    const paths = [
      ...(evidence.dataPath === null ? [] : [evidence.dataPath]),
      ...evidence.extraPaths,
    ];
    for (const path of paths) {
      try {
        await removeManagedFile(this.root, path);
      } catch (error) {
        removed = false;
        failure ??= error;
      }
    }
    if (!removed) {
      observeOutputError(
        this.context.diagnostics,
        null,
        failure,
        'artifact',
        evidence.bytes,
      );
      return false;
    }
    if (evidence.bytes > 0) {
      this.quota.release({ bytes: evidence.bytes, requestId: null });
    }
    this.catalog.forgetEvidence(evidence.artifactId);
    return true;
  }

  async expireCaptures(): Promise<OutputResult<ExactU64>> {
    const now = this.context.retryTimestamp();
    let retired = 0;
    for (const [key, capture] of [...this.captures]) {
      if (!capture.retirementDue(now)) {
        continue;
      }
      await capture.dispose();
      this.captures.delete(key);
      retired += 1;
    }
    return { ok: true, value: retired };
  }

  async close(): Promise<
    OutputResult<{ complete: boolean; pending: StreamRef[] }>
  > {
    if (this.sweepTimer !== null) {
      clearInterval(this.sweepTimer);
      this.sweepTimer = null;
    }
    if (!this.closed) {
      this.closed = true;
      // Revoke new work first: no further producer intake and no new read or
      // export pin can be granted from this point.
      this.catalog.revokePins();
      for (const capture of this.captures.values()) {
        capture.stopIntake();
      }
    }

    const deadline =
      performance.now() + this.limits.cancellation.cleanupObjectiveMs;
    const pending = new Map<string, StreamRef>();

    if (this.sweeping !== null) {
      // An in-flight retention sweep owns serialized deletions; let it settle
      // within the same cleanup objective instead of racing it.
      await settleWithin(this.sweeping, deadline);
    }
    await settleWithin(this.catalog.settleIo(), deadline);
    for (const origin of this.catalog.pendingIoOrigins()) {
      const stream = streamRefForOrigin(origin, null);
      pending.set(captureStreamKey(stream), stream);
    }

    for (const owner of this.pendingReadCleanup) {
      owner.retiring ??= owner
        .close()
        .then(() => {
          owner.releasePin();
          this.pendingReadCleanup.delete(owner);
        })
        .finally(() => {
          owner.retiring = null;
        });
      await settleWithin(owner.retiring, deadline);
      if (this.pendingReadCleanup.has(owner))
        pending.set(captureStreamKey(owner.stream), owner.stream);
    }

    for (const capture of this.captures.values()) {
      const settled = await settleWithin(capture.settleIo(), deadline);
      if (!settled || capture.pendingOperations > 0) {
        // A stalled append keeps its owned handles; a later close observes it.
        pending.set(captureStreamKey(capture.stream), capture.stream);
        continue;
      }
      if (capture.ownsOpenHandles) {
        const released = await settleWithin(capture.releaseHandles(), deadline);
        if (!released || capture.ownsOpenHandles) {
          // A stalled release keeps its handles; a repeated close shares the
          // same in-flight release promise instead of closing twice.
          pending.set(captureStreamKey(capture.stream), capture.stream);
          continue;
        }
      }
      if (!capture.isFinalized) {
        // Handles are closed but the output was never finalized, so this
        // capture's own open evidence is still unresolved.
        pending.set(captureStreamKey(capture.stream), capture.stream);
      }
    }

    // Active receipt reads and exports are owned I/O too. Pins are never
    // discarded on timeout: they keep their deletion protection and are reported.
    for (const receiptId of this.catalog.receiptsWithPins()) {
      const record = this.catalog.get(receiptId);
      if (record === undefined) {
        continue;
      }
      const stream = streamRefForOrigin(record.manifest.origin, null);
      pending.set(captureStreamKey(stream), stream);
    }

    return {
      ok: true,
      value: {
        complete: pending.size === 0 && this.catalog.retainedReadCount() === 0,
        pending: [...pending.values()],
      },
    };
  }
}

/**
 * Resolve true when the promise settles before one monotonic deadline, false
 * when the deadline passes. The timer is unreferenced and always cleared, so a
 * normal close never keeps the process alive for the cleanup objective.
 */
async function settleWithin(
  promise: Promise<unknown>,
  deadline: number,
): Promise<boolean> {
  const remaining = deadline - performance.now();
  if (remaining <= 0) {
    return false;
  }
  let timer: NodeJS.Timeout | undefined;
  const expiry = new Promise<false>((resolve) => {
    timer = setTimeout(() => resolve(false), remaining);
    timer.unref();
  });
  try {
    return await Promise.race([
      promise.then(
        () => true as const,
        () => true as const,
      ),
      expiry,
    ]);
  } finally {
    if (timer !== undefined) {
      clearTimeout(timer);
    }
  }
}

export const openOutputStore = (
  context: OutputStoreContext,
  probes: OutputStoreProbes = {},
): Promise<OutputStore> => DurableOutputStore.open(context, probes);
