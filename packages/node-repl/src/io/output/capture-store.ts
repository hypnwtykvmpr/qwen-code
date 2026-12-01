/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * One bounded capture of one readable stream.
 *
 * Ingestion holds a single prepaid append credit: a batch is accepted only when
 * no other append is outstanding, the borrowed buffer stays owned until every
 * write settles, and a busy or closed capture retains and copies nothing.
 * Retention follows the capture policy, never invents bytes, and every partial
 * failure reports its exact accepted prefix.
 */

import { createHash } from 'node:crypto';
import type { Hash } from 'node:crypto';
import { open as openFile, writeFile } from 'node:fs/promises';
import type { FileHandle } from 'node:fs/promises';
import { join } from 'node:path';

import type {
  AppendAttempt,
  AppendOutcome,
  BatchObservation,
  CaptureReadRequest,
  CaptureSnapshot,
  OutputBatch,
  OutputCapture,
  OutputReadResult,
  OutputResult,
  OutputStoreContext,
  ProducerEnd,
} from '../output-contract.js';
import type {
  ArtifactManifest,
  ArtifactOrigin,
  ArtifactReceipt,
  ArtifactState,
  ByteCounters,
  ExactU64,
  GapRecord,
  LimitSet,
  OperationError,
  Owner,
  RetryTimestamp,
  StreamRef,
  StreamStatus,
  TimingCoverage,
  TimingIndexStatus,
  TimingUnavailableReason,
} from '../types.js';
import type { ArtifactCatalog } from '../artifacts/catalog.js';
import { artifactFiles, removeManagedFile } from '../artifacts/paths.js';
import type { ArtifactFiles, ManagedRoot } from '../artifacts/paths.js';
import type { ArtifactQuota } from '../artifacts/quota.js';
import {
  isoFromRetry,
  resolveRetentionDeadline,
} from '../artifacts/retention.js';
import type { ResidentLedger } from './ledger.js';
import type { LedgerEntry, LedgerReservation } from './ledger.js';
import type { CapturePolicy } from './policy.js';
import { keepsResidentPreview } from './policy.js';
import type { ReadSource } from './reader.js';
import { gapPage as buildGapPage, readPage } from './reader.js';
import { ArtifactStorage } from './storage.js';
import { TeeSet } from './tee.js';
import { TIMING_RECORD_BYTES, TimingIndex } from './timing.js';
import type { TimingWindow } from './timing.js';
import type { TimingCharge, TimingLedger } from './timing-ledger.js';
import { encodeGapSidecar } from '../artifacts/gaps.js';
import { observeOutputError, observeRendering } from './observer.js';

const GAP_RECORD_BYTES = 24;

/**
 * TEST-ONLY SEAM, off by default. When `splitDrop` is set, the bytes a preview
 * capture drops from one batch are recorded as the returned contiguous pieces,
 * each through the ordinary gap path with its caps, reservations and error
 * propagation. It lets acceptance tests produce disjoint, differently caused
 * ranges (cancel-discard beside lossy-preview) that ordinary capture cannot.
 * Nothing in MCP, the JS bridge or configuration can reach it: only in-process
 * code that imports this module and assigns the field. The pieces must tile
 * `[start, end)` exactly; anything else is ignored and the drop is recorded
 * as one range.
 */
export const captureTestSeams: {
  splitDrop:
    | ((
        start: number,
        end: number,
      ) => ReadonlyArray<{
        readonly start: number;
        readonly end: number;
        readonly cause: GapRecord['cause'];
      }>)
    | null;
} = { splitDrop: null };

function dropPieces(
  start: number,
  end: number,
): ReadonlyArray<{ start: number; end: number; cause: GapRecord['cause'] }> {
  const whole = [{ start, end, cause: 'lossy-preview' as const }];
  const split = captureTestSeams.splitDrop?.(start, end);
  if (split === undefined || split.length === 0) return whole;
  let cursor = start;
  for (const piece of split) {
    if (piece.start !== cursor || piece.end <= piece.start) return whole;
    cursor = piece.end;
  }
  return cursor === end ? split : whole;
}

export interface CaptureContext {
  readonly diagnostics?: OutputStoreContext['diagnostics'];
  readonly limits: LimitSet;
  readonly root: ManagedRoot;
  readonly installationId: string;
  readonly hostId: string;
  readonly backend: ArtifactManifest['producer']['backend'];
  readonly version: string;
  readonly ledger: ResidentLedger;
  readonly gapDiskLedger: ResidentLedger;
  readonly timingLedger: TimingLedger;
  readonly quota: ArtifactQuota;
  readonly catalog: ArtifactCatalog;
  readonly retryTimestamp: () => RetryTimestamp;
  /** Development fault probe: awaited before an append credit returns. */
  readonly holdAppend?: () => Promise<void>;
  /** Development fault probe: awaited while finalization is in flight. */
  readonly holdFinalize?: () => Promise<void>;
  /** Development fault probe: replaces one data write with this OS error. */
  readonly writeFault?: () => NodeJS.ErrnoException | null;
  readonly wallClock: () => number;
  readonly utcOffsetMinutes: () => number;
}

export interface CaptureRequest {
  readonly origin: ArtifactOrigin;
  readonly stream: StreamRef;
  readonly policy: CapturePolicy;
  readonly producerBufferedBytes: ExactU64;
  readonly maxBatchBytes: ExactU64;
}

export type CaptureCreation =
  | { ok: true; capture: Capture }
  | { ok: false; error: OperationError };

export function captureStreamKey(stream: StreamRef): string {
  const owner = stream.owner;
  const resource =
    stream.operationId !== null
      ? `operation:${stream.operationId}`
      : `endpoint:${stream.endpointId ?? ''}`;
  return [
    owner.hostId,
    owner.brokerInstance,
    owner.sessionId,
    String(owner.generation),
    resource,
    String(stream.streamNumber),
    stream.direction,
  ].join('|');
}

function makeError(
  code: OperationError['code'],
  phase: OperationError['phase'],
  message: string,
  extra: Partial<OperationError> = {},
): OperationError {
  return { code, phase, message, retryable: false, ...extra };
}

export class Capture implements OutputCapture {
  readonly origin: ArtifactOrigin;
  readonly stream: StreamRef;
  readonly maxBatchBytes: ExactU64;
  readonly producerBufferedBytes: ExactU64;

  private readonly context: CaptureContext;
  private readonly policy: CapturePolicy;
  private readonly streamKey: string;
  private readonly sessionKey: string;
  private readonly artifactId: string;
  private readonly files: ArtifactFiles;

  private transientReservation: LedgerReservation | null;
  /**
   * The one-live-handle charge, held apart from retained evidence: a finalized
   * capture owns no handle, so this charge ends at finalization instead of
   * waiting out the whole retention window and exhausting streams.perSession.
   */
  private handleReservation: LedgerReservation | null;
  private readonly retainedReservation: LedgerReservation;
  private readonly createdAt: string;
  private gapCharges = 0;
  private ordinaryGapRanges = 0;
  private terminalGapRanges = 0;
  private readonly ordinaryGapLimit: number;
  private readonly terminalGapLimit: number;
  private timingLedgerBytes = 0;
  private gapLedgerBytes = 0;
  private lastCoverage: TimingCoverage | null = null;
  private lastTimingStatus: TimingIndexStatus | null = null;

  private opened = false;
  private intakeOpen = false;
  private openingPromise: Promise<OperationError | null> | null = null;
  private releasePromise: Promise<void> | null = null;
  private handlesReleased = false;
  private appendHeld = false;
  private appendSettled: Promise<void> | null = null;
  private pendingIo = 0;
  private accepted = 0;
  private resident: Buffer | null = null;
  private residentLength = 0;
  private truncated = false;
  private readonly gaps: GapRecord[] = [];
  private counters: ByteCounters = {
    accepted: 0,
    written: 0,
    peerRead: null,
    retained: 0,
    discarded: 0,
  };
  private version = 0;
  private readonly listeners = new Set<(snapshot: CaptureSnapshot) => void>();
  private failure: OperationError | null = null;
  private producerEnd: ProducerEnd | null = null;
  private sinksFinalized = false;
  private terminalAt: RetryTimestamp | null = null;
  private cleanup: ArtifactManifest['cleanup'] = {
    scope: null,
    complete: false,
  };
  private manifest: ArtifactManifest | null = null;
  private receipt: ArtifactReceipt | null = null;
  private finalizing: Promise<OutputResult<CaptureSnapshot>> | null = null;
  private finalizationPending = false;
  private disposing: Promise<void> | null = null;
  private retirementDeadline: RetryTimestamp | null = null;
  private disposed = false;
  private readPins = 0;
  private readonly readOwners = new Set<{
    handle: FileHandle | null;
    settled: Promise<void>;
    active: boolean;
  }>();
  private tees: TeeSet | null = null;
  private storage: ArtifactStorage | null = null;
  private digest: Hash | null = null;
  private timing: TimingIndex | null = null;
  private timingSidecar = false;
  /** An in-memory index kept after finalization so completed lines still render. */
  private closedTiming: TimingIndex | null = null;

  private constructor(
    context: CaptureContext,
    request: CaptureRequest,
    transient: LedgerReservation,
    handle: LedgerReservation,
    retained: LedgerReservation,
  ) {
    this.context = context;
    this.createdAt = new Date(context.wallClock()).toISOString();
    this.origin = request.origin;
    this.stream = request.stream;
    this.policy = request.policy;
    this.producerBufferedBytes = request.producerBufferedBytes;
    this.maxBatchBytes = request.maxBatchBytes;
    this.streamKey = captureStreamKey(request.stream);
    this.sessionKey = `${request.stream.owner.sessionId}#${request.stream.owner.generation}`;
    this.artifactId = createHash('sha-256')
      .update(
        `${this.streamKey}\u0000${context.retryTimestamp()}\u0000${Math.random()}`,
      )
      .digest('hex')
      .slice(0, 32);
    this.files = artifactFiles(this.artifactId);
    this.transientReservation = transient;
    this.handleReservation = handle;
    this.retainedReservation = retained;
    const reserveRecords = Math.max(
      1,
      Math.floor(
        context.limits.gaps.terminalReservePerStreamDirection /
          GAP_RECORD_BYTES,
      ),
    );
    this.terminalGapLimit = Math.min(
      reserveRecords,
      context.limits.gaps.rangesPerStreamDirection,
    );
    this.ordinaryGapLimit = Math.max(
      0,
      context.limits.gaps.rangesPerStreamDirection - this.terminalGapLimit,
    );
    if (this.policy.digest) {
      this.digest = createHash('sha-256');
    }
  }

  static create(
    context: CaptureContext,
    request: CaptureRequest,
  ): CaptureCreation {
    const sessionKey = `${request.stream.owner.sessionId}#${request.stream.owner.generation}`;
    const streamKey = captureStreamKey(request.stream);
    const transient = context.ledger.tryReserve([
      {
        dimension: 'stream-bytes',
        streamKey,
        sessionKey,
        amount: request.producerBufferedBytes + request.maxBatchBytes,
      },
    ]);
    if (!transient.ok) {
      return { ok: false, error: transient.error };
    }

    const handles = context.ledger.tryReserve([
      {
        dimension: 'stream-handles',
        streamKey,
        sessionKey,
        amount: 1,
      },
    ]);
    if (!handles.ok) {
      context.ledger.release(transient.reservation);
      return { ok: false, error: handles.error };
    }

    const retainedEntries: LedgerEntry[] = [
      {
        dimension: 'gap-resident',
        streamKey,
        sessionKey,
        amount: context.limits.gaps.terminalReservePerStreamDirection,
      },
    ];
    if (keepsResidentPreview(request.policy)) {
      retainedEntries.push({
        dimension: 'stream-bytes',
        streamKey,
        sessionKey,
        amount: request.policy.previewBytes,
      });
    }
    if (request.policy.timing === 'observed') {
      retainedEntries.push({
        dimension: 'timing-resident',
        streamKey,
        sessionKey,
        amount: TIMING_RECORD_BYTES,
      });
    }
    const retained = context.ledger.tryReserve(retainedEntries);
    if (!retained.ok) {
      context.ledger.release(transient.reservation);
      context.ledger.release(handles.reservation);
      return { ok: false, error: retained.error };
    }

    return {
      ok: true,
      capture: new Capture(
        context,
        request,
        transient.reservation,
        handles.reservation,
        retained.reservation,
      ),
    };
  }

  // ---- lifecycle -------------------------------------------------------

  /** Mark the capture writable; called only from a validated sink opening. */
  markOpening(): void {
    this.opened = true;
    this.intakeOpen = true;
  }

  async openTiming(): Promise<void> {
    if (this.policy.timing !== 'observed' || this.timing !== null) {
      return;
    }
    const useSidecar =
      this.policy.capture === 'artifact' || this.policy.capture === 'auto';
    this.timingSidecar = useSidecar;
    this.timing = await TimingIndex.open({
      mode: 'observed',
      filePath: useSidecar
        ? join(this.context.root.directory, this.files.timing)
        : null,
      capacityBytes: this.context.limits.timing.bytesPerStream,
      clock: () => ({
        utcMilliseconds: this.context.wallClock(),
        utcOffsetMinutes: this.context.utcOffsetMinutes(),
      }),
      host: {
        chargeResident: (bytes) =>
          this.context.ledger.tryReserve([
            {
              dimension: 'timing-resident',
              streamKey: this.streamKey,
              sessionKey: this.sessionKey,
              amount: bytes,
            },
          ]).ok,
        releaseResident: (bytes) =>
          this.context.ledger.release({
            entries: [
              {
                dimension: 'timing-resident',
                streamKey: this.streamKey,
                sessionKey: this.sessionKey,
                amount: bytes,
              },
            ],
          }),
        chargeSidecar: (bytes) => {
          const charge = this.timingCharge(bytes);
          if (!this.context.timingLedger.tryReserve(charge)) {
            return false;
          }
          const reserved = this.context.quota.reserve(
            bytes,
            this.origin.requestId,
          );
          if (!reserved.ok) {
            this.context.timingLedger.release(charge);
            return false;
          }
          this.timingLedgerBytes += bytes;
          return true;
        },
        releaseSidecar: (bytes) => {
          if (bytes <= 0) {
            return;
          }
          this.context.timingLedger.release(this.timingCharge(bytes));
          this.context.quota.release({
            bytes,
            requestId: this.origin.requestId,
          });
          this.timingLedgerBytes = Math.max(0, this.timingLedgerBytes - bytes);
        },
      },
    });
  }

  private timingCharge(bytes: number): TimingCharge {
    return {
      bytes,
      streamKey: this.streamKey,
      requestId: this.origin.requestId,
      sessionKey: this.sessionKey,
    };
  }

  /**
   * Sink opening is tracked as one promise so close and rollback never close a
   * tee while it is still being created.
   */
  open(signal: AbortSignal): Promise<OperationError | null> {
    if (this.openingPromise === null) {
      this.openingPromise = this.runOpen(signal).finally(() => {
        this.openingPromise = null;
      });
    }
    return this.openingPromise;
  }

  private async runOpen(signal: AbortSignal): Promise<OperationError | null> {
    await this.openTiming();
    if (signal.aborted) {
      return makeError(
        'OPERATION_TERMINAL',
        'launch',
        'sink opening was revoked before capture creation',
        { certainty: 'proved' },
      );
    }
    this.markOpening();
    if (this.policy.tee.length === 0) {
      return null;
    }
    const tees = new TeeSet();
    this.tees = tees;
    for (const spec of this.policy.tee) {
      if (signal.aborted) {
        const error = makeError(
          'OPERATION_TERMINAL',
          'launch',
          'sink opening was revoked before every tee was created',
          { certainty: 'proved' },
        );
        this.recordFailure(error);
        return error;
      }
      const failure = await tees.add(spec);
      if (failure !== null) {
        this.recordFailure(failure);
        return failure;
      }
    }
    return null;
  }

  async closeUnopened(): Promise<void> {
    this.intakeOpen = false;
    if (this.openingPromise !== null) {
      await this.openingPromise.catch(() => undefined);
    }
    await this.tees?.closeQuietly();
  }

  snapshot(): CaptureSnapshot {
    return this.buildSnapshot();
  }

  subscribe(listener: (snapshot: CaptureSnapshot) => void): () => void {
    this.listeners.add(listener);
    try {
      listener(this.buildSnapshot());
    } catch {
      // A subscriber must never break storage.
    }
    return () => {
      this.listeners.delete(listener);
    };
  }

  observeBatch(): BatchObservation | null {
    if (this.policy.timing !== 'observed' || this.timing === null) {
      return null;
    }
    const sample = this.timing.sample();
    return {
      utcMilliseconds: sample.utcMilliseconds,
      utcOffsetMinutes: sample.utcOffsetMinutes,
    };
  }

  tryAppend(batch: OutputBatch): AppendAttempt {
    if (!this.opened || !this.intakeOpen) {
      return {
        kind: 'closed',
        error:
          this.failure ??
          makeError(
            'STREAM_CLOSED',
            'write',
            'the capture is closed for intake',
            {
              streamNumber: this.stream.streamNumber,
            },
          ),
      };
    }
    if (this.appendHeld) {
      return { kind: 'busy' };
    }
    if (batch.offset !== this.accepted) {
      const error = makeError(
        'STREAM_OFFSET_MISMATCH',
        'write',
        'the append offset does not continue the accepted prefix',
        { streamNumber: this.stream.streamNumber },
      );
      this.recordFailure(error);
      return { kind: 'closed', error };
    }
    if (
      batch.bytes.byteLength === 0 ||
      batch.bytes.byteLength > this.maxBatchBytes
    ) {
      const error = makeError(
        'RESOURCE_LIMIT',
        'write',
        'the batch size violates the declared capture bound',
        { dimension: 'bytes.rawChunkMax' },
      );
      this.recordFailure(error);
      return { kind: 'closed', error };
    }

    this.appendHeld = true;
    this.pendingIo += 1;
    let settle: () => void = () => undefined;
    this.appendSettled = new Promise<void>((resolve) => {
      settle = resolve;
    });
    const completion = this.runAppend(batch).finally(() => {
      this.appendHeld = false;
      this.pendingIo = Math.max(0, this.pendingIo - 1);
      this.appendSettled = null;
      settle();
      this.publish();
    });
    return { kind: 'accepted', completion };
  }

  endProducer(end: ProducerEnd): OutputResult<void> {
    if (this.producerEnd !== null) {
      return {
        ok: false,
        error: makeError(
          'REQUEST_CONFLICT',
          'close',
          'the producer end was already recorded',
        ),
      };
    }
    this.intakeOpen = false;
    if (end.kind === 'eof' && end.finalOffset !== this.accepted) {
      const error = makeError(
        'STREAM_OFFSET_MISMATCH',
        'close',
        'the observed end of file does not equal the accepted prefix',
        { streamNumber: this.stream.streamNumber },
      );
      this.recordFailure(error);
      return { ok: false, error };
    }
    if (end.kind === 'forced-close' && end.observedOffset > this.accepted) {
      const gapError = this.recordGap(
        this.accepted,
        end.observedOffset,
        end.cause,
        true,
      );
      if (gapError !== null) {
        this.recordFailure(gapError);
        return { ok: false, error: gapError };
      }
      const lost = end.observedOffset - this.accepted;
      this.counters.discarded += lost;
      this.counters.accepted += lost;
      this.accepted = end.observedOffset;
    }
    this.producerEnd = end;
    this.publish();
    return { ok: true, value: undefined };
  }

  finalizeSinks(): Promise<OutputResult<CaptureSnapshot>> {
    if (this.finalizing === null) {
      this.finalizationPending = true;
      this.finalizing = this.runFinalize()
        .catch((cause: unknown) => {
          const error = makeError(
            'INTERNAL',
            'close',
            cause instanceof Error
              ? cause.message
              : 'Sink finalization failed.',
            { certainty: 'uncertain' },
          );
          this.recordFailure(error);
          // The failed attempt settled; handles still require independent cleanup.
          this.sinksFinalized = true;
          return { ok: false as const, error };
        })
        .finally(() => {
          this.finalizationPending = false;
          this.publish();
        });
    }
    return this.finalizing;
  }

  async read(
    request: CaptureReadRequest,
  ): Promise<OutputResult<OutputReadResult>> {
    return readPage(
      this.readSource(),
      {
        cursor: request.cursor,
        maxBytes: request.maxBytes,
        decoder: request.decoder,
        ...(request.gapCursor === undefined
          ? {}
          : { gapCursor: request.gapCursor }),
        ...(request.render === undefined ? {} : { render: request.render }),
      },
      this.context.limits,
    );
  }

  private async runFinalize(): Promise<OutputResult<CaptureSnapshot>> {
    if (this.disposed) {
      return {
        ok: false,
        error: makeError(
          'OPERATION_TERMINAL',
          'close',
          'the capture was disposed; its owned handles are gone',
          { certainty: 'uncertain' },
        ),
      };
    }
    if (this.handlesReleased || this.releasePromise !== null) {
      return {
        ok: false,
        error: makeError(
          'OPERATION_TERMINAL',
          'close',
          'the owned sinks were already released; finalization cannot claim a result',
          { certainty: 'uncertain' },
        ),
      };
    }
    await this.context.holdFinalize?.();
    if (this.appendSettled !== null) {
      await this.appendSettled;
    }
    if (this.tees !== null) {
      await this.tees.finalize();
      const teeFailure = this.tees.requiredFailure;
      if (teeFailure !== null) {
        this.recordFailure(teeFailure);
      }
    }
    await this.timing?.finalize((error) => this.observeEffect(error, 'write'));
    const storage = this.storage;
    const retainsArtifact = storage !== null && storage.bytesWritten > 0;
    if (retainsArtifact) {
      const flushError = await storage.flush();
      if (flushError !== null) {
        this.recordFailure(flushError);
      }
      const commitError = await storage.commit();
      if (commitError !== null) {
        this.recordFailure(commitError);
      }
      await this.writeGapEvidence();
    } else if (this.storage !== null) {
      await this.storage.abort();
      this.storage = null;
    }
    const timingBytes = this.timing?.sidecarBytesWritten ?? 0;
    if (this.timing !== null) {
      const finalOffset = this.producerFinalOffset();
      this.lastCoverage = this.timing.coverage(
        finalOffset,
        this.producerEnd !== null,
        this.timingRefusal(),
      );
      this.lastTimingStatus = this.timing.status(
        finalOffset,
        this.producerEnd !== null,
        this.timingRefusal(),
      );
      const orphanSidecar = !retainsArtifact;
      if (orphanSidecar && this.timingSidecar) {
        // No artifact owns the file, so its records move into memory: reads after
        // the terminal transition still render suffixes, and the ledger charge
        // stays until disposal releases it.
        await this.timing.retainRecords();
        this.lastCoverage = this.timing.coverage(
          finalOffset,
          this.producerEnd !== null,
          this.timingRefusal(),
        );
        this.closedTiming = this.timing;
      } else if (this.timingSidecar) {
        await this.timing.close({ releaseSidecar: false });
      } else {
        // With no sidecar the samples are memory-only: keep them for reads after
        // the terminal transition and release the resident charge at disposal.
        this.closedTiming = this.timing;
      }
      this.timing = null;
      if (orphanSidecar && this.timingSidecar) {
        // The unowned file is deleted here; only disposal releases its charge.
        await removeManagedFile(
          this.context.root,
          join(this.context.root.directory, this.files.timing),
        );
      } else if (orphanSidecar) {
        await this.deleteOrphanTiming();
      }
    }
    if (retainsArtifact) {
      // Registration also publishes the receipt to artifact listing. Finish
      // the timing close first. A failed data commit keeps its exact handle
      // for reconciliation and its manifest is marked uncertain.
      await this.writeManifest(timingBytes);
      if (this.timingLedgerBytes > 0) {
        this.context.catalog.noteTimingCharge(
          this.artifactId,
          this.timingCharge(this.timingLedgerBytes),
        );
        this.timingLedgerBytes = 0;
      }
    }
    this.handlesReleased =
      !this.storage?.hasOpenHandle && !this.tees?.hasOpenHandles;
    if (this.handlesReleased) this.releaseHandleCharge();
    this.sinksFinalized = true;
    this.publish();
    return this.failure === null
      ? { ok: true, value: this.buildSnapshot() }
      : { ok: false, error: this.failure };
  }

  /**
   * Persist bounded gap evidence before the manifest. The reserved terminal
   * headroom guarantees a forced-close range survives; ordinary ranges are
   * bounded by the configured disk caps and the installation gap ledger.
   */
  private async writeGapEvidence(): Promise<void> {
    if (this.gaps.length === 0) {
      return;
    }
    const body = encodeGapSidecar(this.artifactId, this.gaps);
    const bytes = body.byteLength;
    const reservation = this.context.gapDiskLedger.tryReserve([
      {
        dimension: 'gap-disk',
        streamKey: this.streamKey,
        sessionKey: this.sessionKey,
        amount: bytes,
      },
    ]);
    if (!reservation.ok) {
      this.recordFailure(reservation.error);
      return;
    }
    const quota = this.context.quota.reserve(bytes, this.origin.requestId);
    if (!quota.ok) {
      this.context.gapDiskLedger.release(reservation.reservation);
      this.recordFailure(quota.error);
      return;
    }
    // The filesystem can leave a partial sidecar after a failed write. Keep
    // the full reservation until its managed deletion is actually observed.
    this.gapLedgerBytes = bytes;
    try {
      await writeFile(
        join(this.context.root.directory, this.files.gaps),
        body,
        { flag: 'w' },
      );
    } catch (error) {
      this.recordFailure(
        makeError(
          'INTERNAL',
          'artifact',
          error instanceof Error
            ? error.message
            : 'gap evidence could not be persisted',
          { certainty: 'uncertain' },
        ),
      );
    }
  }

  private async writeManifest(timingBytes: number): Promise<void> {
    const storage = this.storage;
    if (storage === null) {
      return;
    }
    const dataBytes = storage.bytesWritten;
    const state: ArtifactState =
      this.failure !== null
        ? 'uncertain'
        : this.producerEnd?.kind === 'eof' && this.accepted === dataBytes
          ? 'complete'
          : 'partial';
    const finalizedAt = this.context.retryTimestamp();
    const digestHex = this.digest?.copy().digest('hex') ?? null;
    const base: ArtifactManifest = {
      schemaVersion: 1,
      artifactId: this.artifactId,
      installationId: this.context.installationId,
      hostId: this.context.hostId,
      producer: {
        brokerInstance: this.origin.owner.brokerInstance,
        workerIncarnation: this.origin.workerIncarnation,
        backend: this.context.backend,
        version: this.context.version,
      },
      origin: this.origin,
      byteRange: { start: 0, end: dataBytes },
      state,
      digest:
        digestHex === null ? null : { algorithm: 'sha-256', hex: digestHex },
      mediaType:
        this.stream.media === 'terminal'
          ? 'text/plain'
          : 'application/octet-stream',
      createdAt: this.createdAt,
      operationTerminalAt: this.terminalAt,
      finalizedAt,
      reconciledAt: null,
      retentionDeadline: null,
      expiresAt: null,
      releasedAt: null,
      cleanup: { ...this.cleanup },
      data: {
        file: storage.isCommitted ? this.files.data : this.files.partial,
        reservedBytes: storage.reservedBytes,
      },
      partialFile: storage.isCommitted ? null : this.files.partial,
    };
    const deadline = resolveRetentionDeadline(
      base,
      this.context.limits.artifacts.retentionMs,
    );
    const manifest: ArtifactManifest = {
      ...base,
      retentionDeadline: deadline,
      expiresAt: deadline === null ? null : isoFromRetry(deadline),
    };
    this.manifest = manifest;
    try {
      await this.context.catalog.upsert(manifest);
    } catch (error) {
      this.recordFailure(
        makeError(
          'INTERNAL',
          'artifact',
          error instanceof Error
            ? error.message
            : 'manifest finalization failed',
          { certainty: 'uncertain' },
        ),
      );
    }
    this.context.catalog.noteCharge(
      manifest.artifactId,
      storage.reservedBytes + timingBytes + this.gapLedgerBytes,
    );
    this.context.catalog.noteGapBytes(manifest.artifactId, this.gapLedgerBytes);
    const record = this.context.catalog.get(manifest.artifactId);
    if (record !== undefined) {
      this.manifest = record.manifest;
      this.receipt = this.context.catalog.receipt(record);
    }
  }

  async owningTerminal(at: RetryTimestamp): Promise<OutputResult<void>> {
    if (this.terminalAt !== null && this.terminalAt !== at) {
      return {
        ok: false,
        error: makeError(
          'REQUEST_CONFLICT',
          'cleanup',
          'the owning terminal instant was already selected',
        ),
      };
    }
    this.terminalAt = at;
    const error = await this.reresolveRetention();
    this.publish();
    return error === null
      ? { ok: true, value: undefined }
      : { ok: false, error };
  }

  async updateCleanup(
    cleanup: ArtifactManifest['cleanup'],
  ): Promise<OutputResult<void>> {
    this.cleanup = {
      scope: cleanup.scope ?? this.cleanup.scope,
      complete: this.cleanup.complete || cleanup.complete,
    };
    if (this.manifest !== null) {
      this.manifest = { ...this.manifest, cleanup: { ...this.cleanup } };
      const error = await this.persistMetadata(this.manifest);
      if (error !== null) {
        this.publish();
        return { ok: false, error };
      }
    }
    this.publish();
    return { ok: true, value: undefined };
  }

  private async reresolveRetention(): Promise<OperationError | null> {
    if (this.manifest === null) {
      return null;
    }
    const previous = this.manifest;
    const anchored: ArtifactManifest =
      this.manifest.operationTerminalAt === this.terminalAt
        ? this.manifest
        : { ...this.manifest, operationTerminalAt: this.terminalAt };
    let next = anchored;
    if (anchored.retentionDeadline === null) {
      const deadline = resolveRetentionDeadline(
        anchored,
        this.context.limits.artifacts.retentionMs,
      );
      if (deadline !== null) {
        next = {
          ...anchored,
          retentionDeadline: deadline,
          expiresAt: isoFromRetry(deadline),
        };
      }
    }
    this.manifest = next;
    if (next !== previous || this.failure !== null) {
      const error = await this.persistMetadata(next);
      if (error !== null) return error;
    }
    const record = this.context.catalog.get(next.artifactId);
    if (record !== undefined) {
      this.receipt = this.context.catalog.receipt(record);
    }
    return null;
  }

  private async persistMetadata(
    manifest: ArtifactManifest,
  ): Promise<OperationError | null> {
    let failure: OperationError | null = null;
    try {
      await this.context.catalog.upsert(manifest);
    } catch (error) {
      failure = makeError(
        'INTERNAL',
        'artifact',
        error instanceof Error
          ? error.message
          : 'Artifact metadata persistence failed.',
        { certainty: 'uncertain' },
      );
      this.recordFailure(failure);
    }
    const record = this.context.catalog.get(manifest.artifactId);
    if (record !== undefined) {
      this.manifest = record.manifest;
      this.receipt = this.context.catalog.receipt(record);
    }
    return failure;
  }

  // ---- append ----------------------------------------------------------

  private async runAppend(batch: OutputBatch): Promise<AppendOutcome> {
    const start = batch.offset;
    const length = batch.bytes.byteLength;
    let acceptedBytes = 0;
    let error: OperationError | null = null;
    const sinks: Array<AppendOutcome['sinks'][number]> = [];

    try {
      if (this.policy.capture === 'discard') {
        acceptedBytes = length;
        this.counters.accepted += length;
        this.counters.discarded += length;
        this.digest?.update(batch.bytes);
      } else if (this.policy.capture === 'preview') {
        const room = Math.max(
          0,
          this.policy.previewBytes - this.residentLength,
        );
        const take = Math.min(room, length);
        if (take > 0) {
          this.copyResident(batch.bytes.subarray(0, take));
        }
        // Dropped bytes are accepted only once their exact gap evidence is
        // recorded: when the evidence bound is reached, credit stops at the
        // last recorded range and the remainder of the batch is not accepted.
        let evidenced = take;
        if (take < length) {
          for (const piece of dropPieces(start + take, start + length)) {
            const gapError = this.recordGap(
              piece.start,
              piece.end,
              piece.cause,
            );
            if (gapError !== null) {
              error = gapError;
              break;
            }
            evidenced = piece.end - start;
          }
          if (evidenced > take) this.truncated = true;
        }
        acceptedBytes = evidenced;
        this.counters.accepted += evidenced;
        this.counters.retained += take;
        this.counters.discarded += evidenced - take;
        this.digest?.update(batch.bytes.subarray(0, evidenced));
      } else if (this.policy.capture === 'auto' && this.storage === null) {
        const room = Math.max(
          0,
          this.policy.previewBytes - this.residentLength,
        );
        if (length <= room) {
          this.copyResident(batch.bytes);
          acceptedBytes = length;
          this.counters.accepted += length;
          this.counters.retained += length;
          this.digest?.update(batch.bytes);
        } else {
          const promoted = await this.promote();
          if (promoted !== null) {
            error = promoted;
          } else {
            const written = await this.writeStorage(batch.bytes);
            acceptedBytes = written.bytesWritten;
            error = written.error;
          }
        }
      } else {
        const written = await this.writeStorage(batch.bytes);
        acceptedBytes = written.bytesWritten;
        error = written.error;
      }

      if (acceptedBytes > 0 && this.tees !== null) {
        const teeResults = await this.tees.write(
          batch.bytes.subarray(0, acceptedBytes),
          start,
        );
        for (const result of teeResults) {
          sinks.push({
            sink: result.sink,
            writtenPrefixEnd: result.writtenPrefixEnd,
            certainty: result.certainty,
          });
        }
        error = error ?? this.tees.requiredFailure;
      }

      if (
        acceptedBytes > 0 &&
        this.timing !== null &&
        batch.observation !== null
      ) {
        await this.timing.append({
          startOffset: start,
          endOffset: start + acceptedBytes,
          utcMilliseconds: batch.observation.utcMilliseconds,
          utcOffsetMinutes: batch.observation.utcOffsetMinutes,
        });
      }

      this.accepted += acceptedBytes;
      this.counters.written += acceptedBytes;
      await this.context.holdAppend?.();
    } catch (caught) {
      error =
        error ??
        makeError(
          'INTERNAL',
          'write',
          caught instanceof Error ? caught.message : 'the append failed',
          { certainty: 'uncertain' },
        );
    }

    if (error !== null) {
      this.recordFailure(error);
      // The capture is closed for intake, so the owned write handle must not
      // outlive this append. The partial file and its charge are retained.
      await this.storage?.abort();
    }
    const retainedPrefixEnd = this.retainedEnd();
    sinks.unshift({
      sink: 'capture',
      writtenPrefixEnd: retainedPrefixEnd,
      certainty: error === null ? 'proved' : 'uncertain',
    });
    return {
      offset: start,
      byteLength: length,
      acceptedBytes,
      retainedPrefixEnd,
      sinks,
      error,
    };
  }

  private async promote(): Promise<OperationError | null> {
    let created: ArtifactStorage;
    try {
      // artifacts.md section 5: a crash before manifest finalization must
      // leave a discoverable record. The origin sidecar is durable before the
      // first data byte exists, so startup reconciliation can always attribute
      // the data to its tagged origin instead of anonymous evidence.
      await this.writeOriginSidecar();
      created = await ArtifactStorage.create({
        root: this.context.root,
        partialPath: join(this.context.root.directory, this.files.partial),
        finalPath: join(this.context.root.directory, this.files.data),
        quota: this.context.quota,
        requestId: this.origin.requestId,
        ...(this.context.writeFault === undefined
          ? {}
          : { writeFault: this.context.writeFault }),
      });
    } catch (error) {
      return makeError(
        'INTERNAL',
        'artifact',
        error instanceof Error
          ? error.message
          : 'the managed capture could not be created',
        { certainty: 'uncertain' },
      );
    }
    this.storage = created;
    if (this.residentLength > 0 && this.resident !== null) {
      const written = await created.write(
        this.resident.subarray(0, this.residentLength),
      );
      if (!written.ok) {
        return written.error;
      }
    }
    this.resident = null;
    this.residentLength = 0;
    return null;
  }

  private async writeOriginSidecar(): Promise<void> {
    const handle = await openFile(
      join(this.context.root.directory, this.files.origin),
      'w',
    );
    let failure: unknown = null;
    try {
      const body = JSON.stringify({
        schemaVersion: 1,
        artifactId: this.artifactId,
        origin: this.origin,
      });
      await handle.writeFile(`${body}\n`, 'utf8');
      await handle.sync();
    } catch (error) {
      failure = error;
    }
    try {
      await handle.close();
    } catch (error) {
      failure ??= error;
    }
    if (failure !== null) {
      throw failure;
    }
  }

  private async writeStorage(
    bytes: Uint8Array,
  ): Promise<{ bytesWritten: number; error: OperationError | null }> {
    if (this.storage === null) {
      const promoted = await this.promote();
      if (promoted !== null) {
        return { bytesWritten: 0, error: promoted };
      }
    }
    const storage = this.storage as ArtifactStorage;
    const before = storage.bytesWritten;
    const result = await storage.write(bytes);
    const written = storage.bytesWritten - before;
    if (written > 0) {
      this.digest?.update(bytes.subarray(0, written));
      this.counters.accepted += written;
      this.counters.retained += written;
    }
    const error: OperationError | null = result.ok ? null : result.error;
    return { bytesWritten: written, error };
  }

  private copyResident(bytes: Uint8Array): void {
    const ceiling = this.policy.previewBytes;
    if (this.resident === null) {
      this.resident = Buffer.alloc(Math.min(ceiling, 65_536));
    }
    const needed = this.residentLength + bytes.byteLength;
    if (needed > this.resident.byteLength) {
      const grown = Buffer.alloc(
        Math.min(ceiling, Math.max(needed, this.resident.byteLength * 2)),
      );
      this.resident.copy(grown, 0, 0, this.residentLength);
      this.resident = grown;
    }
    (this.resident as Buffer).set(bytes, this.residentLength);
    this.residentLength += bytes.byteLength;
  }

  private recordGap(
    start: number,
    end: number,
    cause: GapRecord['cause'],
    terminal = false,
  ): OperationError | null {
    if (end <= start) {
      return null;
    }
    const last = this.gaps[this.gaps.length - 1];
    if (last !== undefined && last.end === start && last.cause === cause) {
      last.end = end;
      return null;
    }
    if (terminal) {
      // The terminal reserve is held from prepare time and is never consumed by
      // ordinary preview drops, so a forced-close disposition always has room.
      if (this.terminalGapRanges >= this.terminalGapLimit) {
        return {
          code: 'RESOURCE_LIMIT',
          phase: 'write',
          message:
            'terminal gap evidence reached its reserved bound; no range was dropped',
          retryable: false,
          dimension: 'gaps.terminalReservePerStreamDirection',
          certainty: 'proved',
        };
      }
      this.terminalGapRanges += 1;
    } else {
      if (this.ordinaryGapRanges >= this.ordinaryGapLimit) {
        return {
          code: 'RESOURCE_LIMIT',
          phase: 'write',
          message:
            'ordinary gap evidence reached its configured bound; no range was dropped or merged',
          retryable: false,
          dimension: 'gaps.rangesPerStreamDirection',
          certainty: 'proved',
        };
      }
      const reserved = this.context.ledger.tryReserve([
        {
          dimension: 'gap-resident',
          streamKey: this.streamKey,
          sessionKey: this.sessionKey,
          amount: GAP_RECORD_BYTES,
        },
      ]);
      if (!reserved.ok) {
        return reserved.error;
      }
      this.gapCharges += 1;
      this.ordinaryGapRanges += 1;
    }
    this.gaps.push({
      streamNumber: this.stream.streamNumber,
      direction: this.stream.direction,
      start,
      end,
      cause,
    });
    return null;
  }

  private recordFailure(error: OperationError): void {
    if (this.failure === null) {
      this.failure = error;
    }
    this.intakeOpen = false;
  }

  // ---- reads -----------------------------------------------------------

  readSource(): ReadSource {
    const retainedEnd = () => this.retainedEnd();
    const retained = () => this.retainsBytes();
    const complete = () => this.outputComplete();
    return {
      ...(this.context.diagnostics === undefined
        ? {}
        : {
            onRendering: (duration: number) =>
              observeRendering(
                this.context.diagnostics,
                this.stream.owner,
                duration,
              ),
          }),
      get retainedEnd() {
        return retainedEnd();
      },
      get complete() {
        return complete();
      },
      get retained() {
        return retained();
      },
      media: this.stream.media,
      stream: this.stream,
      readBytes: async (start, length) => this.readBytes(start, length),
      gapRanges: () => this.gaps,
      timingWindow: async (start, end) => {
        try {
          if (this.timing !== null) {
            return await this.timing.window(start, end);
          }
          if (this.closedTiming !== null) {
            return await this.closedTiming.window(start, end);
          }
          return this.lastCoverage === null
            ? null
            : await this.replayTiming(start, end);
        } catch (error) {
          this.observeEffect(error, 'read');
          throw error;
        }
      },
      timingCoverage: () => this.coverage(),
      timingRefusal: () => this.timingRefusal(),
    };
  }

  /**
   * True once no further byte can be retained: intake is closed after the
   * capture opened (producer end, failure or store close) or the capture was
   * disposed, and no append is still writing. Until then the retained end is a
   * live edge (api.md section 6.4, SHL-06).
   */
  private outputComplete(): boolean {
    if (this.disposed) {
      return true;
    }
    return (
      !this.intakeOpen &&
      !this.appendHeld &&
      (this.opened || this.producerEnd !== null || this.failure !== null)
    );
  }

  private retainsBytes(): boolean {
    return this.policy.capture !== 'discard';
  }

  retainedEnd(): ExactU64 {
    return this.storage === null
      ? this.residentLength
      : this.storage.bytesWritten;
  }

  private async readBytes(
    start: ExactU64,
    length: number,
  ): Promise<Uint8Array | null> {
    if (length <= 0) {
      return new Uint8Array(0);
    }
    if (this.storage !== null) {
      if (
        this.disposed ||
        this.releasePromise !== null ||
        this.readOwners.size >= 8
      ) {
        throw makeError(
          'ARTIFACT_PIN_CONFLICT',
          'read',
          'The bounded capture read owners are unavailable.',
          { retryable: !this.disposed },
        );
      }
      const retainedPath = (committed: boolean): string =>
        join(
          this.context.root.directory,
          committed ? this.files.data : this.files.partial,
        );
      let settle!: () => void;
      const owner = {
        handle: null as FileHandle | null,
        settled: new Promise<void>((resolve) => {
          settle = resolve;
        }),
        active: true,
      };
      this.readOwners.add(owner);
      try {
        const committed = this.storage.isCommitted;
        try {
          owner.handle = await openFile(retainedPath(committed), 'r');
        } catch (error) {
          // Commit renames the partial file onto the final one. A read that
          // resolved the partial path a moment earlier must re-resolve instead
          // of reporting retained bytes that are still there as unreadable.
          if (this.storage.isCommitted === committed) throw error;
          owner.handle = await openFile(
            retainedPath(this.storage.isCommitted),
            'r',
          );
        }
        const buffer = Buffer.allocUnsafe(length);
        const { bytesRead } = await owner.handle.read(buffer, 0, length, start);
        return new Uint8Array(buffer.subarray(0, bytesRead));
      } catch (error) {
        this.observeEffect(error, 'read');
        return null;
      } finally {
        try {
          await owner.handle?.close().catch((error: unknown) => {
            this.observeEffect(error, 'cleanup');
            throw error;
          });
          owner.handle = null;
          this.readOwners.delete(owner);
        } finally {
          // Failed close retains this exact owner for releaseHandles retry.
          owner.active = false;
          settle();
        }
      }
    }
    if (this.resident === null || start >= this.residentLength) {
      return new Uint8Array(0);
    }
    const end = Math.min(start + length, this.residentLength);
    return new Uint8Array(this.resident.subarray(start, end));
  }

  private producerFinalOffset(): number | null {
    if (this.producerEnd === null) {
      return null;
    }
    return this.producerEnd.kind === 'eof'
      ? this.producerEnd.finalOffset
      : this.producerEnd.observedOffset;
  }

  private timingRefusal(): TimingUnavailableReason | null {
    return this.stream.media === 'terminal' ? 'terminal' : null;
  }

  /**
   * Finalization closes the live index, so a read that still needs samples
   * replays the durable sidecar. A preview capture keeps its index in memory
   * and has no sidecar to replay, so that read yields no suffix.
   */
  private async replayTiming(
    start: number,
    end: number,
  ): Promise<TimingWindow | null> {
    let index: TimingIndex | null = null;
    try {
      index = await TimingIndex.openExisting(
        join(this.context.root.directory, this.files.timing),
        TIMING_RECORD_BYTES,
        this.context.limits.timing.bytesPerStream,
        () => undefined,
      );
      return await index.window(start, end);
    } catch (error) {
      this.observeEffect(error, 'read');
      return null;
    } finally {
      await index?.close({ releaseSidecar: false }).catch(() => undefined);
    }
  }

  private coverage(): TimingCoverage {
    // Finalization closes the live index and keeps its last coverage; a read
    // after the terminal transition still reports what was indexed.
    if (this.lastCoverage !== null) {
      return this.lastCoverage;
    }
    if (this.policy.timing !== 'observed' || this.timing === null) {
      return {
        state: 'unavailable',
        reason: 'disabled',
        indexedThrough: null,
        retainedRecords: 0,
        retainedBytes: 0,
        residentBytes: 0,
      };
    }
    return this.timing.coverage(
      this.producerFinalOffset(),
      this.producerEnd !== null,
      this.timingRefusal(),
    );
  }

  // ---- snapshots -------------------------------------------------------

  buildSnapshot(): CaptureSnapshot {
    const eof = this.producerEnd?.kind === 'eof' ? this.producerEnd : null;
    const finalOffset =
      this.producerEnd === null
        ? null
        : this.producerEnd.kind === 'eof'
          ? this.producerEnd.finalOffset
          : this.producerEnd.observedOffset;
    const status: StreamStatus = {
      stream: this.stream,
      // Read live, not copied from a counter: the queued figure is whatever the
      // resident ledger holds for this stream right now, which is the exact
      // charge against its `bytes.queuedPerStream` cap.
      counters: {
        ...this.counters,
        queued: this.context.ledger.used('stream-bytes', this.streamKey),
      },
      oldestReplayableOffset: null,
      finalOffset,
      outputComplete:
        this.sinksFinalized &&
        this.failure === null &&
        eof !== null &&
        eof.finalOffset === this.accepted &&
        // A discard capture's required sinks are its tees: every accepted byte
        // is either delivered there or discarded by request, so retention is
        // not part of its completion proof.
        (!this.retainsBytes() || this.accepted === this.retainedEnd()),
      disposition:
        this.policy.capture === 'discard'
          ? 'discarded'
          : this.truncated
            ? 'preview-truncated'
            : this.producerEnd === null || this.failure !== null
              ? 'partial'
              : 'complete',
      gaps:
        this.gaps.length === 0
          ? null
          : buildGapPage(
              this.gaps,
              undefined,
              this.context.limits.gaps.pageMax,
              this.stream,
            ),
      lineTiming:
        this.policy.timing === 'off'
          ? null
          : this.timing !== null
            ? this.timing.status(
                this.producerFinalOffset(),
                this.producerEnd !== null,
                this.timingRefusal(),
              )
            : (this.lastTimingStatus ?? {
                mode: this.policy.timing,
                indexing: false,
                coverage: 'unavailable',
                reason: 'not-captured',
                indexedThrough: null,
              }),
      artifact:
        this.handlesReleased &&
        !this.context.catalog.metadataCloseInFlight(this.artifactId)
          ? this.receipt
          : null,
    };
    return {
      version: this.version,
      status,
      producerEnd: this.producerEnd,
      requiredSinksFinalized: this.sinksFinalized,
      pendingIo: this.pendingIo,
      failure: this.failure,
      cleanup: { ...this.cleanup },
    };
  }

  private publish(): void {
    this.version += 1;
    const snapshot = this.buildSnapshot();
    for (const listener of this.listeners) {
      try {
        listener(snapshot);
      } catch {
        // Subscriber exceptions never break storage.
      }
    }
  }

  // ---- accounting and disposal ----------------------------------------

  setRetirementDeadline(deadline: RetryTimestamp): void {
    if (this.retirementDeadline === null) {
      this.retirementDeadline = deadline;
    }
  }

  get retirementDeadlineValue(): RetryTimestamp | null {
    return this.retirementDeadline;
  }

  retirementDue(now: RetryTimestamp): boolean {
    return (
      this.retirementDeadline !== null &&
      now >= this.retirementDeadline &&
      this.readPins === 0 &&
      this.readOwners.size === 0 &&
      this.pendingIo === 0 &&
      this.appendSettled === null &&
      this.openingPromise === null &&
      this.releasePromise === null &&
      (this.finalizing === null || this.sinksFinalized)
    );
  }

  pin(): () => void {
    if (this.disposed || this.readPins >= 8)
      throw makeError(
        'ARTIFACT_PIN_CONFLICT',
        'read',
        'The bounded capture read pins are unavailable.',
        { retryable: !this.disposed },
      );
    this.readPins += 1;
    let released = false;
    return () => {
      if (released) {
        return;
      }
      released = true;
      this.readPins = Math.max(0, this.readPins - 1);
    };
  }

  get pinned(): number {
    return this.readPins;
  }

  get isDisposed(): boolean {
    return this.disposed;
  }

  get receiptValue(): ArtifactReceipt | null {
    return this.receipt;
  }

  get manifestValue(): ArtifactManifest | null {
    return this.manifest;
  }

  get failureValue(): OperationError | null {
    return this.failure;
  }

  get isFinalized(): boolean {
    return this.sinksFinalized;
  }

  /** Stop accepting new batches without discarding accepted work. */
  stopIntake(): void {
    this.intakeOpen = false;
  }

  /** Await every owned sink I/O: opening, appends and finalization. */
  async settleIo(): Promise<void> {
    if (this.openingPromise !== null) {
      await this.openingPromise.catch(() => undefined);
    }
    if (this.appendSettled !== null) {
      await this.appendSettled;
    }
    if (this.finalizing !== null) {
      await this.finalizing.catch(() => undefined);
    }
    await Promise.all([...this.readOwners].map((owner) => owner.settled));
  }

  get pendingOperations(): number {
    return (
      this.pendingIo +
      [...this.readOwners].filter((owner) => owner.active).length +
      (this.openingPromise === null ? 0 : 1) +
      (this.finalizationPending ? 1 : 0) +
      (this.disposing !== null ? 1 : 0)
    );
  }

  get ownsOpenHandles(): boolean {
    return !this.handlesReleased || this.readOwners.size > 0;
  }

  get ownsReadHandles(): boolean {
    return this.readOwners.size > 0;
  }

  get hasOpenStorage(): boolean {
    return this.storage !== null;
  }

  /** Release transient producer/append credits; retained memory stays charged. */
  releaseTransient(): void {
    if (this.transientReservation === null) {
      return;
    }
    this.context.ledger.release(this.transientReservation);
    this.transientReservation = null;
  }

  /** Release the one-live-handle charge once this capture owns no handle. */
  private releaseHandleCharge(): void {
    const reservation = this.handleReservation;
    if (reservation === null) return;
    this.handleReservation = null;
    this.context.ledger.release(reservation);
  }

  /** Pure rollback of preparation: no sink or asynchronous I/O ever existed. */
  discardPrepared(): void {
    if (this.disposed) return;
    if (
      this.opened ||
      this.openingPromise !== null ||
      this.storage !== null ||
      this.tees !== null ||
      this.timing !== null
    )
      throw new Error('Cannot discard preparation after sink opening.');
    this.intakeOpen = false;
    this.disposed = true;
    this.handlesReleased = true;
    this.sinksFinalized = true;
    this.listeners.clear();
    this.releaseTransient();
    this.context.ledger.release(this.retainedReservation);
    this.releaseHandleCharge();
  }

  /**
   * Close owned handles without finalizing, releasing quota or forgetting
   * retained evidence. One in-flight release is cached and shared, and it never
   * closes a sink while finalization owns it.
   */
  releaseHandles(): Promise<void> {
    if (this.releasePromise === null) {
      this.releasePromise = this.runReleaseHandles()
        .catch((error: unknown) => {
          this.observeEffect(error, 'cleanup');
          throw error;
        })
        .finally(() => {
          // Both completion and failure can be reconciled without retaining a
          // settled promise forever. A failed close still owns its exact handle.
          this.releasePromise = null;
        });
    }
    return this.releasePromise;
  }

  private async runReleaseHandles(): Promise<void> {
    this.intakeOpen = false;
    if (this.finalizing !== null) {
      // Never close a sink under active finalization; a stalled finalize keeps
      // this release pending so close reports it instead of racing it.
      await this.finalizing.catch(() => undefined);
    }
    if (this.openingPromise !== null) {
      await this.openingPromise.catch(() => undefined);
    }
    await this.releaseReadHandles();
    await this.tees?.closeQuietly();
    if (this.timing !== null) {
      await this.timing.close({ releaseSidecar: false });
      this.timing = null;
    }
    if (this.closedTiming !== null) {
      await this.closedTiming.close({ releaseSidecar: false });
      this.closedTiming = null;
    }
    await this.storage?.abort();
    this.handlesReleased = true;
    this.releaseHandleCharge();
  }

  /** Dispose retained resident memory once the retirement deadline passes. */
  dispose(): Promise<void> {
    if (this.disposing === null) {
      this.disposing = this.runDispose()
        .catch((error: unknown) => {
          this.observeEffect(error, 'cleanup');
          throw error;
        })
        .finally(() => {
          this.disposing = null;
        });
    }
    return this.disposing;
  }

  private observeEffect(error: unknown, phase: OperationError['phase']): void {
    observeOutputError(
      this.context.diagnostics,
      this.origin,
      error,
      phase,
      this.counters.retained,
    );
  }

  private async releaseReadHandles(): Promise<void> {
    const failures: unknown[] = [];
    for (const owner of this.readOwners) {
      await owner.settled;
      try {
        await owner.handle?.close();
        owner.handle = null;
        this.readOwners.delete(owner);
      } catch (error) {
        failures.push(error);
      }
    }
    if (failures.length > 0)
      throw new AggregateError(failures, 'Capture read close remains pending.');
  }

  private async deleteOrphanTiming(): Promise<void> {
    await removeManagedFile(
      this.context.root,
      join(this.context.root.directory, this.files.timing),
    );
    if (this.timingLedgerBytes > 0) {
      this.context.timingLedger.release(
        this.timingCharge(this.timingLedgerBytes),
      );
      this.context.quota.release({
        bytes: this.timingLedgerBytes,
        requestId: this.origin.requestId,
      });
      this.timingLedgerBytes = 0;
    }
  }

  private async runDispose(): Promise<void> {
    if (this.disposed) {
      return;
    }
    this.intakeOpen = false;
    this.listeners.clear();
    if (this.openingPromise !== null) {
      await this.openingPromise.catch(() => undefined);
    }
    await this.releaseReadHandles();
    await this.tees?.closeQuietly();
    const orphanSidecar = this.manifest === null;
    if (this.timing !== null) {
      await this.timing.close({ releaseSidecar: false });
      this.timing = null;
    }
    if (this.closedTiming !== null) {
      await this.closedTiming.close({ releaseSidecar: false });
      this.closedTiming = null;
    }
    if (orphanSidecar) await this.deleteOrphanTiming();
    if (!orphanSidecar && this.timingLedgerBytes > 0) {
      // The artifact now owns the durable index charge until deletion.
      this.context.catalog.noteTimingCharge(
        this.artifactId,
        this.timingCharge(this.timingLedgerBytes),
      );
      this.timingLedgerBytes = 0;
    }
    const unmanifested = this.manifest === null && this.storage !== null;
    if (unmanifested) {
      await this.storage!.abort();
      if (!(await this.storage!.removeFiles()))
        throw new Error('Unmanifested output deletion remains pending.');
      this.storage?.releaseQuota();
      await removeManagedFile(
        this.context.root,
        join(this.context.root.directory, this.files.gaps),
      );
      await removeManagedFile(
        this.context.root,
        join(this.context.root.directory, this.files.origin),
      );
      if (this.gapLedgerBytes > 0) {
        this.context.gapDiskLedger.release({
          entries: [
            {
              dimension: 'gap-disk',
              streamKey: this.streamKey,
              sessionKey: this.sessionKey,
              amount: this.gapLedgerBytes,
            },
          ],
        });
        this.context.quota.release({
          bytes: this.gapLedgerBytes,
          requestId: this.origin.requestId,
        });
        this.gapLedgerBytes = 0;
      }
    }
    await this.storage?.abort();
    this.storage = null;
    this.handlesReleased = true;
    this.releaseHandleCharge();
    this.resident = null;
    this.residentLength = 0;
    this.context.ledger.release(this.retainedReservation);
    if (this.gapCharges > 0) {
      for (let index = 0; index < this.gapCharges; index += 1) {
        this.context.ledger.release({
          entries: [
            {
              dimension: 'gap-resident',
              streamKey: this.streamKey,
              sessionKey: this.sessionKey,
              amount: GAP_RECORD_BYTES,
            },
          ],
        });
      }
      this.gapCharges = 0;
    }
    this.releaseTransient();
    this.gaps.length = 0;
    this.disposed = true;
  }

  get owner(): Owner {
    return this.stream.owner;
  }

  get artifactIdentity(): string {
    return this.artifactId;
  }
}
