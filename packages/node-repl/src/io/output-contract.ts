/** Internal I/O seams; public wire shapes remain defined in types.ts. */
import type {
  AdmissionDecision,
  AdmissionRecord,
  TransitionDecision,
} from './admission-types.js';
import type {
  ArtifactManifest,
  ArtifactOrigin,
  ArtifactReceipt,
  ArtifactView,
  BoundedOutput,
  BrokerInstance,
  ExactU64,
  GapRecord,
  HostId,
  Iso8601,
  LimitSet,
  Opaque,
  OperationError,
  OperationHandle,
  OutputSpec,
  RenderMode,
  RetryTimestamp,
  StreamRef,
  StreamStatus,
} from './types.js';

export type OutputResult<T> =
  | { ok: true; value: T }
  | { ok: false; error: OperationError };

export type OutputReadRequest = Parameters<OperationHandle['readRetained']>[0];
export type OutputReadResult = Awaited<
  ReturnType<OperationHandle['readRetained']>
>;
export type CaptureReadRequest = Omit<OutputReadRequest, 'stream'>;

export interface OutputStoreContext {
  /** Optional scalar-only observation; never participates in I/O ownership. */
  diagnostics?: {
    error(fact: import('./diagnostics.js').DiagnosticErrorFact): void;
    timing(
      stage: 'rendering',
      durationMs: number,
      owner?: import('./diagnostics.js').DiagnosticOwnerTag,
    ): void;
  };
  /** Shared with other installation-owned files; defaults to an output-only ledger. */
  artifactQuota?: import('./artifacts/quota.js').ArtifactQuota;
  directory: string;
  installationId: ArtifactReceipt['installationId'];
  hostId: HostId;
  brokerInstance: BrokerInstance;
  limits: LimitSet;
  /** The SAME admission-service provider, never a second clock or wall time. */
  retryTimestamp(): RetryTimestamp;
  backend: ArtifactManifest['producer']['backend'];
  version: ArtifactManifest['producer']['version'];
}

export interface CapturePreparation {
  origin: ArtifactOrigin;
  stream: StreamRef;
  output: OutputSpec;
  /** Include native/Node readable highWaterMark AND its possible overshoot. */
  producerBufferedBytes: ExactU64;
  /** Maximum borrowed batch/backing allocation; at most limits.bytes.rawChunkMax. */
  maxBatchBytes: ExactU64;
}

/** One optional OS sample, taken at first observation, not at credit receipt. */
export interface BatchObservation {
  readonly utcMilliseconds: number;
  readonly utcOffsetMinutes: number;
}

export interface OutputBatch {
  offset: ExactU64;
  bytes: Uint8Array;
  /** Pass the original sample unchanged on a busy retry; null when disabled. */
  observation: BatchObservation | null;
}

export interface AppendOutcome {
  offset: ExactU64;
  byteLength: ExactU64;
  /** Exact contiguous prefix for which the store took responsibility. */
  acceptedBytes: ExactU64;
  /** Cumulative exact readable prefix [0,end), including preview before promotion. */
  retainedPrefixEnd: ExactU64;
  /** Each required sink may have a different exact prefix on partial failure. */
  sinks: ReadonlyArray<{
    sink: 'capture' | number; // number indexes the captured OutputSpec.tee
    writtenPrefixEnd: ExactU64;
    certainty: 'proved' | 'uncertain';
  }>;
  error: OperationError | null;
}

export type AppendAttempt =
  | { kind: 'accepted'; completion: Promise<AppendOutcome> }
  | { kind: 'busy' }
  | { kind: 'closed'; error: OperationError };

export type ProducerEnd =
  | { kind: 'eof'; finalOffset: ExactU64 }
  | {
      kind: 'forced-close';
      observedOffset: ExactU64;
      cause: GapRecord['cause'];
    };

export interface CaptureSnapshot {
  version: ExactU64;
  status: StreamStatus;
  producerEnd: ProducerEnd | null;
  requiredSinksFinalized: boolean;
  pendingIo: ExactU64;
  /** Sticky first required-sink failure; broker alone selects terminal cause. */
  failure: OperationError | null;
  cleanup: ArtifactManifest['cleanup'];
}

export interface OutputCapture {
  readonly origin: ArtifactOrigin;
  readonly stream: StreamRef;
  readonly maxBatchBytes: ExactU64;
  readonly producerBufferedBytes: ExactU64;

  /** Synchronous sample at first observation; off returns null without indexing/allocation. */
  observeBatch(): BatchObservation | null;
  /**
   * One prepaid outstanding append credit per capture, no waiting buffer queue.
   * Call immediately when a batch is observed; pause the producer while held.
   * Busy/closed retains or copies NOTHING. Accepted borrows the immutable buffer
   * until completion settles, including every pending I/O reference on failure.
   * Never mutate/detach/reuse that buffer earlier. Completion returns the credit;
   * it is not a durability/EOF/owner-terminal acknowledgement. Expected I/O
   * failures resolve with exact prefixes rather than rejecting without evidence.
   * Never replay an accepted prefix; unaccepted bytes remain producer-owned.
   */
  tryAppend(batch: OutputBatch): AppendAttempt;
  snapshot(): CaptureSnapshot;
  /**
   * At most one broker subscriber. Initial/current snapshot and later versions
   * are delivered without waiting for byte/fsync queues; coalesce versions,
   * never erase sticky failure. Callback exceptions cannot break storage.
   * Returning usable append credit publishes a new version to wake the producer.
   * Callbacks must not acquire a lifecycle lock held by their caller.
   */
  subscribe(listener: (snapshot: CaptureSnapshot) => void): () => void;
  /** Observed EOF is distinct from forced closure; either preserves exact offsets. */
  endProducer(end: ProducerEnd): OutputResult<void>;
  /** Waits for accepted appends and required sinks, retaining partial/uncertain evidence. */
  finalizeSinks(): Promise<OutputResult<CaptureSnapshot>>;
  /** Record the broker's already-selected terminal instant; never infer it from EOF. */
  owningTerminal(at: RetryTimestamp): Promise<OutputResult<void>>;
  /** Independent native ownership observation; no invented scope or early release. */
  updateCleanup(
    cleanup: ArtifactManifest['cleanup'],
  ): Promise<OutputResult<void>>;
  read(request: CaptureReadRequest): Promise<OutputResult<OutputReadResult>>;
}

export interface OutputReservation {
  /** Handles exist before opening; no files, tees, sidecars or empty artifacts yet. */
  readonly captures: readonly OutputCapture[];
  /**
   * Bind the matching record/owner once. A new known committed decision prepares
   * opening; openSinks additionally requires consumed durable dispatch authority.
   * Definite rejection releases unopened credits exactly once.
   * A retained race releases a fresh unopened reservation, never reopens sinks.
   * Once uncertain, retain credits until a matching resolved record reconciles
   * them via releaseAfterResolution; a retained record is not launch authority.
   * Repeated identical decisions are idempotent; conflicting decisions fail.
   * This neither consumes dispatch authority nor writes a second admission log.
   */
  settleAdmission(decision: AdmissionDecision): OutputResult<void>;
  /** Pre-submission cancellation only; invalid after committed/uncertain admission. */
  rollbackUnsubmitted(): OutputResult<void>;
  /**
   * Idempotent opening AFTER committed dispatch, BEFORE process launch. Validate
   * matching request/owner, captured config and phase started. The caller registers
   * a revocable opening claim before calling; it remains reachable until this
   * promise settles, including reset/close. Check signal before each new effect,
   * retain late-opened handles, and recheck revocation before process creation.
   * Failures leave all
   * acquired handles reachable via captures for finalization/cleanup. Opening
   * creates no managed data artifact until a nonempty batch requires capture.
   */
  openSinks(
    dispatch: Extract<TransitionDecision, { kind: 'committed' }>,
    signal: AbortSignal,
  ): Promise<OutputResult<void>>;
  /**
   * Stop sink intake and observe owned I/O/handle retirement within one cleanup
   * objective. Call after the finalization attempt, BEFORE durable resolution.
   * Incomplete cleanup retains exact handles and can be retried; this method
   * releases no capacity or disk quota and never manufactures successful output.
   */
  closeSinks(): Promise<
    OutputResult<{ complete: boolean; pending: StreamRef[] }>
  >;
  /**
   * Release transient producer/append/writer credits exactly once after matching
   * durable lifecycle resolution and settled I/O. Retained preview/gap/timing/
   * index memory stays charged. Set its immutable retirement deadline to the
   * record's lifecycleResolvedAt + limits.records.completedRetentionMs; this is
   * separate from artifact retention. Uncertainty never licenses rollback.
   * Artifact disk quota stays charged until verified managed deletion.
   */
  releaseAfterResolution(record: AdmissionRecord): Promise<OutputResult<void>>;
}

export interface PreviewRequest {
  cursors: ReadonlyArray<{
    stream: StreamRef;
    cursor: ExactU64;
    stageIndex?: number;
  }>;
  render?: RenderMode;
  maxBytes: ExactU64;
  maxEstimatedTokens: ExactU64;
  /** Remaining encoded response budget AFTER wrapper/clock/other mandatory metadata. */
  maxEncodedBytes: ExactU64;
}

/** Native internal buffers owned by the same operation as its captures. */
export interface OutputPrepareOptions {
  readonly internalBuffers?: {
    /** One bounded capacity per internal edge; these are not public streams. */
    readonly perBufferBytes: readonly ExactU64[];
  };
}

/** Detached scalar observations; collection performs no I/O or lifecycle work. */
export interface OutputDiagnosticSnapshot {
  /** Known catalog records, including retained tombstones. */
  readonly artifactCount: ExactU64;
  /**
   * Minimum scheduled expiry among records still owning charged storage.
   * Includes overdue records and charged tombstones until proved release.
   */
  readonly oldestExpiresAt: Iso8601 | null;
  /** Shared installation quota, including other storage owners and orphans. */
  readonly quotaUsed: ExactU64;
  readonly quotaLimit: ExactU64;
  /** Both this catalog and the shared quota have complete recovery accounting. */
  readonly recoveryComplete: boolean;
  readonly orphanEvidence: ExactU64;
  readonly captureCount: ExactU64;
  readonly closed: boolean;
  readonly dimensions: ReadonlyArray<{
    readonly name:
      | 'bytes.queuedGlobal'
      | 'gaps.residentBytesGlobal'
      | 'timing.residentBytesGlobal'
      | 'gaps.diskBytesGlobal'
      | 'timing.bytesPerInstallation';
    readonly used: ExactU64;
    readonly limit: ExactU64;
    readonly scope: 'global';
  }>;
}

/** Installation-scoped; no live original session is needed by artifact methods. */
export interface OutputStore {
  /** Optional for older implementations; absence is unavailable, never zero use. */
  diagnosticSnapshot?(): OutputDiagnosticSnapshot;
  /**
   * All-or-nothing bounded memory/writer/gap-terminal-headroom reservations only.
   * Include producer buffers + borrowed batches + store copies in the SAME
   * stream/session/installation accounting. No sink/filesystem effects, no raw
   * byte copies, no implicit artifact eviction, and no timing reservation when off.
   * Capture definitions share one admission identity and preserve their origin.
   */
  prepare(
    captures: readonly CapturePreparation[],
    options?: OutputPrepareOptions,
  ): OutputResult<OutputReservation>;
  read(request: OutputReadRequest): Promise<OutputResult<OutputReadResult>>;
  preview(request: PreviewRequest): Promise<OutputResult<BoundedOutput>>;
  artifact(
    receipt: ArtifactReceipt['receiptId'],
  ): Promise<OutputResult<ArtifactView>>;
  readArtifact(
    request: CaptureReadRequest & { receipt: ArtifactReceipt['receiptId'] },
  ): Promise<OutputResult<OutputReadResult & { artifact: ArtifactReceipt }>>;
  listArtifacts(request?: {
    cursor?: Opaque;
    state?: ArtifactReceipt['state'];
  }): Promise<
    OutputResult<{ artifacts: ArtifactReceipt[]; nextCursor: Opaque | null }>
  >;
  exportArtifact(request: {
    receipt: ArtifactReceipt['receiptId'];
    destination: string;
    overwrite?: boolean;
    digest?: OutputSpec['digest'];
  }): Promise<
    OutputResult<{
      receiptId: Opaque;
      localPath: string;
      bytes: ExactU64;
      digest: ArtifactReceipt['digest'];
    }>
  >;
  releaseArtifact(
    receipt: ArtifactReceipt['receiptId'],
  ): Promise<
    OutputResult<{ receiptId: Opaque; state: 'released'; releasedAt: Iso8601 }>
  >;
  /**
   * Explicit release and expiry share the deletion interlock: active producer,
   * sink finalization, pending I/O or active read/export references prevent
   * deletion. Explicit release returns retryable ARTIFACT_PIN_CONFLICT without
   * cancelling the operation. Once quiescent, persist a released/expired tombstone
   * before managed deletion and quota return; later lifecycle updates cannot
   * resurrect data. Finalized/quiescent output may be explicitly released while
   * its owner remains live. User sinks are never deleted.
   * Uses the injected retry scale; uncertain deletion remains charged.
   */
  expireArtifacts(): Promise<OutputResult<ExactU64>>;
  /**
   * Retire resolved non-artifact captures, including short auto/preview/discard
   * and zero-output indexes, after their immutable deadline and bounded active
   * read pins. Return retained resident charges only when references settle.
   * Retained capture indexes are capped by limits.records.maxRecords; preview,
   * gap and timing bytes remain within their reported resident scope limits.
   */
  expireCaptures(): Promise<OutputResult<ExactU64>>;
  /** Stop intake, settle owned I/O; incomplete close retains resources and evidence. */
  close(): Promise<OutputResult<{ complete: boolean; pending: StreamRef[] }>>;
}

/** Concrete I8 factory recovers manifests/quota before resolving; never a memory-only stub. */
export type OpenOutputStore = (
  context: OutputStoreContext,
) => Promise<OutputStore>;
