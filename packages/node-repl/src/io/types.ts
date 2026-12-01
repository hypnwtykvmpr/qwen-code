/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Canonical v2 shared declarations materialized from the reviewed contracts
 * (docs/node-repl-io/contracts/api.md sections 5 through 8).
 *
 * This module is declarative only. It performs no admission, ownership or
 * generation checks, no deduplication, and no lifecycle transitions; those
 * remain broker decisions. Runtime value: ERROR_CODES, the closed error set.
 */

export type Opaque = string;

export type RequestId = string; // caller-generated, UUIDv7 or equivalent time-bearing envelope

export type SessionId = Opaque; // broker-minted
// Offsets, counters, and stream numbers are unsigned 64-bit on the wire but are
// constrained to exact safe integers in JSON: 0..9_007_199_254_740_991.
// Inputs may also be decimal strings; outputs are always numbers. A value that
// would exceed the range is refused, never rounded.

export type ExactU64 = number;

export type RetryTimestamp = ExactU64; // exact integer milliseconds on the retry timestamp scale; never a wall-clock timestamp

export type OperationId = Opaque;

export type StreamNumber = ExactU64; // 64-bit, monotonically allocated per worker incarnation, never reused

export type EndpointId = Opaque;

export type ListenerId = Opaque;

export type ArtifactId = Opaque;

export type HostId = Opaque;

export type BrokerInstance = Opaque;

export type WorkerIncarnation = Opaque;

export type Iso8601 = string; // diagnostic UTC timestamp, not an elapsed-time authority

export type Rfc3339 = string; // RFC3339 with a UTC Z offset

export interface Owner {
  hostId: HostId;
  brokerInstance: BrokerInstance;
  sessionId: SessionId;
  generation: number; // integer, 1 at open, +1 per reset or reported kernel replacement
}

export type SessionState = 'open' | 'expired' | 'closed';

export type KernelKind = 'node-persistent';

export type NativeBackendKind = 'rust' | 'node-reference';

export interface BackendDescriptor {
  broker: { kind: 'typescript'; version: string };
  kernel: { kind: KernelKind; nodeVersion: string; processId?: number };
  native: {
    kind: NativeBackendKind;
    version: string;
    workerIncarnation: WorkerIncarnation | null;
    cleanupScope: CleanupScope | null;
  };
}

export type CleanupScope = 'job' | 'cgroup' | 'process-group';

export interface ResourceUsage {
  /** Last observed owning-kernel RSS in bytes; null before observation or after invalidation. */
  rssBytes: number | null;
  /** Cumulative owning-kernel CPU milliseconds at that boundary, rounded down; not per-evaluation time. */
  cpuMs: number | null;
  /** OS handle count when measured; currently null because no exact owned observation exists. */
  openHandles: number | null;
}

export interface SessionDescriptor {
  /** Opaque handle for this descriptor generation; pass it unchanged to session tools. */
  handle: string;
  hostId: HostId;
  brokerInstance: BrokerInstance;
  sessionId: SessionId;
  generation: number;
  label: string | null;
  cwd: string; // runtime-resolved; echoed for display, never a portable locator
  envBaselineId: Opaque;
  configVersion: number;
  state: SessionState;
  backend: BackendDescriptor;
  capabilities: CapabilitySet;
  limits: LimitSet;
  activeJobs: number;
  usage: ResourceUsage;
  protocolVersion: string;
  createdAt: Iso8601;
  lastActivityAt: Iso8601;
  expiresAt: Iso8601 | null; // null exactly when the session is closed
}

export interface SessionPage {
  sessions: SessionDescriptor[];
  nextCursor: Opaque | null;
}

export type CapabilityState =
  | { supported: true; detail?: string }
  | { supported: false; reason: CapabilityReason; detail?: string };

export type CapabilityReason =
  | 'not-implemented'
  | 'platform-unavailable'
  | 'shell-missing'
  | 'desktop-backend-unsupported'
  | 'permission-not-granted'
  | 'version-mismatch'
  | 'delegation-unavailable';

export interface CapabilitySet {
  features: Record<CapabilityName, CapabilityState>;
}

export type CapabilityName =
  | 'js.session'
  | 'js.evaluation.cancel'
  | 'io.process.spawn'
  | 'io.process.pipeline'
  | 'io.shell'
  | 'io.terminal'
  | 'io.pipe.local-duplex'
  | 'io.pipe.named-one-way'
  | 'io.pipe.half-close'
  | 'io.file.source'
  | 'io.file.sink'
  | 'io.copy'
  | 'io.tee'
  | 'io.hash'
  | 'io.read.line-timestamps'
  | 'io.artifact.export'
  | 'io.cleanup.job'
  | 'io.cleanup.cgroup'
  | 'io.cleanup.process-group'
  | 'io.desktop.apps'
  | 'io.desktop.accessibility'
  | 'io.desktop.screenshot'
  | 'io.desktop.input'
  | 'io.desktop.browser'
  | 'io.desktop.lease'
  | 'io.process.tree';

/**
 * Runtime form of the closed capability set. The `satisfies` table forces every
 * union member to appear and rejects unknown keys, so the exported list cannot
 * silently drift from the declared type.
 */
const CAPABILITY_NAME_TABLE = {
  'js.session': true,
  'js.evaluation.cancel': true,
  'io.process.spawn': true,
  'io.process.pipeline': true,
  'io.shell': true,
  'io.terminal': true,
  'io.pipe.local-duplex': true,
  'io.pipe.named-one-way': true,
  'io.pipe.half-close': true,
  'io.file.source': true,
  'io.file.sink': true,
  'io.copy': true,
  'io.tee': true,
  'io.hash': true,
  'io.read.line-timestamps': true,
  'io.artifact.export': true,
  'io.cleanup.job': true,
  'io.cleanup.cgroup': true,
  'io.cleanup.process-group': true,
  'io.desktop.apps': true,
  'io.desktop.accessibility': true,
  'io.desktop.screenshot': true,
  'io.desktop.input': true,
  'io.desktop.browser': true,
  'io.desktop.lease': true,
  'io.process.tree': true,
} satisfies Record<CapabilityName, true>;

export const CAPABILITY_NAMES = Object.keys(
  CAPABILITY_NAME_TABLE,
) as readonly CapabilityName[];

export interface LimitSet {
  protocolVersion: string;
  sessions: { maxAdmitted: number; warmPool: number };
  js: {
    concurrentPerSession: number;
    queuedPerSession: number;
    defaultTimeoutMs: number;
    maxTimeoutMs: number;
    queueTimeoutDefaultMs: number;
    titleMaxChars: number;
    sourceMaxChars: number; // UTF-16 code units, not bytes
  };
  operations: {
    activePerSession: number;
    activeGlobal: number;
    deadlineDefaultMs: number;
    writeDeadlineDefaultMs: number;
    runWaitDefaultMs: number;
    runWaitMaxMs: number;
  };
  processes: {
    perSession: number;
    global: number;
    pipelineStages: number;
    ptyPerSession: number;
    ptyGlobal: number;
  };
  streams: { perSession: number; global: number };
  listeners: {
    perSession: number;
    global: number;
    connectionsPerListener: number;
  };
  bytes: {
    dataChunk: number;
    dataFrameMax: number;
    ioControlFrameMax: number;
    kernelFrameMaxBytes: number; // existing legacy JSON kernel frame cap
    rawChunkMax: number;
    ioWriteMaxBytes: number;
    queuedPerStream: number;
    queuedPerSession: number;
    queuedGlobal: number;
    previewPerStream: number;
    ioReadMaxBytes: number;
    modelPreviewDefault: number;
    modelPreviewTokenBudget: number;
  };
  managed: { resultMaxBytes: number };
  gaps: {
    pageMax: number;
    rangesPerStreamDirection: number;
    terminalReservePerStreamDirection: number;
    diskBytesPerStreamDirection: number;
    diskBytesPerSession: number;
    diskBytesGlobal: number;
    residentBytesPerStreamDirection: number;
    residentBytesPerSession: number;
    residentBytesGlobal: number;
  };
  writes: {
    writeIdMaxBytes: number;
    retainedPerDirection: number;
    bytesPerDirection: number;
    bytesPerSession: number;
    bytesGlobal: number;
  };
  timing: {
    recordBytes: number;
    bytesPerStream: number;
    bytesPerOperation: number;
    bytesPerSession: number;
    bytesPerInstallation: number;
    residentBytesPerStream: number;
    residentBytesGlobal: number;
  };
  control: {
    queueMaxBytes: number;
    priorityReserveBytes: number;
    priorityFrameMax: number;
  };
  endpoints: { closeDrainDefaultMs: number };
  threads: {
    blockingPoolPerWorker: number;
    maxWorkers: number;
    perPty: number;
    derivedGlobalBlockingMax: number;
  };
  records: {
    completedRetentionMs: number;
    requestRetentionMs: number;
    maxRecords: number;
    paginationMax: number;
  };
  artifacts: {
    retentionMs: number;
    perOperationBytes: number;
    perInstallationBytes: number;
    readPinMs: number;
  };
  desktop: { leaseDefaultMs: number; renewAheadMaxMs: number };
  cancellation: { gracefulMs: number; cleanupObjectiveMs: number };
  drain: { descendantWindowMs: number; maxRecords: number };
}

export type OperationState = 'queued' | 'starting' | 'running' | 'draining';

export type TerminalState =
  | 'succeeded'
  | 'failed'
  | 'cancelled'
  | 'timed_out'
  | 'lost';

export type Lifetime = 'session' | 'cell';

export interface OperationRef {
  owner: Owner;
  workerIncarnation: WorkerIncarnation | null;
  operationId: OperationId;
  requestId: RequestId;
  lifetime: Lifetime;
  state: OperationState;
  terminal: TerminalState | null;
}

export type StreamDirection = 'in' | 'out';

export type StreamKind =
  | 'process-stdin'
  | 'process-stdout'
  | 'process-stderr'
  | 'terminal-input'
  | 'terminal-output'
  | 'pipe'
  | 'file-source'
  | 'file-sink';

export interface StreamRef {
  owner: Owner;
  workerIncarnation: WorkerIncarnation | null;
  operationId: OperationId | null; // null for a standalone endpoint
  endpointId: EndpointId | null; // set for standalone endpoints
  streamNumber: StreamNumber;
  kind: StreamKind;
  direction: StreamDirection;
  media: 'bytes' | 'terminal'; // terminal output is combined, not byte-exact
  halfClose: 'supported' | 'unsupported';
  finalOffset: ExactU64 | null; // set only when a fence for this stream was observed
}

export interface ListenerRef {
  endpointId: EndpointId;
  requestId: RequestId;
  owner: Owner;
  /** Null before the listener is bound to a worker, and after a pre-bind failure. */
  workerIncarnation: WorkerIncarnation | null;
  operationId: OperationId | null;
  listenerId: ListenerId;
  endpoint: FileEndpoint;
  state: 'opening' | 'ready' | 'closed' | 'failed';
  createdAt: Iso8601;
  deadlineAt: Iso8601 | null;
  maxConnections: number;
  /** Capacity occupancy: delivered connections plus pending accepts. */
  openConnections: number;
}

export type FileEndpoint =
  | { kind: 'local'; name: string }
  | { kind: 'windows-pipe'; path: string }
  | { kind: 'unix-socket'; path: string }
  | { kind: 'fifo'; path: string; direction: 'read' | 'write' };

export type EndpointState =
  | 'opening'
  | 'ready'
  | 'draining'
  | 'closed'
  | 'failed';

export type ConsumerMode = 'live' | 'retained';

export type StreamSelector =
  | {
      operation: OperationId;
      streamNumber: StreamNumber;
      direction: StreamDirection;
    }
  | {
      endpointId: EndpointId;
      streamNumber: StreamNumber;
      direction: StreamDirection;
    };

/** For terminal streams the selector identifies the pair; outer close direction is optional. */
export type StreamTarget =
  | { kind: 'stream'; selector: StreamSelector }
  | { kind: 'endpoint'; endpointId: EndpointId };

export interface EndpointDescriptor {
  endpointId: EndpointId;
  requestId: RequestId;
  owner: Owner;
  workerIncarnation: WorkerIncarnation | null;
  state: EndpointState;
  kind: 'file-source' | 'file-sink' | 'pipe-listener' | 'pipe-connection';
  /** Runtime path of a user sink partial that still exists, otherwise null. */
  partialPath?: string | null;
  /** Sink publication fact: null while uncertain; omitted for non-file sinks. */
  committed?: boolean | null;
  listenerId: ListenerId | null; // set on a pipe-listener and on a connection accepted from one
  endpoint: FileEndpoint | null;
  streams: StreamRef[]; // one for a file endpoint, two for a duplex connection
  consumerMode: ConsumerMode | null; // fixed before the first readable byte; null while opening
  retainedRange: { start: 0; end: ExactU64 } | null;
  capture: ArtifactReceipt | null;
  createdAt: Iso8601;
  deadlineAt: Iso8601 | null;
  counters: ByteCounters;
  error: OperationError | null;
}

export interface FileSource {
  endpoint: EndpointDescriptor;
  path: string;
  stream: StreamRef; // direction 'out'
  consumerMode: ConsumerMode;
  readRetained(spec: {
    cursor: ExactU64;
    maxBytes: number;
    decoder: 'utf-8' | 'utf-8-lossy' | 'utf-16le' | 'system-codepage' | 'bytes';
    render?: RenderMode;
  }): Promise<{
    data: string;
    encoding: 'utf8' | 'base64';
    cursor: ExactU64;
    gaps: GapPage;
    truncated: boolean;
    retainedEnd: ExactU64;
    render: RenderMode;
    renderedText: string | null;
    timingCoverage: TimingCoverage;
  }>;
  cancel(): Promise<void>;
  close(): Promise<void>;
  /** The shared endpoint reference this handle stands for. */
  ref(): EndpointRef;
}

export interface FileSink {
  endpoint: EndpointDescriptor;
  path: string;
  stream: StreamRef; // direction 'in'
  cancel(): Promise<void>;
  close(options?: {
    drainDeadlineMs?: number;
  }): Promise<{ committed: boolean; bytes: ExactU64 }>;
  /** The shared endpoint reference this handle stands for. */
  ref(): EndpointRef;
}

export type EndpointRef =
  | { kind: 'stream'; stream: StreamRef }
  | { kind: 'file-source'; source: FileSource }
  | { kind: 'file-sink'; sink: FileSink };

export type ArtifactState =
  | 'complete'
  | 'partial'
  | 'uncertain'
  | 'released'
  | 'expired';

export interface ArtifactOriginBase {
  requestId: RequestId; // admission that created the owning resource
  owner: Owner; // immutable original owner, including brokerInstance
  workerIncarnation: WorkerIncarnation | null;
  streamNumber: StreamNumber;
  direction: 'out'; // v1 captures readable output only
}

export type ArtifactOrigin = ArtifactOriginBase &
  (
    | {
        kind: 'operation';
        operationId: OperationId;
        name: 'stdout' | 'stderr' | 'terminal';
      }
    | {
        kind: 'endpoint';
        endpointId: EndpointId;
        endpointKind: 'file-source' | 'pipe-connection';
      }
  );

export interface ArtifactReceipt {
  receiptId: Opaque;
  artifactId: ArtifactId;
  hostId: HostId;
  installationId: Opaque;
  origin: ArtifactOrigin;
  byteRange: { start: 0; end: ExactU64 }; // always from byte zero
  state: ArtifactState;
  digest: { algorithm: 'sha-256'; hex: string } | null;
  mediaType: string; // default 'application/octet-stream'
  localPath: string; // runtime-resolved on hostId; not portable
  pinnedUntil: Iso8601 | null;
  expiresAt: Iso8601 | null; // null while retentionDeadline is unresolved
  retentionDeadline: RetryTimestamp | null; // set exactly once when the retention anchor resolves
  releasedAt: Iso8601 | null;
}

export interface ByteCounters {
  accepted: ExactU64; // admitted into the managed queue
  written: ExactU64; // handed to the OS endpoint
  peerRead: ExactU64 | null; // observed peer consumption where the transport reports it
  /**
   * Bytes this stream currently holds against its own `bytes.queuedPerStream`
   * cap: the capture's in-flight producer batch plus its retained preview.
   * Present on directions charged against that cap; absent on a write
   * direction, which is charged against `writes.*` instead.
   */
  queued?: ExactU64;
  retained: ExactU64; // reachable through retained cursors/artifacts
  discarded: ExactU64; // intentionally dropped, ranges reported
}

export interface OperationStatus {
  version: number; // monotonic record version for change detection
  owner: Owner;
  workerIncarnation: WorkerIncarnation | null;
  operationId: OperationId;
  requestId: RequestId;
  lifetime: Lifetime;
  state: OperationState;
  terminal: TerminalState | null;
  terminalCause: TerminalCause | null;
  /** Copy-local bytes and digest; absent for other operation kinds. */
  copyResult?: {
    bytes: ExactU64;
    digest: { algorithm: 'sha-256'; hex: string } | null;
    partialPath: string | null;
    committed?: boolean | null;
  };
  secondaryErrors: OperationError[];
  cleanupComplete: boolean;
  cleanupScope: CleanupScope | null;
  cleanupCertainty: 'proved' | 'uncertain';
  outputComplete: boolean;
  /** lifecycle.md 6.1 breakdown of cleanupComplete; null until reported. */
  cleanupPredicates: {
    termination: 'not-requested' | 'requested' | 'observed';
    ownedScope: 'unknown' | 'active' | 'empty';
    pendingIo: 'none' | 'pending';
    finalization: 'pending' | 'complete';
  } | null;
  /**
   * The native owner's descendant census from its terminal record; absent when
   * it reported none. A null `detachedUncertain` means the census did not
   * complete, which is not the same claim as a proved zero.
   */
  descendants?: {
    detachedUncertain: number | null;
  };
  /**
   * Separate lifecycle milestones (transport.md 7.2: process exit and EOF are
   * distinct; lifecycle.md 6.3/6.4: tree status). Each is the first
   * observation, projected from the native clock; null until observed.
   */
  milestones: {
    processExitAt: Iso8601 | null; // root process exit observed
    treeExitAt: Iso8601 | null; // owned scope observed empty
    outputEofAt: { stdout: Iso8601 | null; stderr: Iso8601 | null }; // producer EOF per stream
  };
  streams: StreamStatus[];
  stages: StageStatus[]; // empty for non-pipeline operations
  /** Consumer policy actions; raw stage exits remain independent. */
  retirements?: PipelineRetirement[];
  startedAt: Iso8601 | null;
  deadlineAt: Iso8601;
  expiresAt: Iso8601 | null; // owning session expiry; null after close
  heartbeatAt: Iso8601;
  resolved: {
    program: string | null;
    cwd: string;
    envBaselineId: Opaque;
    engine: ShellSpec['engine'] | null;
    /** Present only for a resolved shell operation. */
    engineVersion?: string;
    decoder?: ShellSpec['decoder'];
    profile: boolean | null;
    interactive: boolean | null;
    backend: NativeBackendKind | null;
    cleanupScope: CleanupScope | null;
  };
  retainedRange: { start: number; end: number } | null;
  artifacts: ArtifactReceipt[];
  nativeError: OperationError | null;
}

/** One native cancellation escalation, in broker ISO time. */
export interface TerminalEscalation {
  /**
   * The platform's graceful step, `unavailable` where it defines none for the
   * mode, and the reason an absence is reported.
   */
  readonly gracefulAction: 'stdin-close' | 'interrupt' | 'none' | 'unavailable';
  readonly gracefulDetail: string | null;
  /** The instant the cancel was accepted. */
  readonly requestedAt: Iso8601 | null;
  /** When intake stopped, and the input bytes accepted but never written. */
  readonly inputClosedAt: Iso8601 | null;
  readonly discardedBytes: number;
  /** The instant forced native cleanup was invoked and the scope it used. */
  readonly forcedAt: Iso8601 | null;
  readonly forcedScope: CleanupScope | null;
  /** When cleanup was proved complete; null while pending or uncertain. */
  readonly cleanupCompletedAt: Iso8601 | null;
}

export type TerminalCause =
  | {
      kind: 'exited';
      exitCode: number | null;
      signal: string | null;
      coreDump: boolean | null;
    } // exitCode 0 only after the success predicate
  | { kind: 'completed' } // non-process success, with no invented exit code
  | {
      kind: 'cancelled';
      requestedAt: Iso8601;
      /**
       * The native escalation behind the termination predicate. Absent when no
       * native owner ran the cancel.
       */
      escalation?: TerminalEscalation;
    }
  | { kind: 'deadline'; source?: 'graph' | 'stage'; stageIndices?: number[] }
  | { kind: 'launch-failure'; error: OperationError }
  | { kind: 'resource'; error: OperationError }
  | { kind: 'lost'; reason: LostReason };

/**
 * Why an operation has no owner. Only restart recovery knows it restarted; an
 * in-process abandonment knows nothing about the cause and says so.
 */
export type LostReason = 'broker-restart' | 'worker-failure' | 'unknown';

export interface GapRecord {
  streamNumber: StreamNumber;
  direction: StreamDirection;
  start: ExactU64;
  end: ExactU64; // half-open
  cause: 'lossy-preview' | 'cancel-discard' | 'stream-reset';
}

export interface GapPage {
  streamNumber: StreamNumber;
  direction: StreamDirection;
  ranges: GapRecord[];
  nextCursor: Opaque | null; // pass as gapCursor to continue paging
  truncated: boolean; // more exact ranges remain beyond this page
  retainedRanges: ExactU64; // exact ranges retained for this stream direction
}

export interface StreamStatus {
  /** Present for exposed pipeline directions; internal edges are never listed. */
  stageIndex?: number;
  stream: StreamRef;
  /** Omitted means stream lifetime. Copy views explicitly report this operation. */
  counterScope?: 'stream' | 'operation';
  counters: ByteCounters;
  oldestReplayableOffset: ExactU64 | null; // write directions only; null when no acknowledgement is retained
  finalOffset: ExactU64 | null;
  outputComplete: boolean;
  disposition: OutputDisposition;
  gaps: GapPage | null; // null when no exact gap evidence exists
  lineTiming: TimingIndexStatus | null; // null when line timestamps were never enabled
  artifact: ArtifactReceipt | null;
}

export interface PipelineRetirement {
  sequence: number;
  cutConsumerStageIndex: number;
  edgeIndex: number;
  reason: 'consumer-success';
  affectedPrefix: number[];
  targets: Array<{ stageIndex: number; root: 'live' | 'exited' }>;
  atNativeMs: number;
}

export interface StageRetirement {
  decisionSequence: number;
  scope: 'stage-job';
  status: 'pending' | 'retired' | 'unsettled';
  stop: {
    method: 'terminate-job';
    revision: ExactU64;
    status: 'requested' | 'refused' | 'failed' | 'completed';
    error: OperationError | null;
    atNativeMs: number;
  } | null;
}

export interface StageStatus {
  index: number;
  /** Effective bound projected through the original admission clock pair. */
  deadlineAt?: Iso8601;
  launch?: 'pending' | 'launched' | 'failed' | 'not-launched';
  launchError?: OperationError | null;
  state: OperationState;
  /** Derived stage policy; retired never replaces the raw exitCode/signal. */
  terminal: TerminalState | 'retired' | null;
  retirement?: StageRetirement;
  exitCode: number | null;
  signal: string | null;
  counters: {
    stdin: ExactU64 | null;
    stdout: ExactU64 | null;
    stderr: ExactU64 | null;
  };
  gaps: GapPage | null;
  stderrArtifact: ArtifactReceipt | null;
  cleanup: {
    scope: CleanupScope | null;
    complete: boolean;
    certainty: 'proved' | 'uncertain';
  };
}

export interface CancelResult {
  requested: boolean;
  acknowledgedAt: Iso8601;
  cleanup: 'pending' | 'complete' | 'uncertain';
  scope: CleanupScope | null;
  discarded: GapPage | null;
}

export type OperationStreams =
  | {
      kind: 'process';
      stdin: StreamRef | null;
      stdout: StreamRef | null;
      stderr: StreamRef | null;
    }
  | {
      kind: 'pipeline';
      stdin: StreamRef | null;
      stdout: StreamRef | null;
      stderr: Array<{ stageIndex: number; stream: StreamRef }>;
      stages: StageStatus[];
    }
  | { kind: 'terminal'; input: StreamRef; output: StreamRef } // output is combined
  | { kind: 'copy'; source: StreamRef; sink: StreamRef }
  | { kind: 'none' };

export interface ResetResult {
  session: SessionDescriptor;
  affectedOperations: OperationId[];
  cleanup: {
    complete: boolean;
    pending: OperationId[];
    scope: CleanupScope | null;
    certainty: 'proved' | 'uncertain';
  };
}

export interface SessionCloseResult {
  sessionId: SessionId;
  closedAt: Iso8601;
  cancelledOperations: OperationId[];
  artifacts: ArtifactReceipt[];
  cleanup: {
    complete: boolean;
    pending: OperationId[];
    scope: CleanupScope | null;
    certainty: 'proved' | 'uncertain';
  };
}

export type OutputDisposition =
  | 'complete'
  | 'preview-truncated'
  | 'discarded'
  | 'partial';

export interface ByteCursor {
  stdout?: ExactU64;
  stderr?: ExactU64;
  terminal?: ExactU64;
  /** Exact exposed stream identity; required to distinguish pipeline stderr. */
  streams?: Record<string, ExactU64>;
}

export interface BoundedOutput {
  streams: Array<{
    name: 'stdout' | 'stderr' | 'terminal';
    streamNumber?: StreamNumber;
    stageIndex?: number;
    cursor: ExactU64;
    text: string;
    encoding: 'utf8' | 'base64';
    truncated: boolean;
    disposition: OutputDisposition;
    gaps: GapPage | null;
    render: RenderMode;
    renderedText: string | null;
    timingCoverage: TimingCoverage;
    artifact?: ArtifactReceipt;
  }>;
  budget: { bytes: number; estimatedTokens: number };
}

export interface JsResult {
  requestId: RequestId;
  executionId: Opaque;
  sessionId: SessionId;
  generation: number;
  terminal: TerminalState;
  text: string;
  images: Array<{ mimeType: string; data: string }>; // existing image shape
  artifacts: ArtifactReceipt[];
  operations: OperationRef[]; // session-lifetime starts from this cell
  truncated: boolean;
  durationMs: number;
  stdoutBytes: number;
  stderrBytes: number;
}

export interface JsStatus {
  requestId: RequestId;
  executionId: Opaque | null;
  sessionId: SessionId;
  generation: number;
  phase: 'queued' | 'running' | 'terminal';
  queuePosition: number | null;
  startedAt: Iso8601 | null;
  terminal: TerminalState | null;
  outputByteCount: number;
  artifacts: ArtifactReceipt[];
}

export interface JsCancelResult {
  requestId: RequestId;
  executionId: Opaque | null;
  withdrawn: boolean; // true only if the body never started
  kernelReplaced: boolean; // true when a non-cooperative evaluation forced a generation change
  generation: number;
  affectedOperations: OperationId[];
}

export interface ResolvedPlan {
  /** Present when the process planner has normalized the I/O mode. */
  mode?: 'bytes' | 'terminal';
  terminal?: { cols: number; rows: number };
  /** Requested ownership demand; observation only, not an allocated claim. */
  demand?: {
    processes: number;
    streams: number;
    ptys: number;
    ptyLanes: number;
    blockingSlots: number;
  };
  stages?: Array<{
    index: number;
    program: string;
    argv: string[];
    cwd: string;
    stdin: 'graph' | 'edge';
    stdout: 'edge' | 'capture';
    stderr: OutputSpec;
    deadlineMs?: number;
    localDeadlineMs?: number | null;
  }>;
  kind: 'spawn' | 'pipeline' | 'shell' | 'copy' | 'cmd-file';
  program: string | null;
  argv: string[];
  argvParser: 'crt' | 'direct-exec' | 'cmd-file';
  cwd: string;
  envBaselineId: Opaque;
  engine: ShellSpec['engine'] | null;
  engineVersion?: string;
  decoder?: ShellSpec['decoder'];
  profile: boolean | null;
  interactive: boolean | null;
  stdin: 'closed' | 'pipe' | 'file' | 'terminal';
  endpoints: Array<{
    role: string;
    endpoint: FileEndpoint | null;
    kind: StreamKind;
    consumerMode: ConsumerMode | null;
  }>;
  backend: { native: NativeBackendKind; cleanupScope: CleanupScope | null };
  budgets: {
    deadlineAt: Iso8601 | null; // null before admission; legacy plans may retain an estimate
    deadlineMs: number;
    capture: OutputSpec['capture'];
    previewBytes: number;
  };
  warnings: string[]; // unsupported combinations resolved without running
}

export interface ArtifactView {
  artifact: ArtifactReceipt;
  preview: BoundedOutput;
}

export type LookupResult =
  | { lookupKind: 'session'; session: SessionDescriptor }
  | { lookupKind: 'evaluation'; evaluation: JsStatus }
  | { lookupKind: 'operation'; operation: OperationStatus }
  | { lookupKind: 'endpoint'; endpoint: EndpointDescriptor }
  | { lookupKind: 'drain'; drain: DrainStatus }
  | { lookupKind: 'unknown-or-expired'; requestId: RequestId };

export interface TimingSample {
  stage:
    | 'admission'
    | 'queue'
    | 'launch'
    | 'first-byte'
    | 'native-dispatch'
    | 'rendering'
    | 'cleanup';
  samples: number;
  p50Ms: number | null;
  p95Ms: number | null;
}

export interface CapabilitiesResult {
  protocolVersion: string;
  hostId: HostId;
  brokerInstance: BrokerInstance;
  retryTimestamp: RetryTimestamp;
  serverTime: Rfc3339; // same emission sample as the enclosing response metadata
  host: {
    os: 'windows' | 'macos' | 'linux';
    arch: 'x64' | 'arm64';
    osBuild: string;
    libc: string | null;
  };
  cwd: string;
  defaultShell: {
    engine: ShellSpec['engine'];
    path: string;
    version: string;
  } | null; // features['io.shell'].detail carries the full installed engine inventory
  profiles: { supported: boolean; detail?: string };
  terminal: { supported: boolean; detail?: string };
  backend: BackendDescriptor;
  capabilities: CapabilitySet;
  limits: LimitSet;
  timings: TimingSample[];
}

export interface StartRequest {
  owner: Owner;
  requestId: RequestId;
  lifetime: Lifetime;
  deadlineMs?: number;
  spec: IoSpec;
}

export interface OperationDescriptor {
  owner: Owner;
  workerIncarnation: WorkerIncarnation | null;
  operationId: OperationId;
  requestId: RequestId;
  lifetime: Lifetime;
  state: OperationState;
  terminal: TerminalState | null;
  streams: OperationStreams;
  deadlineAt: Iso8601;
  createdAt: Iso8601;
}

export type DrainMode = 'abort' | 'cancel';

export type DrainState =
  | 'stopping'
  | 'stopped'
  | 'cancelling'
  | 'resuming'
  | 'finished'
  | 'aborted'
  | 'reconciled'
  | 'lost';

export interface DrainStatus {
  drainId: Opaque;
  requestId: RequestId;
  brokerInstance: BrokerInstance;
  state: DrainState;
  beganAt: Iso8601;
  deadlineAt: Iso8601;
  onDeadline: DrainMode;
  admission: 'open' | 'stopped' | 'resuming';
  committed: 'none' | 'abort' | 'cancel' | 'finish'; // decided when not 'none'
  cleanup: {
    complete: boolean;
    pending: OperationId[];
    scope: CleanupScope | null;
    certainty: 'proved' | 'uncertain';
  };
  remaining: {
    operations: OperationId[];
    nextCursor: Opaque | null;
    total: ExactU64;
  };
  resultAt: Iso8601 | null;
}

export type StartSpec<T> = T & { requestId: RequestId };

export interface OperationHandle {
  operationId: OperationId;
  requestId: RequestId;
  status(): Promise<OperationStatus>;
  wait(spec?: {
    timeoutMs?: number;
    afterVersion?: number;
  }): Promise<{ status: OperationStatus; done: boolean }>;
  ready(): Promise<{ launched: boolean; status: OperationStatus }>;
  cancel(options?: { gracefulMs?: number }): Promise<CancelResult>;
  deadline: {
    extend(totalMsFromAdmission: number): Promise<{
      accepted: boolean;
      deadlineAt: Iso8601;
      effectiveDeadlineAt?: Iso8601;
      limitingStageIndices?: number[];
    }>;
  };
  streams: OperationStreams;
  write(spec: {
    stream: StreamRef;
    writeId: string;
    offset: ExactU64;
    bytes: Uint8Array;
  }): Promise<{
    acceptedBytes: ExactU64;
    nextOffset: ExactU64;
    replayed: boolean;
  }>;
  closeStdin(spec: {
    stream: StreamRef;
    finalOffset: ExactU64;
  }): Promise<{ fence: 'queued' | 'applied' }>; // directional CLOSE of the writer; never producer EOF
  readRetained(spec: {
    stream: StreamRef;
    cursor: ExactU64;
    maxBytes: number;
    decoder: 'utf-8' | 'utf-8-lossy' | 'utf-16le' | 'system-codepage' | 'bytes';
    gapCursor?: Opaque;
    render?: RenderMode;
  }): Promise<{
    data: string;
    encoding: 'utf8' | 'base64';
    cursor: ExactU64;
    gaps: GapPage;
    truncated: boolean;
    render: RenderMode;
    renderedText: string | null;
    timingCoverage: TimingCoverage;
  }>;
  resize(spec: { cols: number; rows: number }): Promise<{ applied: boolean }>;
  artifacts(): Promise<ArtifactReceipt[]>;
}

export interface PipeListener {
  listenerId: ListenerId;
  endpointId: EndpointId;
  requestId: RequestId;
  endpoint: EndpointDescriptor;
  consumerMode: ConsumerMode;
  accept(spec: {
    requestId: RequestId;
    deadlineMs?: number;
    consumerMode?: ConsumerMode;
  }): Promise<PipeConnection>;
  close(spec?: {
    closeConnections?: boolean;
    drainDeadlineMs?: number;
  }): Promise<PipeListenerCloseResult>;
}

export interface PipeListenerCloseResult {
  closed: boolean;
  pending: StreamNumber[];
  /** Unresolved owners, including opens that have not acquired a stream number. */
  pendingCleanup: string[];
}

export interface PipeConnectionCloseResult {
  closed: boolean;
  closedDirections: StreamDirection[];
  disposition: 'drained' | 'discarded';
  /** One exact page per affected direction; duplex loss cannot fit one page. */
  discarded: GapPage[];
  pendingCleanup: string[];
}

export interface PipeConnection {
  streamNumber: StreamNumber;
  endpoint: EndpointDescriptor;
  readable: StreamRef; // direction 'out'
  writable: StreamRef; // direction 'in'
  readBytes(spec: {
    maxBytes: number;
    deadlineMs?: number;
  }): Promise<{ bytes: Uint8Array; eof: boolean }>; // destructive, live mode only
  readRetained(spec: {
    cursor: ExactU64;
    maxBytes: number;
    decoder: 'utf-8' | 'utf-8-lossy' | 'utf-16le' | 'system-codepage' | 'bytes';
    gapCursor?: Opaque;
    render?: RenderMode;
  }): Promise<{
    data: string;
    encoding: 'utf8' | 'base64';
    cursor: ExactU64;
    gaps: GapPage;
    truncated: boolean;
    retainedEnd: ExactU64;
    render: RenderMode;
    renderedText: string | null;
    timingCoverage: TimingCoverage;
  }>;
  writeBytes(spec: {
    writeId: string;
    offset: ExactU64;
    bytes: Uint8Array;
  }): Promise<{
    acceptedBytes: ExactU64;
    nextOffset: ExactU64;
    deadlineAt: Iso8601;
    replayed: boolean;
  }>;
  shutdownWrite(spec: { finalOffset: ExactU64 }): Promise<{
    supported: boolean;
    fence: 'queued' | 'applied' | null;
    code?: ErrorCode;
  }>; // local write fence only, where native half-close is advertised
  close(spec?: {
    drainDeadlineMs?: number;
    direction?: StreamDirection;
  }): Promise<PipeConnectionCloseResult>;
}

/** What the native lock knew about a holder that is gone. */
export interface DesktopPreviousHolder {
  identity: {
    pid: number;
    hostId: string;
    brokerInstance: string;
    sessionId: string;
    generation: number;
    acquiredAt: string;
  } | null;
  left: 'released' | 'abandoned' | 'unknown';
  inFlight: number | 'unknown';
}

export interface DesktopLease {
  leaseId: string;
  epoch: string;
  owner: { hostId: HostId; sessionId: SessionId; generation: number };
  acquiredAt: Iso8601;
  expiresAt: Iso8601;
  /** Present when the native lock reported a prior holder. */
  previousHolder?: DesktopPreviousHolder;
}

export interface DesktopStatus {
  epoch: string;
  state: 'free' | 'held' | 'pausing' | 'handoff-pending' | 'uncertain';
  holder: DesktopLease | null;
  inFlightActions: number;
  /** Prior holder known to the native lock, if any. */
  previousHolder?: DesktopPreviousHolder;
  waiters: number;
  capabilities: CapabilitySet;
}

export interface DesktopReleaseResult {
  leaseId: string;
  releasedAt: Iso8601;
  quiesced: boolean;
  inFlightActions: number;
}

export interface SpawnSpec {
  program: string;
  args?: string[]; // default []
  cwd?: string;
  env?: EnvPatch;
  stdin?: 'closed' | 'pipe' | { file: string }; // default 'pipe' in terminal mode, otherwise 'closed'
  mode: 'bytes' | 'terminal';
  terminal?: { cols: number; rows: number };
  deadlineMs?: number;
  lifetime?: Lifetime;
  output?: OutputSpec;
}

export interface ShellSpec {
  engine: 'pwsh' | 'windows-powershell' | 'cmd' | 'bash' | 'zsh' | 'sh';
  script: string;
  profile?: boolean; // default false
  interactive?: boolean; // default false
  mode: 'script' | 'terminal';
  cwd?: string;
  env?: EnvPatch;
  stdin?: 'closed' | 'pipe' | { file: string }; // default 'pipe' in terminal mode, otherwise 'closed'
  decoder?: 'utf-8' | 'utf-8-lossy' | 'utf-16le' | 'system-codepage';
  deadlineMs?: number;
  lifetime?: Lifetime;
  output?: OutputSpec;
}

export interface PipelineSpec {
  stages: PipelineStageSpec[]; // 1..16, linear, bytes only
  stdin: 'closed' | 'pipe' | { file: string }; // required: the first stdin is explicit
  completion: 'strict' | 'consumer';
  deadlineMs?: number;
  lifetime?: Lifetime;
  output?: OutputSpec;
}

export type PipelineStageSpec = Omit<SpawnSpec, 'mode' | 'stdin' | 'output'> & {
  mode?: 'bytes';
  output?: {
    captureStderr?: 'preview' | 'artifact';
    teeStderr?: Array<{ sink: 'file'; path: string; overwrite?: boolean }>;
  };
};

export interface OutputSpec {
  capture?: 'auto' | 'preview' | 'artifact' | 'discard'; // default 'auto'
  previewBytes?: number;
  tee?: Array<{
    sink: 'file';
    path: string;
    overwrite?: boolean;
    lossy?: boolean;
  }>;
  digest?: 'sha-256';
  lineTimestamps?: LineTimestampMode; // default 'off'
}

export type LineTimestampMode = 'off' | 'observed';

export type RenderMode = 'raw' | 'lines';

export type TimingCoverageState = 'complete' | 'partial' | 'unavailable';

export type TimingUnavailableReason =
  | 'disabled'
  | 'not-captured'
  | 'missing-sidecar'
  | 'budget-exhausted'
  | 'retention'
  | 'binary'
  | 'terminal'
  | 'native-copy';

export interface TimingCoverage {
  state: TimingCoverageState;
  reason: TimingUnavailableReason | null;
  indexedThrough: ExactU64 | null; // end offset of the append-only indexed prefix
  retainedRecords: number; // count of retained 32-byte batch records
  retainedBytes: number; // retainedRecords * limits.timing.recordBytes
  residentBytes: number; // resident paging bytes charged to this stream
}

export interface TimingIndexStatus {
  mode: LineTimestampMode;
  indexing: boolean; // false after a permanent stop
  coverage: TimingCoverageState;
  reason: TimingUnavailableReason | null;
  indexedThrough: ExactU64 | null;
}

export interface CopySpec {
  source: { stream: StreamRef } | { path: string };
  sink: { stream: StreamRef } | { path: string; overwrite?: boolean };
  hash?: 'sha-256';
  deadlineMs?: number;
  lifetime?: Lifetime;
}

export interface CmdFileSpec {
  path: string;
  args?: string[]; // default []
  cwd?: string;
  env?: EnvPatch;
  stdin?: 'closed' | 'pipe' | { file: string }; // default 'closed'
  deadlineMs?: number;
  lifetime?: Lifetime;
  output?: OutputSpec;
}

export type EnvPatch = Record<string, string | null>; // null deletes

export type IoSpec =
  | ({ kind: 'spawn' } & SpawnSpec)
  | ({ kind: 'pipeline' } & PipelineSpec)
  | ({ kind: 'shell' } & ShellSpec)
  | ({ kind: 'cmd-file' } & CmdFileSpec)
  | ({ kind: 'copy' } & CopySpec);

export interface ResponseSessionContext {
  owner: Owner;
  state: SessionState;
  expiresAt: Iso8601 | null; // null when closed
}

export interface ResponseMetadata {
  serverTime: Rfc3339; // broker OS clock, RFC3339 UTC, sampled once at emission
  utcOffsetMinutes: number; // local time minus UTC, positive east, same sampled instant
  visibleText: string; // compact human-readable block; never part of any payload
  session: ResponseSessionContext | null;
}

export type ToolResult<T> =
  | { ok: true; response: ResponseMetadata; result: T }
  | {
      ok: false;
      response: ResponseMetadata;
      error: OperationError;
      operation?: OperationRef;
      status?: OperationStatus | DrainStatus;
    };

export const ERROR_CODES = [
  'SESSION_UNKNOWN',
  'SESSION_EXPIRED',
  'SESSION_CLOSED',
  'SESSION_GENERATION_STALE',
  'SESSION_WRONG_BROKER',
  'SESSION_RESET',
  'REQUEST_CONFLICT',
  'REQUEST_EXPIRED',
  'REQUEST_CLOCK_SKEW',
  'OPERATION_UNKNOWN',
  'OPERATION_TERMINAL',
  'OPERATION_NOT_OWNED',
  'QUEUE_TIMEOUT',
  'DEADLINE_EXPIRED',
  'DEADLINE_EXTENSION_REFUSED',
  'NATIVE_HANDLE_STALE',
  'CAPACITY_EXCEEDED',
  'CONTROL_CAPACITY',
  'RESOURCE_LIMIT',
  'RESPONSE_TOO_LARGE',
  'STREAM_OFFSET_MISMATCH',
  'STREAM_OFFSET_OVERFLOW',
  'STREAM_NUMBER_EXHAUSTED',
  'STREAM_CLOSED',
  'STREAM_UNBOUND',
  'STREAM_OPEN_CONFLICT',
  'STREAM_GAP',
  'STREAM_CREDIT_TIMEOUT',
  'STREAM_STALE_INCARNATION',
  'STREAM_CURSOR_OUT_OF_RANGE',
  'ENDPOINT_UNSUPPORTED',
  'ENDPOINT_MISSING',
  'ENDPOINT_BUSY',
  'ENDPOINT_BROKEN',
  'ENDPOINT_CLOSED',
  'ENDPOINT_PATH_LIMIT',
  'CONSUMER_MODE_CONFLICT',
  'CONSUMER_MODE_UNSUPPORTED',
  'OUTPUT_NOT_RETAINED',
  'FILE_NOT_FOUND',
  'FILE_EXISTS',
  'FILE_PERMISSION',
  'DISK_FULL',
  'PATH_UNSUPPORTED_NAME',
  'ARTIFACT_NOT_FOUND',
  'ARTIFACT_EXPIRED',
  'ARTIFACT_RELEASED',
  'ARTIFACT_QUOTA_EXCEEDED',
  'ARTIFACT_PIN_CONFLICT',
  'WRITE_RETRY_EXPIRED',
  'DRAIN_UNKNOWN',
  'DRAIN_ALREADY_ACTIVE',
  'DRAIN_NOT_QUIESCENT',
  'DRAIN_NOT_DECIDED',
  'DRAIN_EPOCH_STALE',
  'BACKEND_UNAVAILABLE',
  'BACKEND_VERSION_MISMATCH',
  'CAPABILITY_UNAVAILABLE',
  // The native console refusal keeps its own code at the public surface; the
  // win32 code from CreatePseudoConsole remains available in `nativeCode`.
  'NATIVE_CONSOLE_FAILED',
  'NATIVE_ERROR',
  'NOT_IMPLEMENTED_DEFERRED',
  'ARGUMENT_INVALID',
  'ARGUMENT_NUL',
  'ARGUMENT_TOO_LONG',
  'ENVIRONMENT_INVALID',
  'CMD_ADAPTER_REQUIRED',
  'PROGRAM_NOT_FOUND',
  'PROCESS_NOT_FOUND',
  'PROCESS_IDENTITY_STALE',
  'CONTRACT_VERSION_UNSUPPORTED',
  'FRAME_TOO_LARGE',
  'PROTOCOL_VIOLATION',
  'INTERNAL',
] as const;

export type ErrorCode = (typeof ERROR_CODES)[number];

export interface OperationError {
  code: ErrorCode;
  phase:
    | 'admission'
    | 'queue'
    | 'launch'
    | 'running'
    | 'read'
    | 'write'
    | 'close'
    | 'cleanup'
    | 'artifact'
    | 'lookup'
    | 'drain';
  message: string;
  retryable: boolean;
  retryAfterMs?: number;
  dimension?: keyof LimitSet | string;
  scope?: string;
  hostId?: HostId;
  requestId?: RequestId;
  operationId?: OperationId;
  streamNumber?: StreamNumber;
  endpointId?: EndpointId;
  drainId?: Opaque;
  capability?: CapabilityName;
  alternatives?: string[];
  nativeCode?: string | number;
  certainty?: 'proved' | 'uncertain';
  partialOutput?: { retainedBytes: ExactU64; artifact?: ArtifactReceipt };
  cleanup?: { scope: CleanupScope | null; complete: boolean };
  nextStep?: string;
}

export interface WorkerHello {
  protocolVersion: string;
  hostId: string;
  brokerInstance: string;
  sessionId: string;
  generation: number;
  workerIncarnation: string;
  incarnationEpoch: number;
  platform: {
    os: 'windows' | 'macos' | 'linux';
    arch: 'x64' | 'arm64';
    osBuild: string;
  };
  capabilities: CapabilitySet;
  limits: LimitSet;
  cleanup: { scope: CleanupScope | null; certainty: 'supported' | 'uncertain' };
  build: { version: string; commit: string | null; targetTriple: string };
}

export interface WriteFenceStatus {
  kind: 'write-fence';
  action: 'shutdown-write';
  fence: 'queued' | 'applied';
  counters: ByteCounters;
}

export interface ArtifactManifest {
  schemaVersion: 1;
  artifactId: string;
  installationId: string;
  hostId: string;
  producer: {
    brokerInstance: string;
    workerIncarnation: string | null;
    backend: 'node-reference' | 'rust';
    version: string;
  };
  origin: ArtifactReceipt['origin'];
  byteRange: { start: 0; end: ExactU64 };
  state: ArtifactState;
  digest: { algorithm: 'sha-256'; hex: string } | null;
  mediaType: string;
  createdAt: string;
  operationTerminalAt: RetryTimestamp | null; // retry timestamp scale; terminal state selected, not cleanup completion
  finalizedAt: RetryTimestamp | null; // manifest finalization only
  reconciledAt: RetryTimestamp | null; // startup reconciliation of an orphan manifest
  retentionDeadline: RetryTimestamp | null; // null until the anchor resolves, then set once
  expiresAt: string | null; // display projection; null while unresolved
  releasedAt: string | null;
  cleanup: {
    scope: 'job' | 'cgroup' | 'process-group' | null;
    complete: boolean;
  };
  data: { file: string; reservedBytes: ExactU64 }; // runtime-relative to the artifact root
  partialFile: string | null; // e.g. the same name with a '.partial' suffix
}

export interface DiagnosticBundle {
  schemaVersion: 1;
  generatedAt: string;
  hostId: string;
  brokerInstance: string;
  protocolVersion: string;
  backend: BackendDescriptor;
  sessions: Array<{
    sessionId: string;
    generation: number;
    state: SessionState;
    activeJobs: number;
    queuedEvaluations: number;
    expiresAt: string | null; // null for a closed session
  }>;
  capacity: {
    dimensions: Array<{
      name: string;
      used: number;
      limit: number;
      scope: 'session' | 'global';
    }>;
  };
  records: { admissions: number; pinned: number; cap: number };
  drain: { active: DrainStatus | null; retained: number; cap: number };
  artifacts: {
    count: number | null;
    reservedBytes: number | null;
    quotaBytes: number | null;
    oldestExpiresAt: string | null;
  };
  native: {
    workerIncarnation: string | null;
    cleanupScope: CleanupScope | null;
    /**
     * Null when the native partition is undecided: an unavailable observation
     * is never reported as an observed zero. `coverage.nativePartition` names
     * which it is.
     */
    cleanupPending: number | null;
    stuckCleanup: Array<{ operationId: string; ageMs: number }> | null;
  };
  timings: TimingSample[];
  recentErrors: Array<{
    code: string;
    phase: string;
    at: string;
    requestId?: string;
    operationId?: string;
    nativeCode?: string | number;
    certainty?: 'proved' | 'uncertain';
    partialOutput?: { retainedBytes: ExactU64; artifact?: ArtifactReceipt };
    cleanup?: { scope: CleanupScope | null; complete: boolean };
    nextStep?: string;
  }>;
  /**
   * Observation window and row accounting. Newly produced bundles always
   * populate it; it is optional only for backward compatibility.
   */
  coverage?: {
    since: Iso8601; // this broker's diagnostic collector start; not durable history
    sessions: { total: ExactU64; omitted: ExactU64 };
    stuckCleanup: {
      total: ExactU64 | null;
      omitted: ExactU64 | null;
      endpointPending: ExactU64 | null;
      workerPending: ExactU64 | null;
    };
    workers: {
      total: ExactU64 | null;
      incarnation: 'none' | 'single' | 'multiple' | 'unobserved' | null;
    };
    admissionPending: ExactU64;
    artifacts: 'complete' | 'recovery-incomplete' | null;
    /** Whether the native partition was decided for this bundle. */
    nativePartition: 'proved' | 'unavailable';
    /** Why it was not, when `nativePartition` is `unavailable`. */
    nativePartitionReason:
      | 'not-instrumented'
      | 'clock-unavailable'
      | 'proof-unavailable'
      | null;
    drain: 'not-implemented' | 'observed';
    capacityUnavailable: string[]; // closed configured dimension names only
    timingsUnavailable: Array<TimingSample['stage']>;
    timingSamplesEvicted: ExactU64;
    recentErrorsEvicted: ExactU64;
    recentErrorsOmitted: ExactU64; // retained rows excluded by response fitting
  };
}

export type ProcessParentLink = 'root' | 'verified' | 'parent-exited-or-reused';

/** A field the caller asked for but this process would not yield. */
export interface ProcessUnavailable {
  unavailable: 'access-denied' | 'unavailable';
}

export interface ProcessTreeInclude {
  imagePath?: boolean;
  commandLine?: boolean;
}

export interface ProcessTreeSpec {
  rootPid?: number;
  /** Identity check against pid reuse; pairs with rootPid. */
  rootCreatedAt?: ExactU64;
  imageName?: string;
  include?: ProcessTreeInclude;
  maxNodes?: number;
}

export interface ProcessTreeNode {
  pid: number;
  parentPid: number;
  parentLink: ProcessParentLink;
  createdAt: ExactU64;
  imageName: string;
  depth: number;
  imagePath?: string | ProcessUnavailable;
  commandLine?: string | ProcessUnavailable;
}

export interface ProcessTreeResult {
  nodes: ProcessTreeNode[];
  snapshotAt: ExactU64;
  truncated: boolean;
}

/** The proposed `nodeRepl.process` bridge surface from api.md section 7. */
export interface NodeReplProcessBridge {
  tree(spec?: ProcessTreeSpec): Promise<ProcessTreeResult>;
}

/**
 * The proposed `nodeRepl.io` bridge surface from api.md section 7. Each method
 * maps onto the same admission path as the corresponding MCP tool; this module
 * declares the surface only.
 */
export interface NodeReplIoBridge {
  newRequestId(): RequestId;
  /** The lone-stream variant of EndpointRef; handles name themselves through ref(). */
  endpointRef(stream: StreamRef): EndpointRef;
  spawn(spec: StartSpec<SpawnSpec>): Promise<OperationHandle>;
  pipeline(spec: StartSpec<PipelineSpec>): Promise<OperationHandle>;
  shell(spec: StartSpec<ShellSpec>): Promise<OperationHandle>;
  cmdFile(spec: StartSpec<CmdFileSpec>): Promise<OperationHandle>;
  copy(spec: StartSpec<CopySpec>): Promise<OperationHandle>;
  pipe: {
    listen(spec: {
      requestId: RequestId;
      endpoint: FileEndpoint;
      deadlineMs?: number;
      consumerMode?: ConsumerMode;
    }): Promise<PipeListener>;
    connect(spec: {
      requestId: RequestId;
      endpoint: FileEndpoint;
      deadlineMs?: number;
      consumerMode?: ConsumerMode;
    }): Promise<PipeConnection>;
  };
  file: {
    source(spec: {
      requestId: RequestId;
      path: string;
      deadlineMs?: number;
      consumerMode?: ConsumerMode;
    }): Promise<FileSource>;
    sink(spec: {
      requestId: RequestId;
      path: string;
      overwrite?: boolean;
      deadlineMs?: number;
      consumerMode?: ConsumerMode;
    }): Promise<FileSink>;
  };
}

/** The proposed `nodeRepl.desktop` bridge surface from api.md section 7. */
export interface NodeReplDesktopBridge {
  acquire(spec: {
    requestId: RequestId;
    deadlineMs?: number;
  }): Promise<DesktopLease>;
  renew(spec: { leaseId: string; aheadMs?: number }): Promise<DesktopLease>;
  status(spec?: { leaseId?: string }): Promise<DesktopStatus>;
  release(spec: {
    leaseId: string;
    quiesce?: boolean;
  }): Promise<DesktopReleaseResult>;
  handoff(spec: {
    leaseId: string;
    toSession: SessionId;
    requestId: RequestId;
  }): Promise<DesktopLease>;
  pause(spec: {
    requestId: RequestId;
    deadlineMs?: number;
  }): Promise<{ pausedAt: Iso8601; epoch: string }>;
  withLease(
    spec: { requestId: RequestId; deadlineMs?: number },
    run: (lease: DesktopLease) => Promise<void>,
  ): Promise<void>;
}

/** The global bridge shape documented for the persistent kernel. */
export interface NodeReplBridge {
  io: NodeReplIoBridge;
  desktop: NodeReplDesktopBridge;
  process: NodeReplProcessBridge;
}
