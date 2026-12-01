/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/** Native process facts consumed by the broker; lifecycle and replay remain broker-owned. */
import type { BatchObservation } from './output-contract.js';
import type {
  PipelineLaunchConfig,
  PipelineStreamAllocation,
  PipelineSpawnInput,
} from './pipeline-contract.js';
import type {
  CapturedTerminalConfig,
  TerminalInterruptOutcome,
  TerminalStreamAllocation,
  TerminalSpawnInput,
  TerminalResizeInput,
  TerminalResizeOutcome,
  TerminalCloseInput,
} from './terminal-contract.js';
import type {
  CleanupScope,
  ExactU64,
  GapRecord,
  LimitSet,
  OperationError,
  OperationRef,
  OutputSpec,
  Owner,
  PipeConnectionCloseResult,
  RequestId,
  StreamRef,
} from './types.js';

/** Native monotonic milliseconds. Never a durable retry timestamp or an ISO time. */
export type NativeMilliseconds = number;

export interface NativeClockCapability {
  readonly kind: 'monotonic' | 'wall-clock-only';
  /** Supplied by a documented suspend-inclusive native clock; qualification is separate. */
  readonly suspendAware: boolean;
}

export interface BackendCapabilities {
  readonly byteSpawn: boolean;
  /** Full Windows command lines supported by the exact provisioned worker. */
  readonly rawCommandLine?: boolean;
  /** Direct native linear graph execution; independent of single-process launch. */
  readonly pipeline?: boolean;
  /** Exact stage-deadline wire version, independent of basic pipeline support. */
  readonly pipelineStageDeadlines?: 1;
  /** Exact consumer relay/retirement wire; absent on unimplemented targets. */
  readonly pipelineConsumerRelay?: 1;
  /** Exact terminal wire; absent until the provisioned backend implements it. */
  readonly terminalProtocol?: 1;
  /** Null until a real ownership scope exists on this host. */
  readonly ownership: CleanupScope | null;
  readonly clock: NativeClockCapability;
  /** True only when the worker enforces the deadline without JavaScript. */
  readonly deadlineEnforcedNatively: boolean;
  readonly detail: string | null;
}

/**
 * Immutable launch facts captured at admission. `env` is the complete
 * environment the child will receive, already merged and frozen.
 */
export interface CapturedProcessConfig {
  readonly owner: Readonly<Owner>;
  readonly configVersion: number;
  readonly program: string;
  readonly argv: readonly string[];
  /** Full Windows command line, including the executable token. Internal only;
   * mutually exclusive with nonempty argv. Absent preserves normal argv launch. */
  readonly commandLine?: string;
  /** Windows byte mode only: the child gets its own windowless console at
   * this input/output code page. Absent keeps the system-created console at
   * the OEM code page. */
  readonly consoleCodePage?: 65001;
  readonly cwd: string;
  readonly env: Readonly<Record<string, string>>;
  readonly stdin: 'closed' | 'pipe' | { readonly file: string };
  readonly output: Readonly<OutputSpec>;
  readonly limits: Readonly<LimitSet>;
}

/**
 * The stdin credit contract the worker must honour. One write request never
 * exceeds `maxWriteBytes`; the worker pauses reading when its input queue
 * reaches `highWaterMark` and may not exceed it by more than `overshoot`.
 */
export interface InputCreditContract {
  readonly maxWriteBytes: ExactU64;
  readonly highWaterMark: ExactU64;
  readonly overshoot: ExactU64;
}

/** A readable's real bound: high-water mark plus the maximum borrowed batch. */
export interface ReadableBounds {
  readonly producerBufferedBytes: ExactU64;
  readonly maxBatchBytes: ExactU64;
}

export interface ProcessStreamAllocation {
  /** Real per-worker identity, assigned by the worker and never reused. */
  readonly workerIncarnation: string;
  readonly stdin: StreamRef | null;
  readonly stdout: StreamRef;
  readonly stderr: StreamRef;
  /** Actual backend buffers/copies/overshoot charged before capture preparation. */
  readonly outputCredit: Readonly<
    Record<
      'stdout' | 'stderr',
      {
        readonly producerBufferedBytes: ExactU64;
        readonly maxBatchBytes: ExactU64;
      }
    >
  >;
  /**
   * Test-only BYT-11.1 seam: the accepted input prefix a staged worker starts
   * at. Absent for every product worker, where the prefix starts at zero.
   */
  readonly stdinSeed?: ExactU64;
}

/**
 * The operation identity a backend learns at claim time, derived from the single
 * `OperationRef` declaration. The status members stay broker-owned.
 */
export type BackendOperationIdentity = Pick<
  OperationRef,
  'owner' | 'operationId' | 'requestId'
>;

/** Synchronously registered and revocable launch authority. */
export interface LaunchClaim {
  readonly operationId: BackendOperationIdentity['operationId'];
  readonly requestId: BackendOperationIdentity['requestId'];
  /** Aborted by the bound registry lease signal or by `revoke()`. */
  readonly signal: AbortSignal;
  readonly revoked: boolean;
  /** Idempotent; carries the exact cancellation/revocation error. */
  revoke(error: OperationError): void;
}

export type ProducerEndFact =
  | { readonly kind: 'eof'; readonly finalOffset: ExactU64 }
  | {
      readonly kind: 'forced-close';
      readonly observedOffset: ExactU64;
      readonly cause: GapRecord['cause'];
    };

export interface OutputCallbackResult {
  /** Exact prefix the broker took responsibility for. The rest is worker-owned. */
  readonly acceptedBytes: ExactU64;
  readonly error: OperationError | null;
}

export interface ProcessExitFact {
  readonly exitCode: number | null;
  /** The POSIX signal name (`SIGINT`, `SIGKILL`, ...) or `SIG<n>`; never a
   * combined token. */
  readonly signal: string | null;
  /** The kernel's core-dump bit; absent only on a producer that cannot know it. */
  readonly coreDump?: boolean | null;
  readonly atNativeMs: NativeMilliseconds;
  readonly certainty: 'proved' | 'uncertain';
}

export interface CleanupFacts {
  readonly scope: CleanupScope | null;
  readonly complete: boolean;
  readonly certainty: 'proved' | 'uncertain';
  /** Identities that remain owned; empty does not by itself prove completion. */
  readonly pending: readonly string[];
  /**
   * The cleanupComplete predicate breakdown (lifecycle.md 6.1) as the native
   * owner last reported it; absent when the producer reports none.
   */
  readonly predicates?: CleanupPredicates;
  /** The timing behind the termination predicate; absent when unreported. */
  readonly escalation?: NativeEscalation;
  /**
   * The worker's ownership-descendant census from the terminal record; absent
   * when the record carries none. `detachedUncertain` is null when the census
   * did not complete, never a zero standing in for unknown.
   */
  readonly descendants?: { readonly detachedUncertain: number | null };
}

/** Native cancellation escalation instants, on the worker's own clock. */
export interface NativeEscalation {
  /**
   * The platform's graceful step, or `unavailable` when it defines none for
   * this mode. Bytes mode has no interrupt, so its graceful step is honestly
   * absent even though the cancel still closes queued input first.
   */
  readonly gracefulAction: 'stdin-close' | 'interrupt' | 'none' | 'unavailable';
  /** Why no graceful step exists; null when the platform defines one. */
  readonly gracefulDetail: string | null;
  /** Sleep-inclusive monotonic instant the cancel was accepted. */
  readonly requestedAtNativeMs: number;
  /** Instant intake stopped; 0 when the operation had no piped input. */
  readonly inputClosedAtNativeMs: number;
  /** Input bytes accepted and never written to the child. */
  readonly discardedBytes: number;
  /** Instant forced native cleanup began; 0 when no force was needed. */
  readonly forcedAtNativeMs: number;
  /** The scope forced cleanup acts within; null when nothing was forced. */
  readonly forcedScope: CleanupScope | null;
  /** Instant cleanup was proved complete; 0 while pending or uncertain. */
  readonly cleanupCompletedAtNativeMs: number;
}

/** lifecycle.md 6.1, one leaf per predicate the native owner observes. */
export interface CleanupPredicates {
  /** Termination of owned processes: requested and then observed. */
  readonly termination: 'not-requested' | 'requested' | 'observed';
  /** Whether the owned scope (Job, cgroup, group) was observed empty. */
  readonly ownedScope: 'unknown' | 'active' | 'empty';
  /** Pending native I/O and cancellation requests. */
  readonly pendingIo: 'none' | 'pending';
  /** Owned handles disposed and I/O threads joined by native finalization. */
  readonly finalization: 'pending' | 'complete';
}

export type WriteOutcome =
  | {
      readonly kind: 'accepted';
      readonly acceptedBytes: ExactU64;
      /** Cumulative bytes handed to the OS endpoint. */
      readonly writtenBytes: ExactU64;
      readonly nextOffset: ExactU64;
      readonly continued: false;
    }
  | {
      readonly kind: 'rejected';
      /** Exact prefix taken before the failure; zero is a fact, not an absence. */
      readonly acceptedBytes: ExactU64;
      readonly writtenBytes: ExactU64;
      readonly certainty: 'proved' | 'uncertain';
      readonly error: OperationError;
    };

export type StdinFenceOutcome =
  | {
      readonly kind: 'accepted';
      readonly fence: 'queued' | 'applied';
      readonly finalOffset: ExactU64;
    }
  | {
      readonly kind: 'rejected';
      readonly acceptedBytes: ExactU64;
      readonly certainty: 'proved' | 'uncertain';
      readonly error: OperationError;
    };

export interface DeadlineOutcome {
  readonly accepted: boolean;
  readonly nativeDeadlineMs: NativeMilliseconds;
  /** Present together for version-1 pipeline deadline acknowledgements. */
  readonly effectiveDeadlineNativeMs?: NativeMilliseconds;
  readonly limitingStageIndices?: readonly number[];
}

export interface SpawnInput {
  readonly claim: LaunchClaim;
  readonly config: CapturedProcessConfig;
  readonly streams: ProcessStreamAllocation;
  readonly input: InputCreditContract;
  /** Absolute native deadline computed from the admission-time anchor. */
  readonly deadlineNativeMs: NativeMilliseconds;

  /**
   * Awaited before the next read on that direction. The buffer stays owned by
   * the worker until the promise settles and the worker keeps the unaccepted
   * suffix. One outstanding callback per direction is the credit.
   */
  readonly onOutput: (
    direction: 'stdout' | 'stderr',
    batch: {
      readonly offset: ExactU64;
      readonly bytes: Uint8Array;
      readonly observation: BatchObservation | null;
    },
  ) => Promise<OutputCallbackResult>;

  /** Cumulative native stdin facts; arrival may precede a write reply. */
  readonly onInputProgress?: (facts: {
    readonly writtenBytes: ExactU64;
    readonly discardedBytes: ExactU64;
  }) => void;

  /** Exactly once per direction, before release. Never inferred from exit. */
  readonly onProducerEnd: (
    direction: 'stdout' | 'stderr',
    end: ProducerEndFact,
  ) => void;

  /** Exactly once. Never proves output EOF. */
  readonly onExit: (fact: ProcessExitFact) => void;
  /** Native deadline observation, independent of exit/output/JS timer progress. */
  readonly onDeadline: (atNativeMs: NativeMilliseconds) => void;

  /** Zero or more monotone cleanup observations, independent of exit. */
  readonly onCleanup: (facts: CleanupFacts) => void;

  /** A native failure independent of the exit fact. */
  readonly onFailure: (error: OperationError) => void;
}

/**
 * Native worker seam. Every method may fail with a structured error.
 * The broker maps facts to lifecycle; this seam never selects a terminal cause.
 */
export interface ProcessBackend {
  capabilities(): BackendCapabilities;

  /**
   * Resolve an executable for `io_explain` and pre-admission validation.
   * No claim, no allocation, no launch and no side effect.
   */
  resolveProgram(input: {
    readonly program: string;
    readonly cwd: string;
    readonly env: Readonly<Record<string, string>>;
  }): Promise<{
    readonly path: string | null;
    readonly error: OperationError | null;
  }>;

  /**
   * Synchronous registration bound to the existing registry lease signal.
   * Throws when the backend cannot register another claim.
   */
  claim(
    owner: Readonly<Owner>,
    operationId: string,
    requestId: RequestId,
    leaseSignal: AbortSignal,
  ): LaunchClaim;

  /**
   * Reserve real stream capacity and obtain the worker incarnation and stream
   * references. May be asynchronous. Never launches the target command. The
   * broker calls this before `output.prepare` and admission so the admitted
   * record names the real streams.
   */
  allocateStreams(
    claim: LaunchClaim,
    config: CapturedProcessConfig,
  ): Promise<ProcessStreamAllocation>;

  /**
   * Resolves once launch is observed, never at process exit. Rejects with a
   * structured launch failure/revocation; every pending resource stays reachable
   * through claim. The broker observes this promise in its background lifecycle;
   * io_run waits only for its bounded observation window, not an unbounded launch.
   */
  spawn(input: SpawnInput): Promise<void>;
  allocatePipelineStreams?(
    claim: LaunchClaim,
    config: PipelineLaunchConfig,
  ): Promise<PipelineStreamAllocation>;
  spawnPipeline?(input: PipelineSpawnInput): Promise<void>;
  allocateTerminalStreams?(
    claim: LaunchClaim,
    config: CapturedTerminalConfig,
  ): Promise<TerminalStreamAllocation>;
  spawnTerminal?(input: TerminalSpawnInput): Promise<void>;
  resizeTerminal?(input: TerminalResizeInput): Promise<TerminalResizeOutcome>;
  closeTerminal?(input: TerminalCloseInput): Promise<PipeConnectionCloseResult>;

  /**
   * Request the one synthetic interrupt byte for a live terminal. Optional: a
   * worker without the interrupt lane leaves the method absent, which the
   * broker reports as CAPABILITY_UNAVAILABLE rather than approximating.
   */
  interruptTerminal?(input: {
    readonly claim: LaunchClaim;
    readonly stream: StreamRef;
  }): Promise<TerminalInterruptOutcome>;

  /**
   * Borrow the immutable buffer until settlement, including pending native I/O after timeout. At most one outstanding write per direction. Exact partial writes. No write ID: deduplication and replay authority
   * live only in the broker's bounded write ledger.
   */
  write(input: {
    readonly claim: LaunchClaim;
    readonly stream: StreamRef;
    readonly offset: ExactU64;
    readonly bytes: Uint8Array;
    readonly deadlineNativeMs: NativeMilliseconds;
  }): Promise<WriteOutcome>;

  /** Local writer fence at an exact offset; never a peer-EOF claim. */
  closeStdin(input: {
    readonly claim: LaunchClaim;
    readonly stream: StreamRef;
    readonly finalOffset: ExactU64;
    readonly drainDeadlineNativeMs: NativeMilliseconds;
  }): Promise<StdinFenceOutcome>;

  /** Idempotent cancel; independent of a stalled output or exit path. */
  cancel(claim: LaunchClaim): Promise<void>;

  /** Absolute native deadline; refused once terminal or once the OLD deadline elapsed. Never revive expired work. */
  extendDeadline(
    claim: LaunchClaim,
    nativeDeadlineMs: NativeMilliseconds,
  ): Promise<DeadlineOutcome>;

  /**
   * Non-blocking cleanup observation. Must resolve with currently known facts
   * without awaiting output, exit or a native cleanup stall.
   */
  cleanup(claim: LaunchClaim): Promise<CleanupFacts>;

  /**
   * Bounded handle release. Returns the cleanup facts it actually observed; it
   * never claims that every handle is gone.
   */
  release(claim: LaunchClaim): Promise<CleanupFacts>;

  /** Native continuous clock. The broker samples an anchor at admission. */
  clock(): {
    readonly capability: NativeClockCapability;
    nowMs(): NativeMilliseconds;
    /** Upper bound of the admission sample for quantized deadline clocks. */
    deadlineAnchorMs?(): NativeMilliseconds;
  };
}
