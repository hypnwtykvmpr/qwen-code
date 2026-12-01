/** @license SPDX-License-Identifier: Apache-2.0 */

/**
 * Development declarations for terminal protocol v1. Producers, validation and
 * routing are integrated separately; this module advertises no capability.
 */
import type { BatchObservation } from './output-contract.js';
import type {
  CapturedProcessConfig,
  CleanupFacts,
  InputCreditContract,
  LaunchClaim,
  NativeMilliseconds,
  OutputCallbackResult,
  ProcessExitFact,
  ProducerEndFact,
  ReadableBounds,
} from './process-contract.js';
import type {
  ByteCounters,
  ExactU64,
  GapPage,
  OperationError,
  StreamDirection,
  StreamRef,
} from './types.js';

/** Positive exact integers no greater than 1000; normalized default is 80 x 24. */
export interface TerminalGeometry {
  readonly cols: number;
  readonly rows: number;
}

export interface CapturedTerminalConfig extends CapturedProcessConfig {
  readonly terminal: Readonly<TerminalGeometry>;
}

/** Two distinct real stream numbers; neither is a stdout/stderr alias. */
export interface TerminalStreamAllocation {
  readonly workerIncarnation: string;
  /** Positive safe integer from the same allocator used by process/pipeline. */
  readonly reservationId: number;
  readonly terminalProtocol: 1;
  readonly input: StreamRef;
  readonly output: StreamRef;
  /** Requested initial geometry, not proof of native application. */
  readonly geometry: Readonly<TerminalGeometry>;
  readonly outputCredit: ReadableBounds;
}

export interface TerminalSpawnInput {
  readonly claim: LaunchClaim;
  readonly config: CapturedTerminalConfig;
  readonly streams: TerminalStreamAllocation;
  readonly input: InputCreditContract;
  /** Original admission anchor plus the relative budget; retries never rebase it. */
  readonly deadlineNativeMs: NativeMilliseconds;
  /** One borrowed output batch; its buffer remains owned until settlement. */
  readonly onOutput: (
    streamNumber: number,
    batch: {
      readonly offset: ExactU64;
      readonly bytes: Uint8Array;
      readonly observation: BatchObservation | null;
    },
  ) => Promise<OutputCallbackResult>;
  readonly onProducerEnd: (streamNumber: number, fact: ProducerEndFact) => void;
  /** Native user/file frontiers; synthetic interrupt bytes are excluded. */
  readonly onInputProgress: (fact: {
    readonly acceptedBytes: ExactU64;
    readonly writtenBytes: ExactU64;
    readonly discardedBytes: ExactU64;
  }) => void;
  readonly onExit: (fact: ProcessExitFact) => void;
  readonly onDeadline: (atNativeMs: NativeMilliseconds) => void;
  readonly onCleanup: (fact: CleanupFacts) => void;
  readonly onFailure: (error: OperationError) => void;
  /** Full observed state; specific facts are delivered once through their callbacks. */
  readonly onTerminalSnapshot: (fact: TerminalSnapshot) => void;
}

export interface TerminalResizeInput {
  readonly claim: LaunchClaim;
  readonly geometry: Readonly<TerminalGeometry>;
}

/** An unapplied result reports the last actual geometry, not the requested size. */
export interface TerminalResizeOutcome extends TerminalGeometry {
  readonly applied: boolean;
}

/** Answer to one asynchronous interrupt request; the snapshot leaf stays authoritative. */
export interface TerminalInterruptOutcome {
  readonly requested: boolean;
  readonly interrupt: TerminalSnapshot['interrupt'];
}

export interface TerminalCloseInput {
  readonly claim: LaunchClaim;
  /** Either real terminal stream identifies the same logical pair. */
  readonly stream: StreamRef;
  /** Explicit direction closes that lane; omission requests whole-terminal hangup. */
  readonly direction?: StreamDirection;
  /** Required when the requested close affects pipe-owned input. */
  readonly finalOffset?: ExactU64;
  /** Sampled once for the logical close and retained across observations. */
  readonly drainDeadlineNativeMs: NativeMilliseconds;
}

export interface TerminalControlRef {
  readonly requestId: string;
  readonly kind: 'spawn-terminal' | 'terminal-resize' | 'terminal-close';
}

export interface TerminalCloseFact<E = OperationError> {
  readonly requestId: string;
  /** Null denotes whole-terminal close, not an unbound direction. */
  readonly direction: StreamDirection | null;
  readonly requestedFinalOffset: ExactU64 | null;
  /** Native-owned file/closed input samples this when its intake is fenced. */
  readonly finalOffset: ExactU64 | null;
  readonly drainDeadlineNativeMs: NativeMilliseconds;
  readonly closedDirections: readonly StreamDirection[];
  readonly error: E | null;
}

/**
 * The native projection substitutes its existing cleanup/error leaves before
 * normalization. Host consumers use TerminalSnapshot below. All other fields
 * retain the same meaning; generic parameters are not serialized JSON fields.
 */
export interface TerminalSnapshotShape<E, C> {
  readonly version: 1;
  /** Positive exact revision; changes only when retained observations change. */
  readonly revision: ExactU64;
  readonly streams: {
    readonly input: number;
    readonly output: number;
  };
  readonly launch: {
    readonly state:
      | 'reserved'
      | 'creating'
      | 'launched'
      | 'failed'
      | 'not-launched';
    readonly pid: number | null;
    readonly error: E | null;
  };
  /** Null until creation applies the initial geometry. Resize may shrink it. */
  readonly geometry: (TerminalGeometry & { readonly requestId: string }) | null;
  readonly console: {
    /** 'conpty' on Windows; 'unix-pty' on a Unix worker that serves terminal v1. */
    readonly kind: 'conpty' | 'unix-pty';
    readonly creation: 'not-started' | 'pending' | 'created' | 'failed';
    readonly closeRequested: boolean;
    /** Local invocation/handle disposition only; no client-exit or EOF proof. */
    readonly closeReturned: boolean;
  };
  readonly input: {
    readonly source: 'closed' | 'pipe' | 'file';
    /** Native user/file counts, with peerRead null and retained zero. */
    readonly counters: ByteCounters;
    readonly fence: {
      readonly finalOffset: ExactU64;
      readonly fence: 'queued' | 'applied';
    } | null;
    readonly closed: boolean;
    readonly discarded: GapPage | null;
  };
  readonly output: {
    readonly readOffset: ExactU64;
    readonly acknowledgedOffset: ExactU64;
    readonly end: ProducerEndFact | null;
    readonly closed: boolean;
    readonly discarded: GapPage | null;
  };
  readonly control: {
    readonly active: TerminalControlRef | null;
    readonly queued: readonly TerminalControlRef[];
  };
  /** At most one close per input, output and whole-terminal scope. */
  readonly closes: ReadonlyArray<TerminalCloseFact<E>>;
  readonly interrupt: 'not-requested' | 'pending' | 'written' | 'not-issued';
  /** Serialization of the same native owner decision, never a second latch. */
  readonly decision: {
    readonly cause: 'exited' | 'cancelled' | 'deadline' | 'failed' | 'lost';
    readonly atNativeMs: NativeMilliseconds;
    readonly error: E | null;
  } | null;
  /** First operation-affecting native failure, even if another decision won. */
  readonly failure: E | null;
  /** Real raw observation, independent of the cause and console-close state. */
  readonly exit: ProcessExitFact | null;
  readonly deadline: {
    readonly deadlineNativeMs: NativeMilliseconds;
    readonly atNativeMs: NativeMilliseconds;
  } | null;
  readonly cleanup: C;
}

export type TerminalSnapshot = TerminalSnapshotShape<
  OperationError,
  CleanupFacts
>;
