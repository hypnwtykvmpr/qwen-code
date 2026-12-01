import type { EndpointBinding, FileReadOutcome } from './endpoint-contract.js';
import type {
  CleanupFacts,
  NativeClockCapability,
  ReadableBounds,
  WriteOutcome,
} from './process-contract.js';
import type {
  ByteCounters,
  ConsumerMode,
  ExactU64,
  FileEndpoint,
  ListenerRef,
  Owner,
  RequestId,
  StreamDirection,
} from './types.js';

/**
 * Host-internal transport seam. Admission and user-request replay stay in the
 * registry. A one-way endpoint is the tagged fifo form (api.md:422): its
 * direction is intrinsic, so it is never presented as a duplex endpoint.
 */
export type DuplexEndpoint = Exclude<FileEndpoint, { kind: 'fifo' }>;
export type OneWayEndpoint = Extract<FileEndpoint, { kind: 'fifo' }>;
/** Any endpoint the transport may open: duplex or one-way. */
export type OpenableEndpoint = DuplexEndpoint | OneWayEndpoint;
/** What a resolved endpoint may be: the local tag never leaves the worker. */
export type ResolvedPipeEndpoint = Exclude<FileEndpoint, { kind: 'local' }>;

export interface PipeIoWindow {
  /** Same continuous native clock as the owning worker; never an ISO timestamp. */
  readonly deadlineNativeMs: number;
  readonly signal: AbortSignal;
}

export interface PipeOpenInput extends PipeIoWindow {
  readonly owner: Owner;
  readonly requestId: RequestId;
  readonly endpointId: string;
  /** Relative paths were resolved against captured cwd before transport dispatch. */
  readonly endpoint: OpenableEndpoint;
  readonly consumerMode: ConsumerMode;
}

export interface PipeAcceptInput extends PipeIoWindow {
  readonly owner: Owner;
  /** Distinct durable request/endpoint for this connection, not the listener's. */
  readonly requestId: RequestId;
  readonly endpointId: string;
  readonly listenerId: string;
  readonly consumerMode: ConsumerMode;
}

export interface PipeCloseObservation extends CleanupFacts {
  /** Directions whose local fence is applied, not proof of native peer EOF. */
  readonly closedDirections: readonly StreamDirection[];
  readonly disposition: 'drained' | 'discarded';
  readonly discarded: ReadonlyArray<{
    readonly direction: StreamDirection;
    readonly start: ExactU64;
    readonly end: ExactU64;
  }>;
}

export interface PipeConnectionHandle extends EndpointBinding {
  readonly endpointId: string;
  readonly listenerId: string | null;
  readonly peer: string | null;
  readonly halfClose: 'unsupported';
  /** Actual reserved transport buffers/copies, not zero because capture is separate. */
  readonly outputBounds: ReadableBounds;
  /** Endpoint-lifetime facts, including late proved I/O after observer timeout. */
  counters(direction: StreamDirection): ByteCounters;
  /** Read-delivery cursor or accepted input frontier, not a guessed OS offset. */
  offset(direction: StreamDirection): ExactU64;
  read(
    input: PipeIoWindow & {
      readonly cursor: ExactU64;
      readonly maxBytes: number;
    },
  ): Promise<FileReadOutcome>;
  write(
    input: PipeIoWindow & {
      readonly offset: ExactU64;
      readonly bytes: Uint8Array;
    },
  ): Promise<WriteOutcome>;
  /** No closing side effect; retain late reads under their original cursor. */
  settleIo(input: {
    readonly direction: StreamDirection;
    readonly deadlineNativeMs: number;
  }): Promise<CleanupFacts>;
  /**
   * Signalless, idempotent cleanup. A direction is a managed fence, not native
   * shutdown. Omission closes both; release the binding only after full proof.
   */
  close(input: {
    readonly direction?: StreamDirection;
    readonly deadlineNativeMs: number;
  }): Promise<PipeCloseObservation>;
}

/** The listener identity a transport owns, derived from the single `ListenerRef`. */
export type ListenerIdentity = Pick<
  ListenerRef,
  'endpointId' | 'listenerId' | 'workerIncarnation'
>;

export interface PipeListenerHandle {
  readonly endpointId: ListenerIdentity['endpointId'];
  readonly listenerId: ListenerIdentity['listenerId'];
  readonly workerIncarnation: ListenerIdentity['workerIncarnation'];
  readonly resolved: ResolvedPipeEndpoint;
  readonly consumerMode: ConsumerMode;
  readonly maxConnections: number;
  /** Stops pool/pending accepts only. Delivered connections have independent owners. */
  close(input: { readonly deadlineNativeMs: number }): Promise<CleanupFacts>;
}

export interface PipeTransportBackend {
  capabilities(): {
    readonly listen: boolean;
    readonly connect: boolean;
    readonly halfClose: false;
    readonly bytePath: 'native' | 'node-reference';
    /**
     * True only when the adopted worker's HELLO declares its one-way pipe
     * adapter. Absent means no declaration was accepted, never that the form
     * is served: a feature is never reported because a library or a manifest
     * exists (api.md:205), and a capability tracks what the hello advertises
     * (api.md:1950).
     */
    readonly oneWay?: boolean;
    /**
     * True only when an adopted HELLO was read and it did not declare the
     * one-way adapter. The manifest provisions the adapter; only this fact
     * narrows it. Absent means no adopted hello yet, which is not a denial.
     */
    readonly oneWayNarrowed?: boolean;
    readonly detail: string | null;
  };
  clock(): { readonly capability: NativeClockCapability; nowMs(): number };
  /**
   * A duplex request yields a listener. A one-way endpoint (the tagged fifo
   * form) yields exactly one connection handle instead:  creates the
   * endpoint first (a FIFO is created, a Windows pipe name is owned) and
   *  only attaches to an existing one.
   */
  listen(
    input: PipeOpenInput & {
      readonly listenerId: string;
      readonly maxConnections: number;
    },
  ): Promise<PipeListenerHandle | PipeConnectionHandle>;
  accept(input: PipeAcceptInput): Promise<PipeConnectionHandle>;
  connect(input: PipeOpenInput): Promise<PipeConnectionHandle>;
  /**
   * An open rejection/timeout is not absence proof. Retain the exact provisional
   * owner until its late effect is closed or exact worker retirement is proved.
   * Never use an already-revoked signal to veto returning owned resources.
   */
  cleanupOpen(input: {
    readonly owner: Owner;
    readonly requestId: RequestId;
    readonly endpointId: string;
    readonly deadlineNativeMs: number;
  }): Promise<CleanupFacts>;
}
