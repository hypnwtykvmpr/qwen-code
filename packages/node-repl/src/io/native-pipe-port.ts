import type { Frame } from './frame-codec.js';
import type { CleanupFacts } from './process-contract.js';
import type { Owner } from './types.js';
import type { OperationError } from './types.js';

/** Shared worker control/data port, supplied by NativeProcessBackend. */
export interface NativePipePort {
  readonly owner: Readonly<Owner>;
  now(): number;
  start(): Promise<void>;
  incarnation(): string | null;
  /** Adds v/epoch; rejects on timeout without asserting absence of a late effect. */
  request(
    payload: Record<string, unknown>,
    deadlineNativeMs: number,
  ): Promise<Record<string, unknown>>;
  /** Bounded one-way STATUS enqueue for OPEN/output acknowledgements. */
  sendControl(payload: Record<string, unknown>): void;
  /** Bounded synchronous enqueue; throws before acceptance when queue is full. */
  sendData(streamNumber: number, offset: number, bytes: Uint8Array): void;
  /** Includes process reservations and file endpoints, excludes this pipe adapter. */
  numberInUse(streamNumber: number): boolean;
  /** Refuses retirement while any other file, pipe or process owner remains. */
  retireWhenSoleOwner(
    endpointId: string,
    deadlineNativeMs: number,
  ): Promise<CleanupFacts>;
}

/** Routed by the shared connection after framing/epoch validation. */
export interface NativePipeEvents {
  readonly size: number;
  readonly opening: boolean;
  ownsEndpoint(endpointId: string): boolean;
  ownsNumber(streamNumber: number): boolean;
  onOpen(payload: Record<string, unknown>): void;
  onData(frame: Frame): void;
  onControl(frame: Frame): void;
  onStatus(payload: Record<string, unknown>): void;
  /** Loss wakes observers but is not cleanup proof. */
  workerFailed(reason: OperationError): void;
  /** Called only after exact native retirement is proved. */
  workerRetired(): void;
}
