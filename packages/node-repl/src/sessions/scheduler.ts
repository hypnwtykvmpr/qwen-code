/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

import type { ErrorCode, OperationError, TimingSample } from '../io/types.js';
import type {
  DiagnosticErrorFact,
  DiagnosticOwnerTag,
} from '../io/diagnostics.js';

/** Structurally compatible with DiagnosticCollector; observer errors never surface. */
const continuousNow = (): number => performance.now();

export interface SessionDiagnosticsObserver {
  timing(
    stage: TimingSample['stage'],
    durationMs: number,
    owner?: DiagnosticOwnerTag,
  ): void;
  error(fact: DiagnosticErrorFact): void;
}

export type OperationPhase = OperationError['phase'];

export function operationError(
  code: ErrorCode,
  phase: OperationPhase,
  message: string,
  extra: Omit<OperationError, 'code' | 'phase' | 'message' | 'retryable'> & {
    retryable?: boolean;
  } = {},
): OperationError {
  return {
    code,
    phase,
    message,
    retryable: extra.retryable ?? false,
    ...extra,
  };
}

/** Carries a structured failure through promise settlement. */
export class OperationFailure extends Error {
  readonly detail: OperationError;

  constructor(detail: OperationError) {
    super(detail.message);
    this.name = 'OperationFailure';
    this.detail = detail;
  }
}

export interface SchedulerLimits {
  /** Evaluations that may run at once; the contract fixes this at one. */
  readonly concurrent: number;
  readonly queued: number;
  readonly queueTimeoutMs: number;
}

export type WithdrawOutcome = 'withdrawn' | 'running' | 'unknown';

export interface SchedulerSnapshot {
  running: string | null;
  queued: Array<{ requestId: string; position: number }>;
}

export interface ScheduledExecution<T> {
  readonly promise: Promise<T>;
  /** Withdraws only if the body has not started. Never signals a running body. */
  cancel(): WithdrawOutcome;
}

interface QueueEntry {
  requestId: string;
  started: boolean;
  enqueuedAt: number;
  owner: DiagnosticOwnerTag | undefined;
  resolve: (value: unknown) => void;
  reject: (error: unknown) => void;
  timer: NodeJS.Timeout | undefined;
  run: () => Promise<unknown>;
}

/**
 * FIFO evaluation scheduler for one session.
 *
 * The scheduler holds no lock: callers serialize admission and lifecycle around
 * it and release their fence before awaiting the returned promise.
 */
export class SessionScheduler {
  private readonly queue: QueueEntry[] = [];
  private readonly pending = new Map<string, QueueEntry>();
  private running: string | null = null;

  constructor(
    private readonly limits: SchedulerLimits,
    private readonly now: () => number = continuousNow,
    private readonly diagnostics?: SessionDiagnosticsObserver,
  ) {}

  snapshot(): SchedulerSnapshot {
    return {
      running: this.running,
      queued: this.queue.map((entry, index) => ({
        requestId: entry.requestId,
        position: index + 1,
      })),
    };
  }

  position(requestId: string): number | null {
    const index = this.queue.findIndex(
      (entry) => entry.requestId === requestId,
    );
    return index === -1 ? null : index + 1;
  }

  /**
   * Queue one evaluation. Throws an operation failure when the queue is full,
   * before any execution state exists.
   */
  enqueue<T>(
    requestId: string,
    run: () => Promise<T>,
    queueTimeoutMs = this.limits.queueTimeoutMs,
    owner?: DiagnosticOwnerTag,
  ): ScheduledExecution<T> {
    if (this.pending.has(requestId)) {
      throw new OperationFailure(
        operationError(
          'REQUEST_CONFLICT',
          'queue',
          `request ${requestId} is already queued or running in this session`,
        ),
      );
    }
    if (this.queue.length >= this.limits.queued) {
      throw new OperationFailure(
        operationError(
          'CAPACITY_EXCEEDED',
          'queue',
          `the session queue holds ${this.queue.length} of ${this.limits.queued} permitted evaluations`,
          {
            retryable: true,
            dimension: 'js.queuedPerSession',
            retryAfterMs: Math.max(1, this.limits.queueTimeoutMs),
          },
        ),
      );
    }

    let resolve!: (value: unknown) => void;
    let reject!: (error: unknown) => void;
    const promise = new Promise<unknown>((settle, fail) => {
      resolve = settle as (value: unknown) => void;
      reject = fail;
    });
    const enqueuedAt = this.now();
    const entry: QueueEntry = {
      requestId,
      started: false,
      enqueuedAt,
      owner:
        owner === undefined
          ? undefined
          : { sessionId: owner.sessionId, generation: owner.generation },
      resolve: (value) => resolve(value),
      reject,
      timer: undefined,
      run: run as () => Promise<unknown>,
    };
    entry.timer = setTimeout(
      () => {
        if (entry.started) {
          return;
        }
        this.remove(entry);
        entry.reject(
          new OperationFailure(
            operationError(
              'QUEUE_TIMEOUT',
              'queue',
              `request ${requestId} waited ${queueTimeoutMs} ms without starting`,
              { retryable: true, requestId, dimension: 'js.queueTimeoutMs' },
            ),
          ),
        );
      },
      Math.max(1, queueTimeoutMs),
    );
    entry.timer.unref?.();
    this.queue.push(entry);
    this.pending.set(requestId, entry);
    this.pump();
    return {
      promise: promise as Promise<T>,
      cancel: () => this.cancel(requestId),
    };
  }

  cancel(requestId: string): WithdrawOutcome {
    const entry = this.pending.get(requestId);
    if (entry === undefined) {
      return 'unknown';
    }
    if (entry.started) {
      return 'running';
    }
    this.remove(entry);
    entry.reject(
      new OperationFailure(
        operationError(
          'SESSION_RESET',
          'queue',
          `request ${requestId} was withdrawn before it started`,
          { requestId },
        ),
      ),
    );
    return 'withdrawn';
  }

  /** Reject every queued evaluation; used by reset, close and expiry. */
  failQueued(error: Error): void {
    const entries = [...this.queue];
    for (const entry of entries) {
      this.remove(entry);
      entry.reject(error);
    }
  }

  private remove(entry: QueueEntry): void {
    const index = this.queue.indexOf(entry);
    if (index !== -1) {
      this.queue.splice(index, 1);
    }
    if (entry.timer !== undefined) {
      clearTimeout(entry.timer);
      entry.timer = undefined;
    }
    if (this.pending.get(entry.requestId) === entry) {
      this.pending.delete(entry.requestId);
    }
  }

  private pump(): void {
    if (this.running !== null || this.queue.length === 0) {
      return;
    }
    if (this.limits.concurrent < 1) {
      return;
    }
    const entry = this.queue.shift();
    if (entry === undefined) {
      return;
    }
    entry.started = true;
    if (entry.owner !== undefined && this.diagnostics !== undefined) {
      // Elapsed time must come from a continuous clock. A regressed or
      // non-finite sample is omitted; an actual immediate dispatch is a valid 0.
      const elapsed = this.now() - entry.enqueuedAt;
      if (Number.isFinite(elapsed) && elapsed >= 0) {
        try {
          this.diagnostics.timing('queue', elapsed, {
            sessionId: entry.owner.sessionId,
            generation: entry.owner.generation,
          });
        } catch {
          /* observation must never affect dispatch */
        }
      }
    }
    if (entry.timer !== undefined) {
      clearTimeout(entry.timer);
      entry.timer = undefined;
    }
    this.running = entry.requestId;
    void entry
      .run()
      .then(
        (value) => entry.resolve(value),
        (error) => entry.reject(error),
      )
      .finally(() => {
        if (this.pending.get(entry.requestId) === entry) {
          this.pending.delete(entry.requestId);
        }
        if (this.running === entry.requestId) {
          this.running = null;
        }
        this.pump();
      });
  }

  currentTime(): number {
    return this.now();
  }
}
