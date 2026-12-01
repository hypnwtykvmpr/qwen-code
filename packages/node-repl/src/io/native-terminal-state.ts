/** @license SPDX-License-Identifier: Apache-2.0 */

/**
 * Adapter-owned terminal replay state. It is pure: no I/O, clock read, frame
 * send or callback. The backend normalizes raw native errors/cleanup first and
 * passes only parser-validated snapshots here.
 */
import type { OperationError, ExactU64 } from './types.js';
import type {
  CleanupFacts,
  ProcessExitFact,
  ProducerEndFact,
} from './process-contract.js';
import type { TerminalSnapshot } from './terminal-contract.js';

export const TERMINAL_HISTORY_LIMIT = 8;

export interface TerminalLedgerContext {
  readonly input: number;
  readonly output: number;
  readonly inputSource: 'closed' | 'pipe' | 'file';
  readonly deadlineNativeMs: number;
}

export type TerminalEvent =
  | { readonly kind: 'deadline'; readonly atNativeMs: number }
  | { readonly kind: 'failure'; readonly error: OperationError }
  | { readonly kind: 'exit'; readonly fact: ProcessExitFact }
  | { readonly kind: 'end'; readonly fact: ProducerEndFact }
  | {
      readonly kind: 'input-progress';
      readonly acceptedBytes: ExactU64;
      readonly writtenBytes: ExactU64;
      readonly discardedBytes: ExactU64;
    };

export type TerminalAcceptance =
  | {
      readonly ok: true;
      readonly changed: boolean;
      readonly events: readonly TerminalEvent[];
    }
  | { readonly ok: false; readonly error: OperationError };

function record(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

/** Canonical equality for two parser-normalized values. */
export function sameTerminalValue(left: unknown, right: unknown): boolean {
  if (Object.is(left, right)) return true;
  if (Array.isArray(left) || Array.isArray(right)) {
    if (!Array.isArray(left) || !Array.isArray(right)) return false;
    if (left.length !== right.length) return false;
    for (let index = 0; index < left.length; index += 1)
      if (!sameTerminalValue(left[index], right[index])) return false;
    return true;
  }
  if (!record(left) || !record(right)) return false;
  const leftKeys = Object.keys(left).sort();
  const rightKeys = Object.keys(right).sort();
  if (leftKeys.length !== rightKeys.length) return false;
  for (let index = 0; index < leftKeys.length; index += 1) {
    const key = leftKeys[index] as string;
    if (key !== rightKeys[index]) return false;
    if (!sameTerminalValue(left[key], right[key])) return false;
  }
  return true;
}

function violation(message: string): { ok: false; error: OperationError } {
  return {
    ok: false,
    error: {
      code: 'PROTOCOL_VIOLATION',
      phase: 'running',
      message,
      retryable: false,
      certainty: 'proved',
    },
  };
}

function cleanupRegressed(previous: CleanupFacts, next: CleanupFacts): boolean {
  if (previous.complete && !next.complete) return true;
  if (previous.certainty === 'proved' && next.certainty !== 'proved')
    return true;
  return false;
}

export class TerminalLedger {
  readonly context: TerminalLedgerContext;
  private current: TerminalSnapshot | null = null;
  private readonly history = new Map<number, TerminalSnapshot>();
  private delivered = {
    deadline: false,
    failure: false,
    exit: false,
    end: false,
    accepted: 0,
    written: 0,
    discarded: 0,
  };

  constructor(context: TerminalLedgerContext) {
    this.context = { ...context };
  }

  snapshot(): TerminalSnapshot | null {
    return this.current === null ? null : structuredClone(this.current);
  }

  /** A specific live callback already delivered this fact. */
  markDeadlineDelivered(): void {
    this.delivered.deadline = true;
  }

  markFailureDelivered(): void {
    this.delivered.failure = true;
  }

  markExitDelivered(): void {
    this.delivered.exit = true;
  }

  markProgress(accepted: number, written: number, discarded: number): void {
    this.delivered = {
      ...this.delivered,
      accepted,
      written,
      discarded,
    };
  }

  /** Retained result for one exact resize command, if it completed. */
  geometryFor(requestId: string): TerminalSnapshot['geometry'] | null {
    return this.current?.geometry?.requestId === requestId
      ? { ...this.current.geometry }
      : null;
  }

  /**
   * Accept one parsed snapshot atomically. A newer revision must preserve every
   * immutable fact; an identical revision is idempotent; a known older exact
   * snapshot is replay; any other older revision introduces no new facts.
   */
  accept(snapshot: TerminalSnapshot): TerminalAcceptance {
    snapshot = structuredClone(snapshot);
    const previous = this.current;
    if (previous === null) {
      if (snapshot.revision < 1) return violation('terminal revision is zero');
      this.current = snapshot;
      this.history.set(snapshot.revision, snapshot);
      return {
        ok: true,
        changed: true,
        events: structuredClone(this.diff(null, snapshot)),
      };
    }
    if (snapshot.revision === previous.revision) {
      return sameTerminalValue(previous, snapshot)
        ? { ok: true, changed: false, events: [] }
        : violation('terminal snapshot changed at the same revision');
    }
    if (snapshot.revision < previous.revision) {
      const known = this.history.get(snapshot.revision);
      if (known !== undefined)
        return sameTerminalValue(known, snapshot)
          ? { ok: true, changed: false, events: [] }
          : violation('terminal snapshot changed at a retained revision');
      // A first-arriving older record is accepted only as a consistent
      // historical subset: retain its payload without rewinding current state.
      if (!this.historicalSubset(snapshot, previous))
        return violation(
          'an older terminal snapshot is not a consistent historical subset',
        );
      this.history.set(snapshot.revision, snapshot);
      while (this.history.size > TERMINAL_HISTORY_LIMIT) {
        const oldest = this.history.keys().next().value as number | undefined;
        if (oldest === undefined) break;
        this.history.delete(oldest);
      }
      return { ok: true, changed: false, events: [] };
    }
    const regression = this.regression(previous, snapshot);
    if (regression !== null) return { ok: false, error: regression };
    this.history.set(previous.revision, previous);
    this.current = snapshot;
    this.history.set(snapshot.revision, snapshot);
    while (this.history.size > TERMINAL_HISTORY_LIMIT) {
      const oldest = this.history.keys().next().value as number | undefined;
      if (oldest === undefined) break;
      this.history.delete(oldest);
    }
    return {
      ok: true,
      changed: true,
      events: structuredClone(this.diff(previous, snapshot)),
    };
  }

  private historicalSubset(
    older: TerminalSnapshot,
    current: TerminalSnapshot,
  ): boolean {
    return this.regression(older, current) === null;
  }

  private regression(
    previous: TerminalSnapshot,
    next: TerminalSnapshot,
  ): OperationError | null {
    const fail = (message: string): OperationError => ({
      code: 'PROTOCOL_VIOLATION',
      phase: 'running',
      message,
      retryable: false,
      certainty: 'proved',
    });
    if (next.launch.state !== previous.launch.state) {
      const allowed =
        (previous.launch.state === 'reserved' &&
          (next.launch.state === 'creating' ||
            next.launch.state === 'launched' ||
            next.launch.state === 'not-launched' ||
            next.launch.state === 'failed')) ||
        (previous.launch.state === 'creating' &&
          (next.launch.state === 'launched' ||
            next.launch.state === 'failed' ||
            next.launch.state === 'not-launched'));
      if (!allowed) return fail('terminal launch state regressed');
    }
    if (previous.launch.pid !== null && next.launch.pid !== previous.launch.pid)
      return fail('terminal launch PID changed');
    if (
      previous.launch.error !== null &&
      !sameTerminalValue(previous.launch.error, next.launch.error)
    )
      return fail('terminal launch error changed');
    if (
      previous.decision !== null &&
      !sameTerminalValue(previous.decision, next.decision)
    )
      return fail('terminal decision changed');
    if (previous.exit !== null && !sameTerminalValue(previous.exit, next.exit))
      return fail('terminal raw exit changed');
    if (
      previous.deadline !== null &&
      !sameTerminalValue(previous.deadline, next.deadline)
    )
      return fail('terminal deadline observation changed');
    if (
      previous.output.end !== null &&
      !sameTerminalValue(previous.output.end, next.output.end)
    )
      return fail('terminal output end changed');
    if (next.output.readOffset < previous.output.readOffset)
      return fail('terminal read offset regressed');
    if (next.output.acknowledgedOffset < previous.output.acknowledgedOffset)
      return fail('terminal acknowledged offset regressed');
    if (
      previous.failure !== null &&
      !sameTerminalValue(previous.failure, next.failure)
    )
      return fail('terminal failure changed');
    if (previous.console.creation !== next.console.creation) {
      const allowed =
        (previous.console.creation === 'not-started' &&
          (next.console.creation === 'pending' ||
            next.console.creation === 'created' ||
            next.console.creation === 'failed')) ||
        (previous.console.creation === 'pending' &&
          (next.console.creation === 'created' ||
            next.console.creation === 'failed'));
      if (!allowed) return fail('terminal console creation regressed');
    }
    if (previous.console.closeReturned && !next.console.closeReturned)
      return fail('terminal console close observation regressed');
    if (previous.console.closeRequested && !next.console.closeRequested)
      return fail('terminal console close request regressed');
    if (previous.geometry !== null && next.geometry === null)
      return fail('terminal applied geometry disappeared');
    if (
      previous.geometry !== null &&
      next.geometry !== null &&
      previous.geometry.requestId === next.geometry.requestId &&
      !sameTerminalValue(previous.geometry, next.geometry)
    )
      return fail('terminal geometry changed for a retained command');
    if (previous.input.fence !== null && next.input.fence === null)
      return fail('terminal input fence disappeared');
    for (const key of ['accepted', 'written', 'discarded'] as const)
      if (next.input.counters[key] < previous.input.counters[key])
        return fail('terminal input counters regressed');
    for (const direction of ['input', 'output'] as const) {
      const before = previous[direction].discarded;
      const after = next[direction].discarded;
      if (
        before !== null &&
        (after === null ||
          before.ranges.some(
            (range) =>
              !after.ranges.some((entry) => sameTerminalValue(range, entry)),
          ))
      )
        return fail('terminal discard evidence regressed');
    }
    if (
      (previous.interrupt === 'pending' &&
        next.interrupt === 'not-requested') ||
      ((previous.interrupt === 'written' ||
        previous.interrupt === 'not-issued') &&
        next.interrupt !== previous.interrupt)
    )
      return fail('terminal interrupt observation regressed');
    if (
      previous.input.fence !== null &&
      next.input.fence !== null &&
      previous.input.fence.finalOffset === next.input.fence.finalOffset &&
      previous.input.fence.fence === 'applied' &&
      next.input.fence.fence !== 'applied'
    )
      return fail('terminal applied input fence regressed');
    if (
      previous.input.fence !== null &&
      next.input.fence !== null &&
      previous.input.fence.finalOffset !== next.input.fence.finalOffset
    )
      return fail('terminal input fence changed its offset');
    if (previous.input.closed && !next.input.closed)
      return fail('terminal input closure regressed');
    if (previous.output.closed && !next.output.closed)
      return fail('terminal output closure regressed');
    for (const previousClose of previous.closes) {
      const nextClose = next.closes.find(
        (entry) => entry.requestId === previousClose.requestId,
      );
      if (nextClose === undefined)
        return fail('terminal close fact disappeared');
      if (
        previousClose.direction !== nextClose.direction ||
        previousClose.requestedFinalOffset !== nextClose.requestedFinalOffset ||
        previousClose.drainDeadlineNativeMs !==
          nextClose.drainDeadlineNativeMs ||
        (previousClose.finalOffset !== null &&
          previousClose.finalOffset !== nextClose.finalOffset) ||
        previousClose.closedDirections.some(
          (direction) => !nextClose.closedDirections.includes(direction),
        ) ||
        (previousClose.error !== null &&
          !sameTerminalValue(previousClose.error, nextClose.error))
      )
        return fail('terminal close fact changed');
    }
    if (cleanupRegressed(previous.cleanup, next.cleanup))
      return fail('terminal cleanup regressed');
    return null;
  }

  private diff(
    previous: TerminalSnapshot | null,
    next: TerminalSnapshot,
  ): TerminalEvent[] {
    const events: TerminalEvent[] = [];
    if (next.deadline !== null && !this.delivered.deadline) {
      this.delivered.deadline = true;
      events.push({ kind: 'deadline', atNativeMs: next.deadline.atNativeMs });
    }
    if (
      next.failure !== null &&
      next.decision !== null &&
      !this.delivered.failure
    ) {
      this.delivered.failure = true;
      events.push({ kind: 'failure', error: next.failure });
    }
    if (next.exit !== null && next.decision !== null && !this.delivered.exit) {
      this.delivered.exit = true;
      events.push({ kind: 'exit', fact: next.exit });
    }
    if (
      next.output.end !== null &&
      !this.delivered.end &&
      (previous === null || previous.output.end === null)
    ) {
      this.delivered.end = true;
      events.push({ kind: 'end', fact: next.output.end });
    }
    const counters = next.input.counters;
    if (
      counters.accepted !== this.delivered.accepted ||
      counters.written !== this.delivered.written ||
      counters.discarded !== this.delivered.discarded
    ) {
      this.delivered = {
        ...this.delivered,
        accepted: counters.accepted,
        written: counters.written,
        discarded: counters.discarded,
      };
      events.push({
        kind: 'input-progress',
        acceptedBytes: counters.accepted,
        writtenBytes: counters.written,
        discardedBytes: counters.discarded,
      });
    }
    return events;
  }
}
