/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Independent clock-bracket validation of response metadata (TIME-01.4).
 *
 * Emission is bracketed by two samples of an independent system clock: a wall
 * reading in UTC milliseconds and a monotonic reading. The response passes
 * when its `serverTime` is at most `MAX_AHEAD_MS` ahead of the bracket's first
 * wall sample, which is the earliest instant the broker could have emitted it.
 * The comparison is between UTC instants only; `utcOffsetMinutes` is never
 * read, so the local offset cannot be applied twice.
 *
 * If the wall clock moved by a different amount than the monotonic clock
 * across the bracket, the wall clock stepped during the measurement. That
 * attempt is classified and the measurement is repeated instead of reporting
 * correct metadata as wrong.
 */

export const MAX_AHEAD_MS = 120_000;
/** Wall/monotonic disagreement across one bracket that counts as a step. */
export const STEP_TOLERANCE_MS = 1_000;
const MAX_ATTEMPTS = 3;

/**
 * The independent sampler. The default reads the real wall clock through the
 * original `Date.now` captured at module load, so a test that fakes the
 * broker's `Date` cannot move it, and `performance.now` for monotonic time.
 */
export interface IndependentClock {
  wall(): number;
  mono(): number;
}

const originalDateNow = Date.now.bind(Date);
const originalPerformanceNow = performance.now.bind(performance);

export const systemClock: IndependentClock = {
  wall: () => originalDateNow(),
  mono: () => originalPerformanceNow(),
};

export interface BracketSample {
  readonly wall: number;
  readonly mono: number;
}

export type Classification =
  | 'measured'
  | 'clock-step-forward'
  | 'clock-step-backward';

export interface BracketAttempt {
  readonly before: BracketSample;
  readonly after: BracketSample;
  readonly serverTime: string;
  readonly classification: Classification;
  /** `serverTime` minus the first wall sample, in UTC milliseconds. */
  readonly aheadMs: number;
  /** Only a `measured` attempt carries a verdict. */
  readonly verdict: 'pass' | 'fail' | null;
}

export interface BracketRecord {
  readonly attempts: readonly BracketAttempt[];
  readonly verdict: 'pass' | 'fail' | 'unmeasured';
}

const RFC3339_UTC = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,9})?Z$/;

/** Pure verdict over one UTC instant and one independent wall sample. */
export function aheadVerdict(serverTime: string, independentWall: number) {
  if (!RFC3339_UTC.test(serverTime))
    throw new Error(`serverTime is not RFC3339 UTC: ${serverTime}`);
  const aheadMs = Date.parse(serverTime) - independentWall;
  return { aheadMs, pass: aheadMs <= MAX_AHEAD_MS };
}

function sample(clock: IndependentClock): BracketSample {
  return { wall: clock.wall(), mono: clock.mono() };
}

/** Bracket one emission per attempt and repeat after a detected clock step. */
export async function measureBracket(
  emit: (attempt: number, before: BracketSample) => Promise<string>,
  clock: IndependentClock = systemClock,
): Promise<BracketRecord> {
  const attempts: BracketAttempt[] = [];
  for (let attempt = 0; attempt < MAX_ATTEMPTS; attempt += 1) {
    const before = sample(clock);
    const serverTime = await emit(attempt, before);
    const after = sample(clock);
    const drift = after.wall - before.wall - (after.mono - before.mono);
    const { aheadMs, pass } = aheadVerdict(serverTime, before.wall);
    const classification: Classification =
      drift > STEP_TOLERANCE_MS
        ? 'clock-step-forward'
        : drift < -STEP_TOLERANCE_MS
          ? 'clock-step-backward'
          : 'measured';
    const verdict =
      classification === 'measured' ? (pass ? 'pass' : 'fail') : null;
    attempts.push({
      before,
      after,
      serverTime,
      classification,
      aheadMs,
      verdict,
    });
    if (verdict !== null) return { attempts, verdict };
  }
  return { attempts, verdict: 'unmeasured' };
}
