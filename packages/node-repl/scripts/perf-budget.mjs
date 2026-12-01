/**
 * Shared benchmark statistics for the PERF acceptance cases and the
 * scripts/bench-io.mjs producer.
 *
 * Each block is summarized on its own: samples are never pooled across blocks,
 * and the budget comparison uses nearest-rank p95 with the clause rule
 * candidate <= legacy + max(5 ms, 10% of legacy p95).
 */

/** Nearest-rank p95 of one sample block; an empty block has no p95. */
export function nearestRankP95(samples) {
  if (!Array.isArray(samples) || samples.length === 0) return null;
  for (const value of samples) {
    if (typeof value !== 'number' || !Number.isFinite(value) || value < 0)
      throw new Error('p95 samples must be finite non-negative numbers');
  }
  const ordered = [...samples].sort((left, right) => left - right);
  const rank = Math.ceil(0.95 * ordered.length);
  return ordered[rank - 1];
}

/** The fixed allowance: max(5 ms, 10% of the legacy p95). */
export function budgetAllowance(legacyP95) {
  if (typeof legacyP95 !== 'number' || !Number.isFinite(legacyP95))
    throw new Error('legacy p95 must be a finite number');
  return Math.max(5, legacyP95 * 0.1);
}

/** Candidate p95 is no worse than legacy p95 plus the fixed allowance. */
export function withinBudget(legacyP95, candidateP95) {
  if (typeof candidateP95 !== 'number' || !Number.isFinite(candidateP95))
    throw new Error('candidate p95 must be a finite number');
  return candidateP95 <= legacyP95 + budgetAllowance(legacyP95);
}

/**
 * Per-block p95 in input order. Blocks are summarized independently so a slow
 * block never borrows a fast block's samples.
 */
export function blockP95s(blocks) {
  if (!Array.isArray(blocks) || blocks.length === 0)
    throw new Error('at least one block is required');
  return blocks.map((block) => nearestRankP95(block));
}

/** Tool calls counted for one workflow sample: start, wait and read calls. */
export function toolCallCount(calls) {
  if (!Array.isArray(calls))
    throw new Error('tool calls must be an array of call names');
  return calls.filter((name) => ['io_run', 'io_wait', 'io_read'].includes(name))
    .length;
}

/** Fixed workflow events, in the order every client workflow records them. */
export const WORKFLOW_EVENTS = Object.freeze([
  'start',
  'useful-output',
  'completion',
]);
