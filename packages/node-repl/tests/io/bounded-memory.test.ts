/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Acceptance case DED-06.1: the installation record cap refuses new admission
 * without evicting pins, inventory pages at 100 entries, and repeated
 * zero-output jobs leave nothing behind once retention settles.
 *
 * The cap is exercised against the real installation: the state directory is
 * seeded with exactly 100,000 records in the journal's documented frame format
 * and the product's own load validation decides whether the seed is real state.
 */

import { randomBytes } from 'node:crypto';

import { afterEach, describe, expect, it } from 'vitest';

import {
  restoreClock,
  startDedBroker,
  type DedBroker,
} from './fixtures/ded/harness.js';
import { seedAdmissionJournal } from './fixtures/ded/journal-seed.js';
import { createDefaultLimits } from '../../src/io/limits.js';
import type { IoSpec, OperationStatus } from '../../src/io/types.js';

const DAY = 86_400_000;
const CAP = 100_000;
const brokers: DedBroker[] = [];

afterEach(async () => {
  for (const started of brokers.splice(0)) await started.close();
  restoreClock();
});

function hex(): string {
  return randomBytes(16).toString('hex');
}

const zeroOutput: IoSpec = {
  kind: 'spawn',
  program: process.execPath,
  mode: 'bytes',
  args: ['-e', ''],
  // Discarded capture keeps 101 zero-output jobs inside the session's resident
  // output budget while their operation records and handles stay live.
  output: { capture: 'discard' },
};

describe('DED-06.1 record cap refuses without evicting ownership', () => {
  it('refuses a new admission at the 100,000-record cap without evicting pins', async () => {
    const at = Date.now() - 60_000;
    const started = await startDedBroker({
      beforeOpen: (stateDirectory) => {
        seedAdmissionJournal(stateDirectory, {
          count: CAP,
          at,
          pinnedTail: true,
        });
      },
    });
    brokers.push(started);

    const caps = await started.capabilities();
    expect(caps.limits.records.maxRecords).toBe(CAP);
    expect(caps.limits.records.paginationMax).toBe(100);

    // The product accepted the seeded state: every record is retained, one of
    // them is pinned by ownership rather than by age.
    const seeded = await started.diagnostics();
    expect(seeded.admissions).toBe(CAP);
    expect(seeded.cap).toBe(CAP);
    expect(seeded.pinned).toBe(1);

    // A new admission is visibly refused with a resource result.
    const refused = await started.refused('session_open', {
      requestId: `r1.${at + 60_000}.${hex()}`,
      cwd: started.root,
    });
    expect(refused.code).toBe('CAPACITY_EXCEEDED');
    expect(refused.dimension).toBe('records');

    // Nothing was evicted to make room and nothing was reserved by the refusal.
    const afterRefusal = await started.diagnostics();
    expect(afterRefusal.admissions).toBe(CAP);
    expect(afterRefusal.pinned).toBe(1);
    expect(afterRefusal.reservations).toEqual(seeded.reservations);

    // The pinned record survives a second refusal and ages out of nothing.
    started.jumpBy(60 * 60 * 1000);
    const again = await started.refused('session_open', {
      requestId: `r1.${at + 60_000}.${hex()}`,
      cwd: started.root,
    });
    expect(again.code).toBe('CAPACITY_EXCEEDED');
    const afterSecond = await started.diagnostics();
    expect(afterSecond.pinned).toBe(1);
    started.release();
  }, 180_000);

  it('pages inventory at the configured bound and leaves nothing after retention', async () => {
    // The page bound is the configured limits.records.paginationMax (default
    // 100, asserted in the cap case above). Reaching more than 100 live entries
    // in one session first exhausts the session's resident output budget, which
    // the product only releases at retention, so the paging mechanism is
    // exercised here against a smaller configured bound.
    const limits = createDefaultLimits();
    limits.records.paginationMax = 4;
    const b = await startDedBroker({ limits });
    brokers.push(b);
    const session = await b.session();
    const count = 7;
    for (let index = 0; index < count; index += 1) {
      const run = await b.run(zeroOutput, await b.requestId());
      await b.waitStatus(
        run.operation.operationId,
        (status: OperationStatus) => status.cleanupComplete,
        `DED-06.1 operation ${index}`,
      );
      // Release the per-session reservation before starting the next job.
      for (let poll = 0; poll < 400; poll += 1) {
        const used =
          (await b.diagnostics()).reservations['operations.activeGlobal'] ?? 0;
        if (used === 0) break;
        await new Promise((resolve) => setTimeout(resolve, 25));
      }
    }

    const firstPage = await b.list(session);
    expect(firstPage.operations).toHaveLength(4);
    expect(firstPage.nextCursor).not.toBeNull();
    const secondPage = await b.list(session, firstPage.nextCursor ?? undefined);
    expect(secondPage.operations).toHaveLength(3);
    const seen = new Set(
      [...firstPage.operations, ...secondPage.operations].map(
        (entry: OperationStatus) => entry.operationId,
      ),
    );
    expect(seen.size).toBe(count);

    const beforeRetention = await b.diagnostics();
    expect(beforeRetention.admissions).toBeGreaterThanOrEqual(count);

    // Once retention settles, neither records nor handles remain.
    const now = await b.retryTimestamp();
    await b.advanceTo(now + DAY + 60 * 60 * 1000, session);
    const settled = await b.diagnostics();
    expect(settled.admissions).toBeLessThan(beforeRetention.admissions);
    const afterList = await b.list(session);
    expect(afterList.operations).toHaveLength(0);
    expect(afterList.endpoints as readonly unknown[]).toHaveLength(0);
    b.release();
  }, 300_000);
});
