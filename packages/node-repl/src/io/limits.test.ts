/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

import { describe, expect, it } from 'vitest';

import { createDefaultLimits } from './limits.js';

/**
 * The contract fixture for the `LimitSet` block. Each assertion reads the value
 * `createDefaultLimits` actually delivers, so a default cannot drift while the
 * contract snapshot still claims it.
 */
describe('default limits', () => {
  it('delivers the declared defaults for the limit block', () => {
    const limits = createDefaultLimits();

    expect(limits.bytes.dataChunk).toBe(65536);
    expect(limits.bytes.ioControlFrameMax).toBe(1048576);
    expect(limits.bytes.ioReadMaxBytes).toBe(262144);
    expect(limits.bytes.ioWriteMaxBytes).toBe(262144);
    expect(limits.bytes.kernelFrameMaxBytes).toBe(67108864);
    expect(limits.bytes.modelPreviewDefault).toBe(8192);
    expect(limits.bytes.modelPreviewTokenBudget).toBe(2000);
    expect(limits.bytes.queuedPerStream).toBe(4194304);
    expect(limits.bytes.rawChunkMax).toBe(262144);

    expect(limits.control.priorityFrameMax).toBe(4096);
    expect(limits.control.priorityReserveBytes).toBe(262144);
    expect(limits.control.queueMaxBytes).toBe(4194304);

    expect(limits.desktop.leaseDefaultMs).toBe(30000);
    expect(limits.desktop.renewAheadMaxMs).toBe(120000);

    expect(limits.drain.descendantWindowMs).toBe(5000);
    expect(limits.endpoints.closeDrainDefaultMs).toBe(5000);

    expect(limits.gaps.diskBytesPerSession).toBe(16777216);
    expect(limits.gaps.residentBytesPerSession).toBe(2097152);
    expect(limits.gaps.residentBytesPerStreamDirection).toBe(262144);

    expect(limits.js.concurrentPerSession).toBe(1);
    expect(limits.js.defaultTimeoutMs).toBe(30000);
    expect(limits.js.maxTimeoutMs).toBe(600000);
    expect(limits.js.queueTimeoutDefaultMs).toBe(30000);
    expect(limits.js.titleMaxChars).toBe(80);

    expect(limits.listeners.connectionsPerListener).toBe(16);
    expect(limits.managed.resultMaxBytes).toBe(1048576);

    expect(limits.operations.runWaitDefaultMs).toBe(200);
    expect(limits.operations.runWaitMaxMs).toBe(1000);
    expect(limits.operations.writeDeadlineDefaultMs).toBe(30000);

    expect(limits.processes.pipelineStages).toBe(16);
    expect(limits.processes.ptyPerSession).toBe(4);

    expect(limits.records.paginationMax).toBe(100);
    expect(limits.records.requestRetentionMs).toBe(86400000);

    expect(limits.sessions.warmPool).toBe(1);

    expect(limits.threads).toEqual({
      blockingPoolPerWorker: 16,
      maxWorkers: 4,
      perPty: 2,
      derivedGlobalBlockingMax: 64,
    });
    expect(limits.threads.blockingPoolPerWorker).toBe(16);
    expect(limits.threads.derivedGlobalBlockingMax).toBe(64);
    expect(limits.threads.perPty).toBe(2);

    expect(limits.timing.recordBytes).toBe(32);
    expect(limits.timing.residentBytesPerStream).toBe(8192);

    expect(limits.writes.bytesGlobal).toBe(8388608);
  });

  it('returns a fresh object each call', () => {
    const first = createDefaultLimits();
    const second = createDefaultLimits();

    expect(first).not.toBe(second);
    expect(first.bytes).not.toBe(second.bytes);
  });
});
