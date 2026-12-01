import type { LimitSet } from './types.js';

/** Fresh per-installation defaults; callers report the effective configured values. */
export function createDefaultLimits(): LimitSet {
  return {
    protocolVersion: '1.0',
    sessions: {
      maxAdmitted: 4,
      warmPool: 1,
    },
    js: {
      concurrentPerSession: 1,
      queuedPerSession: 8,
      defaultTimeoutMs: 30000,
      maxTimeoutMs: 600000,
      queueTimeoutDefaultMs: 30000,
      titleMaxChars: 80,
      sourceMaxChars: 4194304,
    },
    operations: {
      activePerSession: 4,
      activeGlobal: 16,
      deadlineDefaultMs: 600000,
      writeDeadlineDefaultMs: 30000,
      runWaitDefaultMs: 200,
      runWaitMaxMs: 1000,
    },
    processes: {
      perSession: 64,
      global: 128,
      pipelineStages: 16,
      ptyPerSession: 4,
      ptyGlobal: 16,
    },
    streams: {
      perSession: 128,
      global: 512,
    },
    listeners: {
      perSession: 4,
      global: 16,
      connectionsPerListener: 16,
    },
    bytes: {
      dataChunk: 65536,
      dataFrameMax: 262144,
      ioControlFrameMax: 1048576,
      kernelFrameMaxBytes: 67108864,
      rawChunkMax: 262144,
      ioWriteMaxBytes: 262144,
      queuedPerStream: 4194304,
      queuedPerSession: 33554432,
      queuedGlobal: 134217728,
      previewPerStream: 262144,
      ioReadMaxBytes: 262144,
      modelPreviewDefault: 8192,
      modelPreviewTokenBudget: 2000,
    },
    managed: {
      resultMaxBytes: 1048576,
    },
    gaps: {
      pageMax: 256,
      rangesPerStreamDirection: 65536,
      terminalReservePerStreamDirection: 1024,
      diskBytesPerStreamDirection: 8388608,
      diskBytesPerSession: 16777216,
      diskBytesGlobal: 67108864,
      residentBytesPerStreamDirection: 262144,
      residentBytesPerSession: 2097152,
      residentBytesGlobal: 8388608,
    },
    writes: {
      writeIdMaxBytes: 128,
      retainedPerDirection: 1024,
      bytesPerDirection: 262144,
      bytesPerSession: 2097152,
      bytesGlobal: 8388608,
    },
    timing: {
      recordBytes: 32,
      bytesPerStream: 131072,
      bytesPerOperation: 524288,
      bytesPerSession: 2097152,
      bytesPerInstallation: 8388608,
      residentBytesPerStream: 8192,
      residentBytesGlobal: 1048576,
    },
    control: {
      queueMaxBytes: 4194304,
      priorityReserveBytes: 262144,
      priorityFrameMax: 4096,
    },
    endpoints: {
      closeDrainDefaultMs: 5000,
    },
    threads: {
      blockingPoolPerWorker: 16,
      maxWorkers: 4,
      perPty: 2,
      derivedGlobalBlockingMax: 64,
    },
    records: {
      completedRetentionMs: 86400000,
      requestRetentionMs: 86400000,
      maxRecords: 100000,
      paginationMax: 100,
    },
    artifacts: {
      retentionMs: 86400000,
      readPinMs: 300000,
      perOperationBytes: 2147483648,
      perInstallationBytes: 10737418240,
    },
    desktop: {
      leaseDefaultMs: 30000,
      renewAheadMaxMs: 120000,
    },
    cancellation: {
      gracefulMs: 2000,
      cleanupObjectiveMs: 5000,
    },
    drain: {
      descendantWindowMs: 5000,
      maxRecords: 16,
    },
  };
}
