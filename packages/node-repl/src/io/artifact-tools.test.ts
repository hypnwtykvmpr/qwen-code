import { describe, expect, it } from 'vitest';

import type { ArtifactReceipt, ArtifactView } from './types.js';
import type { OutputStore } from './output-contract.js';
import { artifactToolHandlers } from './artifact-tools.js';

const receipt: ArtifactReceipt = {
  receiptId: 'a'.repeat(32),
  artifactId: 'a'.repeat(32),
  hostId: 'host',
  installationId: 'installation',
  origin: {
    requestId: 'r1',
    owner: {
      hostId: 'host',
      brokerInstance: 'broker',
      sessionId: 'session',
      generation: 1,
    },
    workerIncarnation: null,
    streamNumber: 1,
    direction: 'out',
    kind: 'operation',
    operationId: 'op',
    name: 'stdout',
  },
  byteRange: { start: 0, end: 3 },
  state: 'complete',
  digest: null,
  mediaType: 'application/octet-stream',
  localPath: '/managed/data.bin',
  pinnedUntil: null,
  expiresAt: null,
  retentionDeadline: null,
  releasedAt: null,
};

function fakeStore(calls: string[]): OutputStore {
  const view: ArtifactView = {
    artifact: receipt,
    preview: {
      streams: [
        {
          name: 'stdout',
          cursor: 3,
          text: 'abc',
          encoding: 'utf8',
          truncated: false,
          disposition: 'complete',
          gaps: null,
          render: 'raw',
          renderedText: null,
          timingCoverage: {
            state: 'unavailable',
            reason: 'disabled',
            indexedThrough: null,
            retainedRecords: 0,
            retainedBytes: 0,
            residentBytes: 0,
          },
        },
      ],
      budget: { bytes: 3, estimatedTokens: 1 },
    },
  };
  return {
    prepare: () => {
      throw new Error('not used');
    },
    read: async () => {
      throw new Error('not used');
    },
    preview: async () => {
      throw new Error('not used');
    },
    artifact: async (id) => {
      calls.push(`artifact:${id}`);
      return { ok: true, value: view };
    },
    readArtifact: async (request) => {
      calls.push(`read:${request.receipt}:${request.cursor}`);
      return {
        ok: true,
        value: {
          data: 'abc',
          encoding: 'utf8',
          cursor: 3,
          gaps: {
            streamNumber: 1,
            direction: 'out',
            ranges: [],
            nextCursor: null,
            truncated: false,
            retainedRanges: 0,
          },
          truncated: false,
          render: 'raw',
          renderedText: null,
          timingCoverage: {
            state: 'unavailable',
            reason: 'disabled',
            indexedThrough: null,
            retainedRecords: 0,
            retainedBytes: 0,
            residentBytes: 0,
          },
          artifact: receipt,
        },
      };
    },
    listArtifacts: async (request) => {
      calls.push(`list:${request?.state ?? 'all'}`);
      return {
        ok: true,
        value: { artifacts: [receipt], nextCursor: null },
      };
    },
    exportArtifact: async (request) => {
      calls.push(`export:${request.destination}`);
      return {
        ok: true,
        value: {
          receiptId: receipt.receiptId,
          localPath: request.destination,
          bytes: 3,
          digest: null,
        },
      };
    },
    releaseArtifact: async (id) => {
      calls.push(`release:${id}`);
      return {
        ok: true,
        value: {
          receiptId: id,
          state: 'released',
          releasedAt: '2026-01-01T00:00:00.000Z',
        },
      };
    },
    expireArtifacts: async () => ({ ok: true, value: 0 }),
    expireCaptures: async () => ({ ok: true, value: 0 }),
    close: async () => ({ ok: true, value: { complete: true, pending: [] } }),
  } as OutputStore;
}

describe('artifact tools', () => {
  it('returns an artifact view through the shared envelope', async () => {
    const calls: string[] = [];
    const handlers = artifactToolHandlers(fakeStore(calls));
    const result = await handlers.io_artifact({ receipt: receipt.receiptId });
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.result.artifact.receiptId).toBe(receipt.receiptId);
      expect(result.response.session).toBeNull();
    }
    expect(calls).toEqual([`artifact:${receipt.receiptId}`]);
  });

  it('rejects a receipt that looks like a filesystem path', async () => {
    const calls: string[] = [];
    const handlers = artifactToolHandlers(fakeStore(calls));
    for (const value of ['../../etc/passwd', 'C:\\data\\x.bin', 'a/b', '']) {
      const result = await handlers.io_artifact({ receipt: value });
      expect(result.ok).toBe(false);
      if (!result.ok) {
        expect(result.error.code).toBe('ARGUMENT_INVALID');
      }
    }
    expect(calls).toHaveLength(0);
  });

  it('defaults the read cursor and forwards the decoder', async () => {
    const calls: string[] = [];
    const handlers = artifactToolHandlers(fakeStore(calls));
    const result = await handlers.io_artifact_read({
      receipt: receipt.receiptId,
      maxBytes: 8,
      decoder: 'utf-8',
    });
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.result.data).toBe('abc');
      expect(result.result.artifact.receiptId).toBe(receipt.receiptId);
    }
    expect(calls).toEqual([`read:${receipt.receiptId}:0`]);
  });

  it('refuses a non-positive read budget before touching the store', async () => {
    const calls: string[] = [];
    const handlers = artifactToolHandlers(fakeStore(calls));
    const result = await handlers.io_artifact_read({
      receipt: receipt.receiptId,
      maxBytes: 0,
      decoder: 'utf-8',
    });
    expect(result.ok).toBe(false);
    expect(calls).toHaveLength(0);
  });

  it('lists and releases through the same formatter path', async () => {
    const calls: string[] = [];
    const handlers = artifactToolHandlers(fakeStore(calls));
    const listed = await handlers.io_artifact_list({ state: 'complete' });
    expect(listed.ok).toBe(true);
    if (listed.ok) {
      expect(listed.result.artifacts).toHaveLength(1);
      expect(listed.result.nextCursor).toBeNull();
    }
    const released = await handlers.io_artifact_release({
      receipt: receipt.receiptId,
    });
    expect(released.ok).toBe(true);
    if (released.ok) {
      expect(released.result.state).toBe('released');
    }
    expect(calls).toEqual(['list:complete', `release:${receipt.receiptId}`]);
  });

  it('requires a destination for export', async () => {
    const calls: string[] = [];
    const handlers = artifactToolHandlers(fakeStore(calls));
    const result = await handlers.io_artifact_export({
      receipt: receipt.receiptId,
      destination: '',
    });
    expect(result.ok).toBe(false);
    expect(calls).toHaveLength(0);
  });
});
