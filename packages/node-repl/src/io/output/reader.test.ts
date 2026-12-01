/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

import { describe, expect, it, vi } from 'vitest';

import { createDefaultLimits } from '../limits.js';
import type { StreamRef } from '../types.js';
import { previewPage, readPage, type ReadSource } from './reader.js';

const owner = {
  hostId: 'host',
  brokerInstance: 'broker',
  sessionId: 'session',
  generation: 1,
};

function streamRef(direction: 'in' | 'out'): StreamRef {
  return {
    owner,
    workerIncarnation: 'worker',
    operationId: 'operation',
    endpointId: null,
    streamNumber: 1,
    kind: direction === 'out' ? 'process-stdout' : 'process-stdin',
    direction,
    media: 'bytes',
    halfClose: 'unsupported',
    finalOffset: null,
  };
}

function source(bytes: Uint8Array): ReadSource {
  return {
    retainedEnd: bytes.length,
    complete: true,
    retained: true,
    media: 'bytes',
    stream: streamRef('out'),
    readBytes: async (start, length) =>
      bytes.subarray(start, Math.min(bytes.length, start + length)),
    gapRanges: () => [],
    timingWindow: async () => null,
    timingCoverage: () => ({
      state: 'unavailable' as const,
      reason: null,
      indexedThrough: null,
      retainedRecords: 0,
      retainedBytes: 0,
      residentBytes: 0,
    }),
    timingRefusal: () => null,
  };
}

describe('raw paging cursors', () => {
  it('I45 measures actual render attempts after held byte and timing reads', async () => {
    const samples: number[] = [];
    let releaseBytes!: () => void;
    let releaseTiming!: () => void;
    let timingEntered!: () => void;
    const bytesGate = new Promise<void>((resolve) => {
      releaseBytes = resolve;
    });
    const timingGate = new Promise<void>((resolve) => {
      releaseTiming = resolve;
    });
    const entered = new Promise<void>((resolve) => {
      timingEntered = resolve;
    });
    const input = {
      ...source(Buffer.from('line\n')),
      readBytes: async () => {
        await bytesGate;
        return Buffer.from('line\n');
      },
      timingWindow: async () => {
        timingEntered();
        await timingGate;
        return null;
      },
      onRendering: (duration: number) => {
        samples.push(duration);
        throw new Error('observer');
      },
    };
    const now = vi.spyOn(performance, 'now');
    try {
      const pending = readPage(
        input,
        { cursor: 0, maxBytes: 100, decoder: 'utf-8', render: 'lines' },
        createDefaultLimits(),
      );
      expect(samples).toEqual([]);
      releaseBytes();
      await entered;
      expect(samples).toEqual([]);
      now.mockReturnValueOnce(100).mockReturnValueOnce(103);
      releaseTiming();
      expect(await pending).toMatchObject({ ok: true, value: { cursor: 5 } });
      expect(samples).toEqual([3]);
      now.mockRestore();
      const empty = { ...input, retainedEnd: 0 };
      await previewPage(
        empty,
        {
          name: 'stdout',
          disposition: 'complete',
          cursor: 0,
          maxBytes: 100,
          maxTokens: 100,
          render: 'raw',
        },
        createDefaultLimits(),
      );
      expect(samples).toEqual([3]);
      await previewPage(
        { ...input, timingWindow: async () => null },
        {
          name: 'stdout',
          disposition: 'complete',
          cursor: 0,
          maxBytes: 100,
          maxTokens: 100,
          render: 'raw',
        },
        createDefaultLimits(),
      );
      expect(samples).toHaveLength(2);
    } finally {
      releaseBytes();
      releaseTiming();
      now.mockRestore();
    }
  });
  it('advances a base64 read by represented source bytes', async () => {
    const bytes = Buffer.alloc(1_000, 0x61);
    const limits = createDefaultLimits();
    let cursor = 0;
    const decoded: Buffer[] = [];
    while (cursor < bytes.length) {
      const outcome = await readPage(
        source(bytes),
        { cursor, maxBytes: 64, decoder: 'bytes', render: 'raw' },
        limits,
      );
      expect(outcome.ok).toBe(true);
      if (!outcome.ok) return;
      expect(outcome.value.data.length % 4).toBe(0);
      const pageBytes = Buffer.from(outcome.value.data, 'base64');
      decoded.push(pageBytes);
      expect(outcome.value.cursor).toBe(cursor + pageBytes.length);
      cursor = outcome.value.cursor;
    }
    expect(Buffer.concat(decoded)).toEqual(bytes);
  });

  it('advances a UTF-8 read by source bytes across multibyte characters', async () => {
    const text = '😀aé😀b'.repeat(20);
    const bytes = Buffer.from(text, 'utf8');
    const limits = createDefaultLimits();
    let cursor = 0;
    let textOut = '';
    while (cursor < bytes.length) {
      const outcome = await readPage(
        source(bytes),
        { cursor, maxBytes: 8, decoder: 'utf-8-lossy', render: 'raw' },
        limits,
      );
      expect(outcome.ok).toBe(true);
      if (!outcome.ok) return;
      textOut += outcome.value.data;
      const consumed = outcome.value.cursor - cursor;
      expect(consumed).toBeGreaterThan(0);
      expect(consumed).toBe(Buffer.byteLength(outcome.value.data, 'utf8'));
      cursor = outcome.value.cursor;
    }
    expect(textOut).toBe(text);
  });
});

describe('OUTPUT-STORE-FIX live end and page budget (D6, D13)', () => {
  const live = (bytes: Uint8Array): ReadSource => ({
    ...source(bytes),
    complete: false,
  });
  const lossyOrStrict = ['utf-8', 'utf-8-lossy'] as const;

  it('D6 stops at the last complete code point at a live retained end', async () => {
    const bytes = new Uint8Array([...Buffer.from('ready\na'), 0xc3]);
    for (const decoder of lossyOrStrict) {
      const outcome = await readPage(
        live(bytes),
        { cursor: 0, maxBytes: 100, decoder },
        createDefaultLimits(),
      );
      expect(outcome).toMatchObject({
        ok: true,
        value: { data: 'ready\na', cursor: 7, truncated: false },
      });
    }
    // Only an incomplete sequence is available: an empty page that waits,
    // not a gap error and not an invented marker.
    for (const decoder of lossyOrStrict) {
      const outcome = await readPage(
        live(bytes),
        { cursor: 7, maxBytes: 100, decoder },
        createDefaultLimits(),
      );
      expect(outcome).toMatchObject({
        ok: true,
        value: { data: '', cursor: 7, truncated: false },
      });
    }
    // The same bytes at the end of a complete stream are a final fragment.
    const finished = await readPage(
      source(bytes),
      { cursor: 0, maxBytes: 100, decoder: 'utf-8-lossy' },
      createDefaultLimits(),
    );
    expect(finished).toMatchObject({
      ok: true,
      value: { data: 'ready\na�', cursor: 8 },
    });
  });

  it('D6 a live preview and a live lines read keep a trailing sequence and CR pending', async () => {
    const bytes = new Uint8Array([...Buffer.from('ab\r')]);
    const lines = await readPage(
      live(bytes),
      { cursor: 0, maxBytes: 100, decoder: 'utf-8', render: 'lines' },
      createDefaultLimits(),
    );
    expect(lines).toMatchObject({
      ok: true,
      value: { renderedText: 'ab', cursor: 2 },
    });
    const preview = await previewPage(
      live(new Uint8Array([...Buffer.from('x'), 0xe2, 0x82])),
      {
        name: 'stdout',
        disposition: 'partial',
        cursor: 0,
        maxBytes: 100,
        maxTokens: 100,
        render: 'raw',
      },
      createDefaultLimits(),
    );
    expect(preview).toMatchObject({ entry: { text: 'x', cursor: 1 } });
  });

  it('D13 a lines page never exceeds maxBytes when a CRLF straddles the page end', async () => {
    const text = 'abcdef\r\nxyz\r\n';
    const bytes = Buffer.from(text);
    const limits = createDefaultLimits();
    const first = await readPage(
      source(bytes),
      { cursor: 0, maxBytes: 7, decoder: 'utf-8', render: 'lines' },
      limits,
    );
    expect(first).toMatchObject({
      ok: true,
      value: { renderedText: 'abcdef', cursor: 6 },
    });
    let cursor = 0;
    let rendered = '';
    while (cursor < bytes.length) {
      const page = await readPage(
        source(bytes),
        { cursor, maxBytes: 7, decoder: 'utf-8', render: 'lines' },
        limits,
      );
      expect(page.ok).toBe(true);
      if (!page.ok) return;
      expect(page.value.cursor - cursor).toBeGreaterThan(0);
      expect(page.value.cursor - cursor).toBeLessThanOrEqual(7);
      rendered += page.value.renderedText;
      cursor = page.value.cursor;
    }
    expect(rendered).toBe(text);
  });
});
