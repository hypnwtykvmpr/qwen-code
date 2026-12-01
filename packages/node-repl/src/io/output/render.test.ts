/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

import { describe, expect, it, vi } from 'vitest';

import { decodePage } from './decoder.js';
import { PresentationBudget, renderRawPage } from './render.js';

function budget(maxBytes: number, maxTokens = 1_000_000): PresentationBudget {
  return new PresentationBudget(maxBytes, maxTokens);
}

describe('raw page rendering', () => {
  it('returns exact source bytes for a full base64 page', () => {
    const bytes = Buffer.alloc(100_000, 0x61);
    const page = decodePage(bytes, 'bytes', {
      final: true,
      withOffsets: false,
    });
    const ensure = vi.fn(() => {
      throw new Error('offsets must not be requested for a full page');
    });
    const rendered = renderRawPage(page, budget(1_000_000), ensure);
    expect(rendered.bytesConsumed).toBe(100_000);
    expect(rendered.text).toBe(page.text);
    expect(ensure).not.toHaveBeenCalled();
  });

  it('truncates base64 to whole quartets and advances by represented source bytes', () => {
    const page = decodePage(Buffer.alloc(3_000, 0x62), 'bytes', {
      final: true,
      withOffsets: false,
    });
    const rendered = renderRawPage(page, budget(100));
    expect(rendered.text.length % 4).toBe(0);
    expect(rendered.text).not.toContain('=');
    expect(rendered.text.length).toBe(100);
    expect(rendered.bytesConsumed).toBe(75);
    expect(rendered.blocked).toBe('budget');
  });

  it('returns exact source bytes for a full Unicode page', () => {
    const text = '😀 multibyte é\n'.repeat(64);
    const page = decodePage(Buffer.from(text, 'utf8'), 'utf-8-lossy', {
      final: true,
      withOffsets: false,
    });
    const rendered = renderRawPage(page, budget(1_000_000));
    expect(rendered.bytesConsumed).toBe(Buffer.byteLength(text, 'utf8'));
    expect(rendered.text).toBe(page.text);
  });

  it('maps emitted characters to their exact source bytes when truncated', () => {
    const text = '😀a';
    const page = decodePage(Buffer.from(text, 'utf8'), 'utf-8-lossy', {
      final: true,
      withOffsets: true,
    });
    const rendered = renderRawPage(page, budget(4));
    expect(rendered.text).toBe('😀');
    expect(rendered.bytesConsumed).toBe(4);
    expect(rendered.blocked).toBe('budget');
  });

  it('counts one source byte per lossy replacement character', () => {
    const page = decodePage(Buffer.from([0xff, 0x61]), 'utf-8-lossy', {
      final: true,
      withOffsets: false,
    });
    expect(page.text.startsWith('\uFFFD')).toBe(true);
    const rendered = renderRawPage(page, budget(3));
    expect(rendered.text).toBe('\uFFFD');
    expect(rendered.bytesConsumed).toBe(1);
  });

  it('maps UTF-16LE characters to two bytes and surrogates to four', () => {
    const bytes = Buffer.from('a😀', 'utf16le');
    const page = decodePage(bytes, 'utf-16le', {
      final: true,
      withOffsets: true,
    });
    const first = renderRawPage(page, budget(1));
    expect(first.text).toBe('a');
    expect(first.bytesConsumed).toBe(2);
    const emoji = decodePage(Buffer.from('😀', 'utf16le'), 'utf-16le', {
      final: true,
      withOffsets: true,
    });
    const surrogate = renderRawPage(emoji, budget(4));
    expect(surrogate.text).toBe('😀');
    expect(surrogate.bytesConsumed).toBe(4);
    const full = renderRawPage(page, budget(1_000));
    expect(full.bytesConsumed).toBe(bytes.length);
  });
});
