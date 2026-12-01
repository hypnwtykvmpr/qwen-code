import { describe, expect, it } from 'vitest';

import { DecoderError, decodePage } from './decoder.js';
import {
  PresentationBudget,
  renderLinesPage,
  renderRawPage,
} from './render.js';

describe('decoder', () => {
  it('never consumes a split multi-byte sequence', () => {
    const euro = Buffer.from('€', 'utf8');
    const first = decodePage(euro.subarray(0, 2), 'utf-8', {
      final: false,
      withOffsets: true,
    });
    expect(first.text).toBe('');
    expect(first.bytesConsumed).toBe(0);
    const whole = decodePage(euro, 'utf-8', { final: true, withOffsets: true });
    expect(whole.text).toBe('€');
    expect(whole.bytesConsumed).toBe(3);
    expect(whole.charByteLengths).toEqual([3]);
  });

  it('reports invalid utf-8 in strict mode and replaces it in lossy mode', () => {
    const bytes = Uint8Array.from([0x61, 0xff, 0x62]);
    expect(() =>
      decodePage(bytes, 'utf-8', { final: true, withOffsets: false }),
    ).toThrow(DecoderError);
    const lossy = decodePage(bytes, 'utf-8-lossy', {
      final: true,
      withOffsets: true,
    });
    expect(lossy.text).toBe('a\uFFFDb');
    expect(lossy.charByteLengths).toEqual([1, 1, 1]);
  });

  it('keeps utf-16le code units together and maps a surrogate pair to four bytes', () => {
    const bytes = Buffer.from('\u{1F600}', 'utf16le');
    const page = decodePage(bytes, 'utf-16le', {
      final: true,
      withOffsets: true,
    });
    expect(page.text).toBe('\u{1F600}');
    expect(page.bytesConsumed).toBe(4);
    expect(page.charByteLengths).toEqual([4, 0]);
    const split = decodePage(bytes.subarray(0, 2), 'utf-16le', {
      final: false,
      withOffsets: true,
    });
    expect(split.text).toBe('');
    expect(split.bytesConsumed).toBe(0);
  });

  it('returns base64 without decoding when the bytes decoder is selected', () => {
    const page = decodePage(Uint8Array.from([0, 1, 2]), 'bytes', {
      final: true,
      withOffsets: false,
    });
    expect(page.encoding).toBe('base64');
    expect(page.text).toBe('AAEC');
    expect(page.bytesConsumed).toBe(3);
  });

  it('renders raw text within the visible budget', () => {
    const page = decodePage(Buffer.from('abcdef'), 'utf-8', {
      final: true,
      withOffsets: true,
    });
    const rendered = renderRawPage(page, new PresentationBudget(3, 100));
    expect(rendered.text).toBe('abc');
    expect(rendered.bytesConsumed).toBe(3);
  });

  it('attaches a suffix before the terminator and merges a split CRLF', () => {
    const page = decodePage(Buffer.from('a\r\nb\n'), 'utf-8', {
      final: true,
      withOffsets: true,
    });
    const timing = {
      at: (offset: number) =>
        offset === 2 ? { utcMilliseconds: 0, utcOffsetMinutes: 0 } : null,
    };
    const rendered = renderLinesPage(
      page,
      new PresentationBudget(200, 200),
      timing,
      true,
    );
    expect(rendered.text).toBe('a[00:00:00.000] \r\nb\n');
    expect(rendered.text.replace('[00:00:00.000] ', '')).toBe('a\r\nb\n');
    expect(rendered.bytesConsumed).toBe(5);
  });

  it('stops before a trailing CR that may belong to a split CRLF', () => {
    const page = decodePage(Buffer.from('a\r'), 'utf-8', {
      final: false,
      withOffsets: true,
    });
    const rendered = renderLinesPage(
      page,
      new PresentationBudget(200, 200),
      null,
      false,
    );
    expect(rendered.text).toBe('a');
    expect(rendered.bytesConsumed).toBe(1);
  });

  it('consumes nothing while a pending CR cannot be decided', () => {
    const page = decodePage(Buffer.from('\r'), 'utf-8', {
      final: false,
      withOffsets: true,
    });
    const rendered = renderLinesPage(
      page,
      new PresentationBudget(200, 200),
      null,
      false,
    );
    expect(rendered.text).toBe('');
    expect(rendered.bytesConsumed).toBe(0);
  });

  it('completes a bare CR at end of input with its suffix before the terminator', () => {
    const page = decodePage(Buffer.from('x\r'), 'utf-8', {
      final: true,
      withOffsets: true,
    });
    const rendered = renderLinesPage(
      page,
      new PresentationBudget(200, 200),
      {
        at: (offset) =>
          offset === 1 ? { utcMilliseconds: 0, utcOffsetMinutes: 0 } : null,
      },
      true,
    );
    expect(rendered.text).toBe('x[00:00:00.000] \r');
    expect(rendered.bytesConsumed).toBe(2);
  });

  it('continues a completed item on a fresh page instead of splitting its suffix', () => {
    const page = decodePage(Buffer.from('ab\n'), 'utf-8', {
      final: true,
      withOffsets: true,
    });
    const rendered = renderLinesPage(
      page,
      new PresentationBudget(4, 4),
      {
        at: (offset) =>
          offset === 2 ? { utcMilliseconds: 0, utcOffsetMinutes: 0 } : null,
      },
      true,
    );
    expect(rendered.text).toBe('');
    expect(rendered.bytesConsumed).toBe(0);
  });
});
