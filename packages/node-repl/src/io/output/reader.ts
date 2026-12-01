/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Shared bounded read and preview paging.
 *
 * One decoder and one renderer serve operation reads, artifact reads and model
 * previews. A page never advances the cursor past bytes the caller did not
 * receive, a non-terminal page with decodable source always makes progress, and
 * a legitimate empty range stays an empty string rather than a no-progress
 * failure.
 */

import type {
  BoundedOutput,
  ExactU64,
  GapPage,
  GapRecord,
  LimitSet,
  OperationError,
  OutputDisposition,
  RenderMode,
  StreamRef,
  TimingCoverage,
  TimingUnavailableReason,
} from '../types.js';
import type { DecodedPage, DecoderName } from './decoder.js';
import { DecoderError, decodePage } from './decoder.js';
import {
  PresentationBudget,
  renderLinesPage,
  renderRawPage,
} from './render.js';
import type { TimingLookup } from './render.js';
import type { TimingWindow } from './timing.js';

const DECODERS: ReadonlySet<string> = new Set<DecoderName>([
  'utf-8',
  'utf-8-lossy',
  'utf-16le',
  'system-codepage',
  'bytes',
]);

const RENDER_MODES: ReadonlySet<string> = new Set<RenderMode>(['raw', 'lines']);

export interface ReadSource {
  /** One synchronous renderer attempt; excludes byte/timing reads and initial decode. */
  onRendering?(durationMs: number): void;
  /** Exact readable prefix [0, retainedEnd). */
  readonly retainedEnd: ExactU64;
  /**
   * True only when retainedEnd is the stream's final end: no further byte will
   * be appended. While false the retained end is a live edge, so a sequence or
   * CR that ends there is incomplete input, never an end-of-stream fragment.
   */
  readonly complete: boolean;
  readonly retained: boolean;
  readonly media: 'bytes' | 'terminal';
  readonly stream: StreamRef;
  /** Null when the bytes are no longer readable (released or expired). */
  readBytes(start: ExactU64, length: number): Promise<Uint8Array | null>;
  gapRanges(): readonly GapRecord[];
  timingWindow(start: ExactU64, end: ExactU64): Promise<TimingWindow | null>;
  timingCoverage(): TimingCoverage;
  /** Non-null when line rendering is refused for this source. */
  timingRefusal(): TimingUnavailableReason | null;
}

function measureRendering<T>(source: ReadSource, render: () => T): T {
  if (source.onRendering === undefined) return render();
  const start = performance.now();
  try {
    return render();
  } finally {
    const elapsed = performance.now() - start;
    try {
      source.onRendering(elapsed);
    } catch {
      /* Observers cannot change presentation. */
    }
  }
}

export interface ReadPageRequest {
  readonly cursor: ExactU64;
  readonly maxBytes: number;
  readonly decoder: DecoderName;
  readonly gapCursor?: string;
  readonly render?: RenderMode;
}

export interface ReadPageResult {
  readonly data: string;
  readonly encoding: 'utf8' | 'base64';
  readonly cursor: ExactU64;
  readonly gaps: GapPage;
  readonly truncated: boolean;
  readonly render: RenderMode;
  readonly renderedText: string | null;
  readonly timingCoverage: TimingCoverage;
}

export type PageOutcome =
  | { ok: true; value: ReadPageResult }
  | { ok: false; error: OperationError };

function readError(
  code: OperationError['code'],
  message: string,
  extra: Partial<OperationError> = {},
): OperationError {
  return { code, phase: 'read', message, retryable: false, ...extra };
}

export function gapPage(
  ranges: readonly GapRecord[],
  gapCursor: string | undefined,
  pageMax: number,
  stream: StreamRef,
): GapPage {
  let start = 0;
  if (gapCursor !== undefined) {
    const parsed = Number(gapCursor);
    start =
      Number.isSafeInteger(parsed) && parsed >= 0 ? parsed : ranges.length;
  }
  const page = ranges.slice(start, start + pageMax);
  const truncated = start + page.length < ranges.length;
  return {
    streamNumber: stream.streamNumber,
    direction: stream.direction,
    ranges: page.map((range) => ({ ...range })),
    nextCursor: truncated ? String(start + page.length) : null,
    truncated,
    retainedRanges: ranges.length,
  };
}

function emptyGapPage(stream: StreamRef): GapPage {
  return {
    streamNumber: stream.streamNumber,
    direction: stream.direction,
    ranges: [],
    nextCursor: null,
    truncated: false,
    retainedRanges: 0,
  };
}

function budgetFor(limits: LimitSet, maxBytes: number): PresentationBudget {
  // Source bytes are capped by the request; the visible representation may add
  // generated timestamp suffixes, so it is bounded by the managed reply ceiling
  // instead of by the source-byte count.
  const visibleCap = Math.min(
    limits.managed.resultMaxBytes,
    Math.max(1, maxBytes) * 17,
  );
  return new PresentationBudget(visibleCap, Math.ceil(visibleCap / 4));
}

async function readWindow(
  source: ReadSource,
  cursor: ExactU64,
  length: number,
): Promise<Uint8Array | null> {
  if (length <= 0) {
    return new Uint8Array(0);
  }
  return source.readBytes(cursor, length);
}

export async function readPage(
  source: ReadSource,
  request: ReadPageRequest,
  limits: LimitSet,
): Promise<PageOutcome> {
  if (!Number.isSafeInteger(request.maxBytes) || request.maxBytes <= 0) {
    return {
      ok: false,
      error: readError(
        'ARGUMENT_INVALID',
        'maxBytes must be a positive exact byte count',
      ),
    };
  }
  if (request.maxBytes > limits.bytes.ioReadMaxBytes) {
    return {
      ok: false,
      error: readError(
        'ARGUMENT_INVALID',
        'maxBytes exceeds the retained read ceiling',
        { dimension: 'bytes.ioReadMaxBytes' },
      ),
    };
  }
  if (!DECODERS.has(request.decoder)) {
    return {
      ok: false,
      error: readError(
        'ARGUMENT_INVALID',
        'decoder is not a supported decoder',
      ),
    };
  }
  if (request.decoder === 'system-codepage') {
    // No verified provider is connected. Guessing a Windows ANSI code page for
    // an arbitrary host would decode valid requests incorrectly.
    return {
      ok: false,
      error: readError(
        'CAPABILITY_UNAVAILABLE',
        'system-codepage decoding requires a connected native encoding provider',
        {
          certainty: 'proved',
          nextStep:
            'Use utf-8, utf-16le or bytes, or connect a native provider.',
        },
      ),
    };
  }
  const render: RenderMode = request.render ?? 'raw';
  if (!RENDER_MODES.has(render)) {
    return {
      ok: false,
      error: readError('ARGUMENT_INVALID', 'render is not a supported mode'),
    };
  }
  if (render === 'lines') {
    const refusal =
      request.decoder === 'bytes' ? 'binary' : source.timingRefusal();
    if (refusal !== null) {
      return {
        ok: false,
        error: readError(
          'CAPABILITY_UNAVAILABLE',
          'line rendering is unavailable for this stream',
          {
            capability: 'io.read.line-timestamps',
            certainty: 'proved',
            nextStep: 'Read raw bytes instead, or read a text stream.',
          },
        ),
      };
    }
  }
  if (!source.retained) {
    return {
      ok: false,
      error: readError(
        'OUTPUT_NOT_RETAINED',
        'this stream has no retained bytes; it was not captured',
      ),
    };
  }
  const retainedEnd = source.retainedEnd;
  if (request.cursor > retainedEnd) {
    return {
      ok: false,
      error: readError(
        'STREAM_CURSOR_OUT_OF_RANGE',
        'the cursor is beyond the retained range',
        { streamNumber: source.stream.streamNumber },
      ),
    };
  }

  // api.md section 6.4: a decoder may finish a sequence only at the end of a
  // complete stream. At a live retained end it stops at the last complete code
  // point and the remainder waits for more input.
  const complete = source.complete;
  const atEnd = (end: number) => complete && end >= retainedEnd;
  let length = Math.min(request.maxBytes, retainedEnd - request.cursor);
  const decodeAt = (buffer: Uint8Array) =>
    decodePage(buffer, request.decoder, {
      final: atEnd(request.cursor + buffer.length),
      withOffsets: render === 'lines',
    });

  let bytes = await readWindow(source, request.cursor, length);
  if (bytes === null) {
    return {
      ok: false,
      error: readError(
        'OUTPUT_NOT_RETAINED',
        'the retained bytes are no longer readable',
        { certainty: 'proved' },
      ),
    };
  }
  let page: DecodedPage;
  try {
    page = decodeAt(bytes);
    if (
      page.bytesConsumed === 0 &&
      bytes.length > 0 &&
      bytes.length < retainedEnd - request.cursor
    ) {
      // The read window ended inside the first sequence: widen it once rather
      // than returning a page that cannot advance.
      length = Math.min(request.maxBytes + 4, retainedEnd - request.cursor);
      const widened = await readWindow(source, request.cursor, length);
      if (widened !== null) {
        bytes = widened;
        page = decodeAt(bytes);
      }
    }
  } catch (error) {
    if (error instanceof DecoderError) {
      return {
        ok: false,
        error: readError('ARGUMENT_INVALID', error.message, {
          nextStep: 'Use the utf-8-lossy or bytes decoder for this range.',
        }),
      };
    }
    throw error;
  }
  const waitingAtLiveEnd =
    !complete && request.cursor + bytes.length >= retainedEnd;
  if (page.bytesConsumed === 0 && bytes.length > 0 && !waitingAtLiveEnd) {
    return {
      ok: false,
      error: readError(
        'STREAM_GAP',
        'the retained range does not begin on a decodable boundary',
      ),
    };
  }

  const renderAt = async (current: typeof page) => {
    const reachableEnd = request.cursor + current.bytesConsumed;
    const timing =
      render === 'lines' && reachableEnd > request.cursor
        ? await source.timingWindow(request.cursor, reachableEnd)
        : null;
    const lookup: TimingLookup | null =
      timing === null ? null : { at: (offset) => timing.at(offset) };
    const budget = budgetFor(limits, request.maxBytes);
    return measureRendering(source, () =>
      render === 'lines'
        ? renderLinesPage(
            current,
            budget,
            lookup,
            atEnd(request.cursor + current.bytesConsumed),
          )
        : renderRawPage(current, budget, () => {
            if (bytes === null) {
              return null;
            }
            return decodePage(bytes, request.decoder, {
              final: atEnd(request.cursor + bytes.length),
              withOffsets: true,
            }).charByteLengths;
          }),
    );
  };

  let rendered = await renderAt(page);
  if (
    render === 'lines' &&
    rendered.bytesConsumed === 0 &&
    page.bytesConsumed > 0 &&
    request.cursor + page.bytesConsumed < retainedEnd &&
    page.text.endsWith('\r')
  ) {
    // A page that ends with an undecidable CR already stops before it, so the
    // next page owns the whole CRLF and maxBytes is respected. Only when that CR
    // is the sole content (maxBytes below one CRLF) is the window widened by one
    // encoding unit, because the page could otherwise never make progress.
    const unit = request.decoder === 'utf-16le' ? 2 : 1;
    const widened = await readWindow(
      source,
      request.cursor,
      Math.min(retainedEnd - request.cursor, bytes.length + unit),
    );
    if (widened !== null && widened.length > bytes.length) {
      try {
        const retry = decodeAt(widened);
        const retried = await renderAt(retry);
        if (retried.bytesConsumed > rendered.bytesConsumed) {
          bytes = widened;
          page = retry;
          rendered = retried;
        }
      } catch {
        // Keep the original page when the wider window cannot be decoded.
      }
    }
  }

  const cursor = request.cursor + rendered.bytesConsumed;
  // Incomplete input (a pending CRLF half) is not truncation while the producer
  // can still send the other half. Once the stream is complete the next page
  // owns that byte, so leaving it behind is truncation and the caller follows
  // the cursor. Budget exhaustion is always truncation.
  const waitingOnly =
    !complete &&
    request.cursor + bytes.length >= retainedEnd &&
    rendered.bytesConsumed === page.bytesConsumed;
  const truncated =
    rendered.blocked === 'incomplete-input'
      ? complete && cursor < retainedEnd
      : rendered.blocked === 'budget'
        ? true
        : waitingOnly
          ? false
          : cursor < retainedEnd;
  const ranges = source.gapRanges();
  if (request.gapCursor !== undefined) {
    // Strict decimal only: Number() alone would accept '', ' 1', '0x1' and
    // '1e0', none of which are cursors this stream ever issued.
    const parsedGapCursor =
      typeof request.gapCursor === 'string' &&
      /^(0|[1-9][0-9]*)$/.test(request.gapCursor)
        ? Number(request.gapCursor)
        : Number.NaN;
    if (
      !Number.isSafeInteger(parsedGapCursor) ||
      parsedGapCursor < 0 ||
      parsedGapCursor > ranges.length
    ) {
      return {
        ok: false,
        error: readError(
          'STREAM_CURSOR_OUT_OF_RANGE',
          'the gap cursor is malformed or beyond the gap list',
          { streamNumber: source.stream.streamNumber },
        ),
      };
    }
  }
  return {
    ok: true,
    value: {
      data: render === 'lines' ? '' : rendered.text,
      encoding: render === 'lines' ? 'utf8' : page.encoding,
      cursor,
      gaps:
        ranges.length === 0
          ? emptyGapPage(source.stream)
          : gapPage(
              ranges,
              request.gapCursor,
              limits.gaps.pageMax,
              source.stream,
            ),
      truncated,
      render,
      renderedText: render === 'lines' ? rendered.text : null,
      timingCoverage: source.timingCoverage(),
    },
  };
}

export interface PreviewOutcome {
  readonly name: 'stdout' | 'stderr' | 'terminal';
  readonly entry: BoundedOutput['streams'][number];
}

export async function previewPage(
  source: ReadSource,
  input: {
    name: 'stdout' | 'stderr' | 'terminal';
    cursor: ExactU64;
    render: RenderMode;
    maxBytes: number;
    maxTokens: number;
    disposition: OutputDisposition;
  },
  limits: LimitSet,
): Promise<PreviewOutcome | { refused: OperationError }> {
  const retainedEnd = source.retainedEnd;
  if (!source.retained || input.cursor >= retainedEnd) {
    return {
      name: input.name,
      entry: {
        name: input.name,
        cursor: input.cursor,
        text: '',
        encoding: 'utf8',
        truncated: false,
        disposition: input.disposition,
        gaps:
          source.gapRanges().length === 0
            ? null
            : gapPage(
                source.gapRanges(),
                undefined,
                limits.gaps.pageMax,
                source.stream,
              ),
        render: input.render,
        renderedText: input.render === 'lines' ? '' : null,
        timingCoverage: source.timingCoverage(),
      },
    };
  }
  const refusal = input.render === 'lines' ? source.timingRefusal() : null;
  if (refusal !== null) {
    return {
      refused: {
        ...readError(
          'CAPABILITY_UNAVAILABLE',
          'line rendering is unavailable for this stream',
          { capability: 'io.read.line-timestamps' },
        ),
      },
    };
  }
  const complete = source.complete;
  const atEnd = (end: number) => complete && end >= retainedEnd;
  const length = Math.min(input.maxBytes, retainedEnd - input.cursor);
  let bytes = await readWindow(source, input.cursor, length);
  if (bytes === null) {
    return {
      name: input.name,
      entry: {
        name: input.name,
        cursor: input.cursor,
        text: '',
        encoding: 'utf8',
        truncated: false,
        disposition: input.disposition,
        gaps: null,
        render: input.render,
        renderedText: input.render === 'lines' ? '' : null,
        timingCoverage: source.timingCoverage(),
      },
    };
  }
  let page: DecodedPage;
  try {
    page = decodePage(bytes, 'utf-8-lossy', {
      final: atEnd(input.cursor + bytes.length),
      withOffsets: input.render === 'lines',
    });
  } catch {
    return {
      refused: readError(
        'CAPABILITY_UNAVAILABLE',
        'this stream cannot be rendered as text',
        { capability: 'io.read.line-timestamps' },
      ),
    };
  }
  if (page.bytesConsumed === 0 && bytes.length > 0) {
    const widened = await readWindow(
      source,
      input.cursor,
      Math.min(length + 4, retainedEnd - input.cursor),
    );
    if (widened === null) {
      return {
        refused: readError(
          'OUTPUT_NOT_RETAINED',
          'retained bytes became unreadable',
        ),
      };
    }
    bytes = widened;
    page = decodePage(widened, 'utf-8-lossy', {
      final: atEnd(input.cursor + widened.length),
      withOffsets: input.render === 'lines',
    });
  }
  const renderAt = async (current: typeof page, width: number) => {
    const budget = new PresentationBudget(width, input.maxTokens);
    const reachableEnd = input.cursor + current.bytesConsumed;
    const timing =
      input.render === 'lines' && reachableEnd > input.cursor
        ? await source.timingWindow(input.cursor, reachableEnd)
        : null;
    const lookup: TimingLookup | null =
      timing === null ? null : { at: (offset) => timing.at(offset) };
    return measureRendering(source, () =>
      input.render === 'lines'
        ? renderLinesPage(
            current,
            budget,
            lookup,
            atEnd(input.cursor + current.bytesConsumed),
          )
        : renderRawPage(current, budget, () => {
            if (bytes === null) {
              return null;
            }
            return decodePage(bytes, 'utf-8-lossy', {
              final: atEnd(input.cursor + bytes.length),
              withOffsets: true,
            }).charByteLengths;
          }),
    );
  };

  let rendered = await renderAt(page, input.maxBytes);
  if (
    input.render === 'lines' &&
    rendered.bytesConsumed === 0 &&
    page.bytesConsumed > 0 &&
    input.cursor + page.bytesConsumed < retainedEnd &&
    page.text.endsWith('\r')
  ) {
    const widened = await readWindow(
      source,
      input.cursor,
      Math.min(retainedEnd - input.cursor, bytes.length + 1),
    );
    if (widened !== null && widened.length > bytes.length) {
      const retry = decodePage(widened, 'utf-8-lossy', {
        final: atEnd(input.cursor + widened.length),
        withOffsets: true,
      });
      const retried = await renderAt(retry, input.maxBytes);
      if (retried.bytesConsumed > rendered.bytesConsumed) {
        page = retry;
        rendered = retried;
      }
    }
  }
  const cursor = input.cursor + rendered.bytesConsumed;
  const waitingOnly =
    !complete &&
    input.cursor + bytes.length >= retainedEnd &&
    rendered.bytesConsumed === page.bytesConsumed;
  return {
    name: input.name,
    entry: {
      name: input.name,
      cursor,
      text: input.render === 'lines' ? '' : rendered.text,
      encoding: input.render === 'lines' ? 'utf8' : page.encoding,
      truncated:
        rendered.blocked === 'incomplete-input'
          ? false
          : rendered.blocked === 'budget'
            ? true
            : waitingOnly
              ? false
              : cursor < retainedEnd,
      disposition: input.disposition,
      gaps:
        source.gapRanges().length === 0
          ? null
          : gapPage(
              source.gapRanges(),
              undefined,
              limits.gaps.pageMax,
              source.stream,
            ),
      render: input.render,
      renderedText: input.render === 'lines' ? rendered.text : null,
      timingCoverage: source.timingCoverage(),
    },
  };
}
