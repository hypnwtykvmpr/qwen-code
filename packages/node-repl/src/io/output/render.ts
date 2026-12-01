/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Bounded presentation of one decoded page.
 *
 * Raw mode returns the decoded text unchanged. Lines mode returns the decoded
 * payload with generated timestamp suffixes; removing those suffixes yields the
 * source range exactly, because a suffix is emitted after the terminator it
 * describes and cursors count source bytes only. Cost is measured over the
 * representation actually returned, including suffixes.
 */

import type { DecodedPage } from './decoder.js';

/** Declared presentation estimator: four visible bytes per estimated token. */
export function estimateTokens(visibleBytes: number): number {
  return Math.ceil(visibleBytes / 4);
}

export interface TimingLookup {
  /** Observation sample covering the given raw byte, if indexing covered it. */
  at(offset: number): {
    utcMilliseconds: number;
    utcOffsetMinutes: number;
  } | null;
}

export class PresentationBudget {
  private usedBytes = 0;

  constructor(
    private readonly maxBytes: number,
    private readonly maxTokens: number,
  ) {}

  get bytes(): number {
    return this.usedBytes;
  }

  get tokens(): number {
    return estimateTokens(this.usedBytes);
  }

  fits(visibleBytes: number): boolean {
    const next = this.usedBytes + visibleBytes;
    return next <= this.maxBytes && estimateTokens(next) <= this.maxTokens;
  }

  add(visibleBytes: number): void {
    this.usedBytes += visibleBytes;
  }
}

export type RenderBlock =
  /** Budget exhaustion: there is decodable source but this item does not fit. */
  | 'budget'
  /** Incomplete input: a delimiter half that has not arrived yet. */
  | 'incomplete-input';

export interface RenderedPage {
  readonly text: string;
  readonly bytesConsumed: number;
  /** Why the page stopped with source still unconsumed, when it did. */
  readonly blocked: RenderBlock | null;
}

function visibleLength(text: string): number {
  return Buffer.byteLength(text, 'utf8');
}

/** Source bytes of the character whose first code unit is `unit`. */
function sourceLengthAt(page: DecodedPage, unit: number): number {
  return page.charByteLengths?.[unit] ?? 1;
}

function formatSuffix(sample: {
  utcMilliseconds: number;
  utcOffsetMinutes: number;
}): string {
  const local = new Date(
    sample.utcMilliseconds + sample.utcOffsetMinutes * 60_000,
  );
  const hours = String(local.getUTCHours()).padStart(2, '0');
  const minutes = String(local.getUTCMinutes()).padStart(2, '0');
  const seconds = String(local.getUTCSeconds()).padStart(2, '0');
  const millis = String(local.getUTCMilliseconds()).padStart(3, '0');
  return `[${hours}:${minutes}:${seconds}.${millis}] `;
}

interface Character {
  readonly text: string;
  readonly units: number;
  readonly visibleBytes: number;
  readonly sourceBytes: number;
}

function characterAt(
  page: DecodedPage,
  unit: number,
  lengths: readonly number[] | null,
): Character {
  const codePoint = page.text.codePointAt(unit);
  const text = codePoint === undefined ? '' : String.fromCodePoint(codePoint);
  return {
    text,
    units: Math.max(1, text.length),
    visibleBytes: visibleLength(text),
    sourceBytes: lengths?.[unit] ?? sourceLengthAt(page, unit),
  };
}

/** Source bytes represented by the first base64 characters of a page. */
function base64SourceBytes(text: string, chars: number): number {
  let bytes = 0;
  for (let index = 0; index + 4 <= chars; index += 4) {
    const quartet = text.slice(index, index + 4);
    if (quartet.endsWith('==')) {
      bytes += 1;
    } else if (quartet.endsWith('=')) {
      bytes += 2;
    } else {
      bytes += 3;
    }
  }
  return bytes;
}

/**
 * Renders a raw page.
 *
 * When the complete representation fits the budget, the page's own exact
 * bytesConsumed is returned without per-character work or allocation. A
 * truncated page uses per-character source offsets; base64 output is truncated
 * to whole quartets so the representation stays valid and the cursor advances
 * by the source bytes actually represented.
 *
 * ensureOffsets is called only when truncation needs offsets the page did not
 * carry, for example a raw page decoded without offset tracking.
 */
export function renderRawPage(
  page: DecodedPage,
  budget: PresentationBudget,
  ensureOffsets?: () => readonly number[] | null,
): RenderedPage {
  const fullVisible = visibleLength(page.text);
  if (budget.fits(fullVisible)) {
    budget.add(fullVisible);
    return {
      text: page.text,
      bytesConsumed: page.bytesConsumed,
      blocked: null,
    };
  }

  if (page.encoding === 'base64') {
    let chars = 0;
    let visible = 0;
    while (chars + 4 <= page.text.length) {
      if (!budget.fits(visible + 4)) {
        break;
      }
      chars += 4;
      visible += 4;
    }
    if (chars === 0) {
      return { text: '', bytesConsumed: 0, blocked: 'budget' };
    }
    budget.add(visible);
    const text = page.text.slice(0, chars);
    return {
      text,
      bytesConsumed: Math.min(
        base64SourceBytes(page.text, chars),
        page.bytesConsumed,
      ),
      blocked: chars < page.text.length ? 'budget' : null,
    };
  }

  const lengths = page.charByteLengths ?? ensureOffsets?.() ?? null;
  let text = '';
  let consumed = 0;
  let unit = 0;
  while (unit < page.text.length) {
    const character = characterAt(page, unit, lengths);
    if (!budget.fits(character.visibleBytes)) {
      break;
    }
    budget.add(character.visibleBytes);
    text += character.text;
    consumed += character.sourceBytes;
    unit += character.units;
  }
  return {
    text,
    bytesConsumed: Math.min(consumed, page.bytesConsumed),
    blocked: unit < page.text.length ? 'budget' : null,
  };
}

export function renderLinesPage(
  page: DecodedPage,
  budget: PresentationBudget,
  timing: TimingLookup | null,
  final: boolean,
): RenderedPage {
  let rendered = '';
  let consumed = 0;
  let unit = 0;
  while (unit < page.text.length) {
    let terminatorEnd = -1;
    let softEnd = -1;
    for (let cursor = unit; cursor < page.text.length; cursor += 1) {
      const character = page.text[cursor];
      if (character === '\n') {
        terminatorEnd = cursor + 1;
        break;
      }
      if (character === '\r') {
        if (page.text[cursor + 1] === '\n') {
          terminatorEnd = cursor + 2;
          break;
        }
        if (cursor + 1 === page.text.length && !final) {
          // A trailing CR is undecidable here: it may be the first half of a
          // CRLF whose LF is not in this page. Stop before it and consume only
          // the decidable text, so the next page owns the whole delimiter.
          softEnd = cursor;
          break;
        }
        terminatorEnd = cursor + 1;
        break;
      }
    }

    if (softEnd >= 0) {
      if (softEnd === unit) {
        // The pending CR is the first unconsumed character: there is no
        // decidable text before it, so this is incomplete input, not a budget
        // stop and not a stall.
        return {
          text: rendered,
          bytesConsumed: consumed,
          blocked: 'incomplete-input',
        };
      }
      const fragment = page.text.slice(unit, softEnd);
      const cost = visibleLength(fragment);
      if (budget.fits(cost)) {
        budget.add(cost);
        rendered += fragment;
        consumed += sumSourceBytes(page, unit, softEnd);
        return { text: rendered, bytesConsumed: consumed, blocked: null };
      }
      const partial = takePrefix(page, unit, softEnd, budget);
      rendered += partial.text;
      consumed += partial.bytesConsumed;
      return {
        text: rendered,
        bytesConsumed: consumed,
        blocked: partial.bytesConsumed === 0 ? 'budget' : null,
      };
    }

    if (terminatorEnd < 0) {
      // A trailing fragment has no terminator, so no observation time is
      // invented for it.
      const fragment = page.text.slice(unit);
      const cost = visibleLength(fragment);
      if (budget.fits(cost)) {
        budget.add(cost);
        rendered += fragment;
        consumed += sumSourceBytes(page, unit, page.text.length);
        return { text: rendered, bytesConsumed: consumed, blocked: null };
      }
      const partial = takePrefix(page, unit, page.text.length, budget);
      rendered += partial.text;
      consumed += partial.bytesConsumed;
      return {
        text: rendered,
        bytesConsumed: consumed,
        blocked: partial.bytesConsumed === 0 ? 'budget' : null,
      };
    }

    const pieceBytes = sumSourceBytes(page, unit, terminatorEnd);
    const completionOffset = consumed + pieceBytes;
    const sample =
      completionOffset > 0 && timing !== null
        ? timing.at(completionOffset - 1)
        : null;
    const suffix = sample === null ? '' : formatSuffix(sample);
    const terminatorUnits =
      page.text[terminatorEnd - 1] === '\n' &&
      page.text[terminatorEnd - 2] === '\r'
        ? 2
        : 1;
    const terminator = page.text.slice(
      terminatorEnd - terminatorUnits,
      terminatorEnd,
    );
    const body = `${page.text.slice(unit, terminatorEnd - terminatorUnits)}${suffix}${terminator}`;
    const cost = visibleLength(body);

    if (budget.fits(cost)) {
      budget.add(cost);
      rendered += body;
      consumed += pieceBytes;
      unit = terminatorEnd;
      continue;
    }

    // The suffix was reserved first and still does not fit, so this completed
    // item continues on the next fresh page instead of being split.
    return { text: rendered, bytesConsumed: consumed, blocked: 'budget' };
  }
  return { text: rendered, bytesConsumed: consumed, blocked: null };
}

function sumSourceBytes(page: DecodedPage, start: number, end: number): number {
  let total = 0;
  let unit = start;
  while (unit < end) {
    const character = characterAt(page, unit, page.charByteLengths);
    total += character.sourceBytes;
    unit += character.units;
  }
  return total;
}

function takePrefix(
  page: DecodedPage,
  start: number,
  end: number,
  budget: PresentationBudget,
): RenderedPage {
  let text = '';
  let consumed = 0;
  let unit = start;
  while (unit < end) {
    const character = characterAt(page, unit, page.charByteLengths);
    if (!budget.fits(character.visibleBytes)) {
      break;
    }
    budget.add(character.visibleBytes);
    text += character.text;
    consumed += character.sourceBytes;
    unit += character.units;
  }
  return {
    text,
    bytesConsumed: consumed,
    blocked: unit < end ? 'budget' : null,
  };
}
