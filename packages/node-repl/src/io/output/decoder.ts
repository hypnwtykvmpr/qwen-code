/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Incremental page decoding for retained output.
 *
 * A page always ends on a character boundary, so a split multi-byte code unit is
 * never decoded as two characters and never advances the byte cursor past bytes
 * the caller did not receive. Line delimiting later uses the exact per-character
 * source lengths, never a re-encoding guess.
 */

export type DecoderName =
  | 'utf-8'
  | 'utf-8-lossy'
  | 'utf-16le'
  | 'system-codepage'
  | 'bytes';

export interface DecodedPage {
  readonly text: string;
  readonly encoding: 'utf8' | 'base64';
  /** Exact source bytes represented by `text`. */
  readonly bytesConsumed: number;
  /** Source byte length per UTF-16 code unit; null unless offsets were asked for. */
  readonly charByteLengths: number[] | null;
}

export class DecoderError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'DecoderError';
  }
}

const REPLACEMENT = '\uFFFD';

function decodeUtf8(
  bytes: Uint8Array,
  lossy: boolean,
  final: boolean,
  withOffsets: boolean,
): { text: string; consumed: number; lengths: number[] | null } {
  const lengths: number[] | null = withOffsets ? [] : null;
  let text = '';
  let index = 0;
  while (index < bytes.length) {
    const lead = bytes[index] as number;
    if (lead < 0x80) {
      text += String.fromCharCode(lead);
      lengths?.push(1);
      index += 1;
      continue;
    }
    let need: number;
    let codePoint: number;
    let minimum: number;
    if ((lead & 0xe0) === 0xc0) {
      need = 1;
      codePoint = lead & 0x1f;
      minimum = 0x80;
    } else if ((lead & 0xf0) === 0xe0) {
      need = 2;
      codePoint = lead & 0x0f;
      minimum = 0x800;
    } else if ((lead & 0xf8) === 0xf0) {
      need = 3;
      codePoint = lead & 0x07;
      minimum = 0x10000;
    } else {
      if (!lossy) {
        throw new DecoderError(
          `retained bytes are not valid utf-8 at page offset ${index}`,
        );
      }
      text += REPLACEMENT;
      lengths?.push(1);
      index += 1;
      continue;
    }
    if (index + need >= bytes.length) {
      if (!final) {
        break;
      }
      if (!lossy) {
        throw new DecoderError('retained bytes end inside a utf-8 sequence');
      }
      const remaining = bytes.length - index;
      text += REPLACEMENT;
      lengths?.push(remaining);
      index = bytes.length;
      break;
    }
    let valid = true;
    for (let step = 1; step <= need; step += 1) {
      const continuation = bytes[index + step] as number;
      if ((continuation & 0xc0) !== 0x80) {
        valid = false;
        break;
      }
      codePoint = (codePoint << 6) | (continuation & 0x3f);
    }
    if (
      valid &&
      (codePoint < minimum ||
        codePoint > 0x10ffff ||
        (codePoint >= 0xd800 && codePoint <= 0xdfff))
    ) {
      valid = false;
    }
    if (!valid) {
      if (!lossy) {
        throw new DecoderError(
          `retained bytes are not valid utf-8 at page offset ${index}`,
        );
      }
      text += REPLACEMENT;
      lengths?.push(need + 1);
      index += need + 1;
      continue;
    }
    text += String.fromCodePoint(codePoint);
    lengths?.push(need + 1);
    if (codePoint > 0xffff) {
      lengths?.push(0);
    }
    index += need + 1;
  }
  return { text, consumed: index, lengths };
}

function decodeUtf16Le(
  bytes: Uint8Array,
  final: boolean,
  withOffsets: boolean,
): { text: string; consumed: number; lengths: number[] | null } {
  const lengths: number[] | null = withOffsets ? [] : null;
  let text = '';
  let index = 0;
  while (index + 1 < bytes.length) {
    const unit = (bytes[index] as number) | ((bytes[index + 1] as number) << 8);
    if (unit >= 0xd800 && unit <= 0xdbff) {
      if (index + 3 >= bytes.length) {
        if (!final) {
          break;
        }
        text += REPLACEMENT;
        lengths?.push(2);
        index += 2;
        continue;
      }
      const low =
        (bytes[index + 2] as number) | ((bytes[index + 3] as number) << 8);
      if (low >= 0xdc00 && low <= 0xdfff) {
        const codePoint = 0x10000 + ((unit - 0xd800) << 10) + (low - 0xdc00);
        text += String.fromCodePoint(codePoint);
        lengths?.push(4);
        lengths?.push(0);
        index += 4;
        continue;
      }
      text += REPLACEMENT;
      lengths?.push(2);
      index += 2;
      continue;
    }
    if (unit >= 0xdc00 && unit <= 0xdfff) {
      text += REPLACEMENT;
      lengths?.push(2);
      index += 2;
      continue;
    }
    text += String.fromCharCode(unit);
    lengths?.push(2);
    index += 2;
  }
  if (index < bytes.length) {
    if (!final) {
      return { text, consumed: index, lengths };
    }
    text += REPLACEMENT;
    lengths?.push(bytes.length - index);
    index = bytes.length;
  }
  return { text, consumed: index, lengths };
}

export function decodePage(
  bytes: Uint8Array,
  decoder: DecoderName,
  options: { final: boolean; withOffsets: boolean },
): DecodedPage {
  if (decoder === 'bytes') {
    return {
      text: Buffer.from(bytes).toString('base64'),
      encoding: 'base64',
      bytesConsumed: bytes.length,
      charByteLengths: null,
    };
  }
  if (decoder === 'system-codepage') {
    // A verified native encoding provider is required; assuming one ANSI code
    // page would silently decode valid output incorrectly.
    throw new DecoderError(
      'system-codepage decoding requires a connected native encoding provider',
    );
  }
  if (decoder === 'utf-16le') {
    const decoded = decodeUtf16Le(bytes, options.final, options.withOffsets);
    return {
      text: decoded.text,
      encoding: 'utf8',
      bytesConsumed: decoded.consumed,
      charByteLengths: decoded.lengths,
    };
  }
  const lossy = decoder === 'utf-8-lossy';
  const decoded = decodeUtf8(bytes, lossy, options.final, options.withOffsets);
  return {
    text: decoded.text,
    encoding: 'utf8',
    bytesConsumed: decoded.consumed,
    charByteLengths: decoded.lengths,
  };
}
