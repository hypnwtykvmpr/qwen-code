/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

import { describe, expect, it } from 'vitest';

import {
  CONTROL_FRAME_MAX,
  DATA_FRAME_MAX,
  FRAME_TYPE,
  FrameError,
  FrameParser,
  decodeHeader,
  encodeFrame,
} from './frame-codec.js';

const MAX_EXACT = 9_007_199_254_740_991;

/** A header with an arbitrary wire shape, for hostile frames. */
function header(
  over: {
    type?: number;
    stream?: bigint;
    offset?: bigint;
    length?: number;
    epoch?: bigint;
  } = {},
): Buffer {
  const bytes = Buffer.alloc(40);
  bytes[0] = 0x4e;
  bytes[1] = 1;
  bytes[2] = over.type ?? FRAME_TYPE.STATUS;
  bytes[3] = 0;
  bytes[4] = 0;
  bytes.writeBigUInt64LE(over.stream ?? BigInt(0), 8);
  bytes.writeBigUInt64LE(over.offset ?? BigInt(0), 16);
  bytes.writeUInt32LE(over.length ?? 0, 24);
  bytes.writeBigUInt64LE(over.epoch ?? BigInt(7), 32);
  return bytes;
}

function codeOf(run: () => unknown): string {
  try {
    run();
  } catch (cause) {
    if (cause instanceof FrameError) return cause.code;
    throw cause;
  }
  throw new Error('did not throw');
}

describe('frame codec exactness', () => {
  it('refuses a byteOffset above the exact-integer range', () => {
    expect(
      codeOf(() =>
        decodeHeader(header({ offset: BigInt(MAX_EXACT) + BigInt(2) })),
      ),
    ).toBe('STREAM_OFFSET_OVERFLOW');
  });

  it('refuses a streamNumber above the exact-integer range', () => {
    expect(
      codeOf(() =>
        decodeHeader(
          header({
            type: FRAME_TYPE.DATA,
            stream: BigInt(MAX_EXACT) + BigInt(2),
            length: 0,
          }),
        ),
      ),
    ).toBe('STREAM_OFFSET_OVERFLOW');
  });

  it('refuses an incarnationEpoch above the exact-integer range', () => {
    expect(
      codeOf(() =>
        decodeHeader(header({ epoch: BigInt(MAX_EXACT) + BigInt(2) })),
      ),
    ).toBe('STREAM_OFFSET_OVERFLOW');
  });

  it('accepts the exact ceiling itself', () => {
    const decoded = decodeHeader(
      header({
        type: FRAME_TYPE.DATA,
        stream: BigInt(1),
        offset: BigInt(MAX_EXACT),
      }),
    );
    expect(decoded.byteOffset).toBe(MAX_EXACT);
  });
});

describe('frame parser bounds', () => {
  const statusFrame = (payload: Buffer): Buffer =>
    encodeFrame(
      {
        frameType: FRAME_TYPE.STATUS,
        direction: 'in',
        streamNumber: 0,
        byteOffset: 0,
        payloadLength: payload.length,
        incarnationEpoch: 7,
      },
      payload,
    );

  const emptyEof = (): Buffer =>
    encodeFrame(
      {
        frameType: FRAME_TYPE.EOF,
        direction: 'out',
        streamNumber: 3,
        byteOffset: 0,
        payloadLength: 0,
        incarnationEpoch: 7,
      },
      Buffer.alloc(0),
    );

  it('reassembles a maximum control frame whose tail coalesces with the next frame', () => {
    const wire = statusFrame(Buffer.alloc(CONTROL_FRAME_MAX, 0x61));
    const next = emptyEof();
    const parser = new FrameParser();
    parser.push(wire.subarray(0, wire.length - 10));
    parser.push(Buffer.concat([wire.subarray(wire.length - 10), next]));
    expect(parser.next()?.payload.length).toBe(CONTROL_FRAME_MAX);
    expect(parser.next()?.header.frameType).toBe(FRAME_TYPE.EOF);
  });

  it('reassembles a maximum data frame split at every read boundary', () => {
    const payload = Buffer.alloc(DATA_FRAME_MAX, 0x62);
    const wire = encodeFrame(
      {
        frameType: FRAME_TYPE.DATA,
        direction: 'out',
        streamNumber: 4,
        byteOffset: 0,
        payloadLength: payload.length,
        incarnationEpoch: 7,
      },
      payload,
    );
    const parser = new FrameParser();
    for (let start = 0; start < wire.length; start += 65_536) {
      parser.push(wire.subarray(start, Math.min(start + 65_536, wire.length)));
      if (parser.next() !== null) break;
    }
    expect(parser.next()).toBeNull();
  });

  it('still refuses a declared length above its class cap', () => {
    expect(
      codeOf(() =>
        decodeHeader(header({ type: FRAME_TYPE.EOF, length: 4_097 })),
      ),
    ).toBe('PROTOCOL_VIOLATION');
  });
});
