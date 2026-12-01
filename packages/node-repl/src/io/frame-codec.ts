/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Fixed 40-byte frame header codec for the internal worker transport.
 *
 * Mirrors `ownership-core/src/frame.rs` exactly so both peers apply the same
 * class caps, reserved-bit checks and epoch equality. The transport is internal;
 * the authoritative definition is `contracts/transport.md` section 3.
 */

export const HEADER_LEN = 40;
export const MAGIC = 0x4e;
export const VERSION = 1;

export const DATA_FRAME_MAX = 262_144;
export const CONTROL_FRAME_MAX = 1_048_576;
export const PRIORITY_FRAME_MAX = 4_096;

export const FRAME_TYPE = {
  DATA: 1,
  EOF: 2,
  SHUTDOWN_WRITE: 3,
  TERMINAL: 4,
  ERROR: 5,
  HEARTBEAT: 6,
  RESET_STREAM: 7,
  HELLO: 8,
  DRAIN: 9,
  OPEN: 10,
  CLOSE: 11,
  TERMINAL_RECORD: 12,
  GAP: 13,
  CREDIT: 14,
  STATUS: 15,
  CANCEL: 16,
} as const;

export type FrameType = (typeof FRAME_TYPE)[keyof typeof FRAME_TYPE];
export type Direction = 'in' | 'out';
export type FrameClass = 'data' | 'control' | 'priority';

export interface FrameHeader {
  readonly frameType: FrameType;
  readonly direction: Direction;
  readonly streamNumber: number;
  readonly byteOffset: number;
  readonly payloadLength: number;
  readonly incarnationEpoch: number;
}

export interface Frame {
  readonly header: FrameHeader;
  readonly payload: Buffer;
}

export class FrameError extends Error {
  constructor(
    readonly code:
      | 'PROTOCOL_VIOLATION'
      | 'FRAME_TOO_LARGE'
      | 'STREAM_OFFSET_OVERFLOW'
      | 'STREAM_STALE_INCARNATION'
      | 'STREAM_OFFSET_MISMATCH',
    message: string,
  ) {
    super(message);
    this.name = 'FrameError';
  }
}

/** The exact-JSON ceiling: transport.md:137 makes every wire u64 exact. */
const MAX_EXACT_U64 = BigInt(Number.MAX_SAFE_INTEGER);

/**
 * Reads one unsigned 64-bit header field exactly. A value above the exact
 * range is refused with the contract code, never rounded through a float.
 */
function readExactU64(bytes: Buffer, offset: number, field: string): number {
  const value = bytes.readBigUInt64LE(offset);
  if (value > MAX_EXACT_U64) {
    throw new FrameError(
      'STREAM_OFFSET_OVERFLOW',
      `${field} exceeds the exact-integer range`,
    );
  }
  return Number(value);
}

const CLASS_OF: Record<number, FrameClass> = {
  [FRAME_TYPE.DATA]: 'data',
  [FRAME_TYPE.EOF]: 'priority',
  [FRAME_TYPE.SHUTDOWN_WRITE]: 'priority',
  [FRAME_TYPE.TERMINAL]: 'priority',
  [FRAME_TYPE.ERROR]: 'control',
  [FRAME_TYPE.HEARTBEAT]: 'priority',
  [FRAME_TYPE.RESET_STREAM]: 'priority',
  [FRAME_TYPE.HELLO]: 'control',
  [FRAME_TYPE.DRAIN]: 'priority',
  [FRAME_TYPE.OPEN]: 'control',
  [FRAME_TYPE.CLOSE]: 'control',
  [FRAME_TYPE.TERMINAL_RECORD]: 'control',
  [FRAME_TYPE.GAP]: 'control',
  [FRAME_TYPE.CREDIT]: 'control',
  [FRAME_TYPE.STATUS]: 'control',
  [FRAME_TYPE.CANCEL]: 'priority',
};

export function frameClass(type: number): FrameClass | null {
  return CLASS_OF[type] ?? null;
}

export function classCap(cls: FrameClass): number {
  switch (cls) {
    case 'data':
      return DATA_FRAME_MAX;
    case 'control':
      return CONTROL_FRAME_MAX;
    case 'priority':
      return PRIORITY_FRAME_MAX;
    default:
      return CONTROL_FRAME_MAX;
  }
}

export function encodeHeader(header: FrameHeader): Buffer {
  const bytes = Buffer.alloc(HEADER_LEN);
  bytes[0] = MAGIC;
  bytes[1] = VERSION;
  bytes[2] = header.frameType;
  bytes[3] = 0;
  bytes[4] = header.direction === 'in' ? 0 : 1;
  bytes.writeUInt32LE(header.payloadLength >>> 0, 24);
  bytes.writeBigUInt64LE(BigInt(header.streamNumber), 8);
  bytes.writeBigUInt64LE(BigInt(header.byteOffset), 16);
  bytes.writeBigUInt64LE(BigInt(header.incarnationEpoch), 32);
  return bytes;
}

export function decodeHeader(bytes: Buffer): FrameHeader {
  if (bytes.length < HEADER_LEN) {
    throw new FrameError('PROTOCOL_VIOLATION', 'frame header is too short');
  }
  if (bytes[0] !== MAGIC) {
    throw new FrameError('PROTOCOL_VIOLATION', 'frame magic mismatch');
  }
  if (bytes[1] !== VERSION) {
    throw new FrameError(
      'PROTOCOL_VIOLATION',
      `unsupported frame version ${bytes[1]}`,
    );
  }
  if (bytes[3] !== 0) {
    throw new FrameError(
      'PROTOCOL_VIOLATION',
      'reserved frame flags must be zero',
    );
  }
  const directionByte = bytes[4];
  if (directionByte !== 0 && directionByte !== 1) {
    throw new FrameError('PROTOCOL_VIOLATION', 'invalid frame direction');
  }
  if (bytes[5] !== 0 || bytes[6] !== 0 || bytes[7] !== 0) {
    throw new FrameError(
      'PROTOCOL_VIOLATION',
      'reserved header bytes must be zero',
    );
  }
  const frameType = bytes[2] as FrameType;
  const cls = frameClass(frameType);
  if (cls === null) {
    throw new FrameError(
      'PROTOCOL_VIOLATION',
      `unknown frame type ${frameType}`,
    );
  }
  const streamNumber = readExactU64(bytes, 8, 'streamNumber');
  const byteOffset = readExactU64(bytes, 16, 'byteOffset');
  const payloadLength = bytes.readUInt32LE(24);
  if (
    bytes[28] !== 0 ||
    bytes[29] !== 0 ||
    bytes[30] !== 0 ||
    bytes[31] !== 0
  ) {
    throw new FrameError(
      'PROTOCOL_VIOLATION',
      'reserved header bytes must be zero',
    );
  }
  if (payloadLength > classCap(cls)) {
    throw new FrameError(
      'PROTOCOL_VIOLATION',
      `frame payload ${payloadLength} exceeds the ${cls} cap`,
    );
  }
  if (frameType === FRAME_TYPE.DATA && streamNumber === 0) {
    throw new FrameError(
      'PROTOCOL_VIOLATION',
      'DATA requires a nonzero stream number',
    );
  }
  const incarnationEpoch = readExactU64(bytes, 32, 'incarnationEpoch');
  return {
    frameType,
    direction: directionByte === 0 ? 'in' : 'out',
    streamNumber,
    byteOffset,
    payloadLength,
    incarnationEpoch,
  };
}

/** Enforces the local send cap before a byte reaches the socket. */
export function encodeFrame(header: FrameHeader, payload: Buffer): Buffer {
  if (payload.length !== header.payloadLength) {
    throw new FrameError(
      'PROTOCOL_VIOLATION',
      'payload length does not match the header',
    );
  }
  const cls = frameClass(header.frameType);
  if (cls === null) {
    throw new FrameError(
      'PROTOCOL_VIOLATION',
      `unknown frame type ${header.frameType}`,
    );
  }
  if (payload.length > classCap(cls)) {
    throw new FrameError('FRAME_TOO_LARGE', 'frame exceeds its class cap');
  }
  return Buffer.concat([encodeHeader(header), payload]);
}

export function requireEpoch(header: FrameHeader, expected: number): void {
  if (header.incarnationEpoch !== expected) {
    throw new FrameError(
      'STREAM_STALE_INCARNATION',
      `frame epoch ${header.incarnationEpoch} does not match ${expected}`,
    );
  }
}

export function requireNextOffset(expected: number, observed: number): void {
  if (expected !== observed) {
    throw new FrameError(
      'STREAM_OFFSET_MISMATCH',
      `expected offset ${expected}, received ${observed}`,
    );
  }
}

/**
 * Bounded incremental parser. It retains at most one incomplete control
 * frame, and an oversized declared payload fails at header parse time. A
 * complete frame is the caller's to drain, so a read that also carries the
 * start of the next frame is never refused.
 */
export class FrameParser {
  private buffer: Buffer = Buffer.alloc(0);
  private readonly maxBuffered = HEADER_LEN + CONTROL_FRAME_MAX;

  /** Bytes received and not yet returned as frames. */
  get buffered(): number {
    return this.buffer.length;
  }

  push(chunk: Buffer): void {
    this.buffer =
      this.buffer.length === 0 ? chunk : Buffer.concat([this.buffer, chunk]);
    if (this.buffer.length <= this.maxBuffered) return;
    // A complete frame at the head is the caller's to drain; refusing it
    // would reject legal traffic whose read also carried the next frame.
    if (this.buffer.length >= HEADER_LEN) {
      const header = decodeHeader(this.buffer.subarray(0, HEADER_LEN));
      if (HEADER_LEN + header.payloadLength <= this.buffer.length) return;
    }
    throw new FrameError(
      'PROTOCOL_VIOLATION',
      'frame buffer exceeds its bound',
    );
  }

  next(): Frame | null {
    if (this.buffer.length < HEADER_LEN) {
      return null;
    }
    const header = decodeHeader(this.buffer.subarray(0, HEADER_LEN));
    const total = HEADER_LEN + header.payloadLength;
    if (this.buffer.length < total) {
      return null;
    }
    const payload = Buffer.from(this.buffer.subarray(HEADER_LEN, total));
    this.buffer = this.buffer.subarray(total);
    return { header, payload };
  }
}
