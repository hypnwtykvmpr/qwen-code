import type {
  HostId,
  BrokerInstance,
  SessionId,
  SessionDescriptor,
} from '../io/types.js';

const HANDLE_VERSION = 'v1';
const HANDLE_MAX_LENGTH = 512;
const HANDLE_SEGMENT_MAX = 200;
const SESSION_ID = /^s-[0-9a-f-]{36}$/;
const GENERATION = /^(0|[1-9][0-9]{0,15})$/;
const BASE64URL = /^[A-Za-z0-9_-]+$/;

export interface SessionHandleOwner {
  hostId: HostId;
  brokerInstance: BrokerInstance;
}

function encodeSegment(value: string): string {
  return Buffer.from(value, 'utf8')
    .toString('base64')
    .replaceAll('+', '-')
    .replaceAll('/', '_')
    .replaceAll('=', '');
}

function decodeSegment(value: string): string | null {
  if (!BASE64URL.test(value) || value.length > HANDLE_SEGMENT_MAX) {
    return null;
  }
  const padded = value
    .replaceAll('-', '+')
    .replaceAll('_', '/')
    .padEnd(Math.ceil(value.length / 4) * 4, '=');
  try {
    const decoded = Buffer.from(padded, 'base64').toString('utf8');
    return decoded.length === 0 ? null : decoded;
  } catch {
    return null;
  }
}

/**
 * One bounded handle codec: host, broker, session and exact generation.
 * Descriptors supply this opaque value; callers never need to encode it.
 */
export function sessionHandle(
  sessionId: SessionId,
  generation: number,
  owner: SessionHandleOwner,
): string {
  return descriptorHandle({
    sessionId,
    generation,
    hostId: owner.hostId,
    brokerInstance: owner.brokerInstance,
  });
}

/** The only handle producer: host and broker identity are mandatory. */
export function descriptorHandle(
  descriptor: Pick<
    SessionDescriptor,
    'sessionId' | 'generation' | 'hostId' | 'brokerInstance'
  >,
): string {
  return [
    HANDLE_VERSION,
    encodeSegment(descriptor.hostId),
    encodeSegment(descriptor.brokerInstance),
    encodeSegment(descriptor.sessionId),
    String(descriptor.generation),
  ].join('.');
}

export interface ParsedSessionHandle {
  sessionId: SessionId;
  generation: number;
  hostId: HostId | null;
  brokerInstance: BrokerInstance | null;
}

export function parseSessionHandle(text: string): ParsedSessionHandle | null {
  if (
    typeof text !== 'string' ||
    text.length === 0 ||
    text.length > HANDLE_MAX_LENGTH
  ) {
    return null;
  }
  const parts = text.split('.');
  if (parts.length !== 5 || parts[0] !== HANDLE_VERSION) {
    return null;
  }
  const host = parts[1];
  const broker = parts[2];
  const session = parts[3];
  const generation = parts[4];
  if (
    host === undefined ||
    broker === undefined ||
    session === undefined ||
    generation === undefined ||
    !GENERATION.test(generation)
  ) {
    return null;
  }
  const version = Number(generation);
  if (!Number.isSafeInteger(version)) {
    return null;
  }
  const sessionId = decodeSegment(session);
  if (sessionId === null || !SESSION_ID.test(sessionId)) {
    return null;
  }
  const hostId = decodeSegment(host);
  const brokerInstance = decodeSegment(broker);
  if (hostId === null || brokerInstance === null) {
    return null;
  }
  return {
    sessionId: sessionId as SessionId,
    generation: version,
    hostId,
    brokerInstance,
  };
}

/** Derive the handle from this exact descriptor version, including retained records. */
export function withSessionHandle(
  descriptor: Omit<SessionDescriptor, 'handle'>,
): SessionDescriptor {
  return { ...descriptor, handle: descriptorHandle(descriptor) };
}
