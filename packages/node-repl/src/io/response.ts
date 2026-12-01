import type {
  DrainStatus,
  OperationError,
  OperationRef,
  OperationStatus,
  ResponseMetadata,
  SessionDescriptor,
  ToolResult,
} from './types.js';

/** Sample at emission, including when the enclosed result came from a cache. */
export function responseMetadata(
  session: SessionDescriptor | null = null,
): ResponseMetadata {
  const now = new Date();
  const serverTime = now.toISOString();
  const utcOffsetMinutes = -now.getTimezoneOffset();
  const magnitude = Math.abs(utcOffsetMinutes);
  const localOffset = `${utcOffsetMinutes < 0 ? '-' : '+'}${String(
    Math.floor(magnitude / 60),
  ).padStart(2, '0')}:${String(magnitude % 60).padStart(2, '0')}`;
  return {
    serverTime,
    utcOffsetMinutes,
    visibleText: `Time: ${serverTime} (local UTC${localOffset})`,
    session: session
      ? {
          owner: {
            hostId: session.hostId,
            brokerInstance: session.brokerInstance,
            sessionId: session.sessionId,
            generation: session.generation,
          },
          state: session.state,
          expiresAt: session.expiresAt,
        }
      : null,
  };
}

export function success<T>(
  result: T,
  session: SessionDescriptor | null = null,
): ToolResult<T> {
  return { ok: true, response: responseMetadata(session), result };
}

export function failure(
  error: OperationError,
  session: SessionDescriptor | null = null,
  context: {
    operation?: OperationRef;
    status?: OperationStatus | DrainStatus;
  } = {},
): ToolResult<never> {
  return {
    ok: false,
    response: responseMetadata(session),
    error,
    ...context,
  };
}
