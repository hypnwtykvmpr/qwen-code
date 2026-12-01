import type { CallToolResult } from '@modelcontextprotocol/sdk/types.js';
import type { JsResult, ResponseMetadata, ToolResult } from './types.js';

export const RESPONSE_CLOCK_MARKER = 'node-repl/response-clock';

export function responseClockBlock(
  response: ResponseMetadata,
): CallToolResult['content'][number] {
  return {
    type: 'text',
    text: response.visibleText,
    _meta: { [RESPONSE_CLOCK_MARKER]: true },
  };
}

function isJsResult(value: unknown): value is JsResult {
  return (
    typeof value === 'object' &&
    value !== null &&
    'executionId' in value &&
    'terminal' in value &&
    'text' in value &&
    typeof value.text === 'string' &&
    'images' in value &&
    Array.isArray(value.images)
  );
}

/** Keep the machine envelope out of human text, especially image/base64 data. */
export function formatToolResult(
  envelope: ToolResult<unknown>,
): CallToolResult {
  const content: CallToolResult['content'] = [];
  let isError = !envelope.ok;
  if (!envelope.ok) {
    content.push({
      type: 'text',
      text: `${envelope.error.code}: ${envelope.error.message}`,
    });
    if (envelope.error.nextStep)
      content.push({ type: 'text', text: envelope.error.nextStep });
  } else if (isJsResult(envelope.result)) {
    const result = envelope.result;
    if (result.text.length > 0)
      content.push({ type: 'text', text: result.text });
    for (const image of result.images) {
      content.push({
        type: 'image',
        data: image.data,
        mimeType: image.mimeType,
      });
    }
    content.push({
      type: 'text',
      text: `JavaScript ${result.terminal}. Execution: ${result.executionId}; session: ${result.sessionId}; generation: ${result.generation}.`,
    });
    isError = result.terminal !== 'succeeded';
  } else {
    let result = envelope.result;
    // The response clock is rendered separately at emission. Do not serialize
    // an earlier capabilities clock into human text alongside that fresh one.
    if (
      typeof result === 'object' &&
      result !== null &&
      'retryTimestamp' in result &&
      'capabilities' in result &&
      'serverTime' in result
    ) {
      const { serverTime: _clock, ...details } = result;
      result = details;
    }
    content.push({
      type: 'text',
      text: JSON.stringify(result) ?? 'Completed.',
    });
  }
  content.push(responseClockBlock(envelope.response));
  return {
    structuredContent: envelope,
    content,
    ...(isError ? { isError: true } : {}),
  };
}
