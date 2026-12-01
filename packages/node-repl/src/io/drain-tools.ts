/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

import type { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { z } from 'zod';
import type { DrainController, DrainResult } from './drain-contract.js';
import { formatToolResult } from './mcp-response.js';
import { stampReply } from './clock-transport.js';
import { failure, success } from './response.js';
import type { DrainStatus, OperationError, ToolResult } from './types.js';
import { isRequestId } from './validation.js';

// A status is present once as structured JSON and once as JSON inside a text
// string. Escaping the latter costs at most twice its original JSON bytes.
// Reserve the separate envelope, error and three emission-clock projections.
const ENVELOPE_RESERVE_BYTES = 4096;
const CLOCK_RESERVE_BYTES = 64;
export function drainBodyBudget(resultMaxBytes: number): number {
  return Math.max(1, Math.floor((resultMaxBytes - ENVELOPE_RESERVE_BYTES) / 3));
}

function encodedSize(
  result: ReturnType<typeof formatToolResult>,
  requestId: number | string,
): number {
  return Buffer.byteLength(
    JSON.stringify(stampReply({ jsonrpc: '2.0', id: requestId, result })),
    'utf8',
  );
}

function tooLarge(drainId?: string, effected = false): ToolResult<never> {
  return failure({
    code: 'RESPONSE_TOO_LARGE',
    phase: 'drain',
    message: effected
      ? 'The retained drain response exceeds the result bound. Recover it with io_lookup using the original requestId.'
      : 'The result bound cannot hold the mandatory drain response. No control was invoked.',
    retryable: false,
    certainty: effected ? 'uncertain' : 'proved',
    ...(drainId === undefined ? {} : { drainId }),
  });
}

/** Final MCP result measurement, including duplicated text and emission metadata. */
export function formatDrainResult(
  envelope: ToolResult<unknown>,
  resultMaxBytes: number,
  drainId?: string,
  requestId: number | string = 0,
): ReturnType<typeof formatToolResult> {
  const result = formatToolResult(envelope);
  if (encodedSize(result, requestId) + CLOCK_RESERVE_BYTES <= resultMaxBytes)
    return result;
  // A cap below the refusal itself necessarily gets the smallest explicit
  // refusal. Never truncate a pending ID list or imply that it was complete.
  return formatToolResult(tooLarge(drainId, true));
}

function mandatoryFits(
  resultMaxBytes: number,
  requestId: number | string,
): boolean {
  // The actual RPC identity can be an arbitrarily long string. Fund it plus
  // the controller's entire reserved body BEFORE invoking a control; never
  // borrow the body's space for caller-controlled envelope metadata.
  return (
    encodedSize(formatToolResult(success(null)), requestId) +
      3 * drainBodyBudget(resultMaxBytes) +
      CLOCK_RESERVE_BYTES <=
    resultMaxBytes
  );
}

/** Retained recovery context is structured status, never stringified alternatives. */
export function drainEnvelope(
  result: DrainResult<DrainStatus>,
): ToolResult<DrainStatus> {
  if (result.ok) return success(structuredClone(result.value));
  const source = result.error;
  const error: OperationError = {
    code: source.code,
    phase: source.phase,
    message: source.message,
    retryable: source.retryable,
    certainty: source.certainty,
    ...(source.retryAfterMs === undefined
      ? {}
      : { retryAfterMs: source.retryAfterMs }),
    ...(source.drainId === undefined ? {} : { drainId: source.drainId }),
    ...(source.dimension === undefined ? {} : { dimension: source.dimension }),
    ...(source.alternatives === undefined
      ? {}
      : { alternatives: [...source.alternatives] }),
  };
  return failure(
    error,
    null,
    source.retained === null
      ? {}
      : { status: structuredClone(source.retained) },
  );
}

export async function invokeDrainControl(
  run: () => Promise<DrainResult<DrainStatus>>,
  resultMaxBytes: number,
  requestId: number | string,
): Promise<ReturnType<typeof formatToolResult>> {
  if (!mandatoryFits(resultMaxBytes, requestId))
    return formatToolResult(tooLarge());
  const result = await run();
  return formatDrainResult(
    drainEnvelope(result),
    resultMaxBytes,
    result.ok ? result.value.drainId : result.error.drainId,
    requestId,
  );
}

const identity = z
  .string()
  .min(1)
  .max(256)
  .refine((v) => !v.includes('\0'));
const selector = { drainId: identity };
export const DRAIN_TOOL_INPUTS = {
  drain_begin: z
    .object({
      requestId: identity.refine(isRequestId),
      deadlineMs: z.number().int().positive().max(Number.MAX_SAFE_INTEGER),
      onDeadline: z.enum(['abort', 'cancel']),
    })
    .strict(),
  drain_status: z
    .object({ ...selector, cursor: z.string().min(1).max(4096).optional() })
    .strict(),
  drain_abort: z.object(selector).strict(),
  drain_finish: z
    .object({ ...selector, cancelRemaining: z.boolean() })
    .strict(),
  drain_resume: z.object(selector).strict(),
} as const;

export function registerDrainTools(
  server: McpServer,
  controller: DrainController,
  resultMaxBytes: number,
): void {
  const invoke = (
    run: () => Promise<DrainResult<DrainStatus>>,
    requestId: number | string,
  ) => invokeDrainControl(run, resultMaxBytes, requestId);
  const control = {
    readOnlyHint: false,
    destructiveHint: true,
    idempotentHint: true,
    openWorldHint: false,
  } as const;
  server.registerTool(
    'drain_begin',
    {
      title: 'Begin broker drain',
      description:
        'Stop fresh work admission after reserving durable drain state. Existing work and retained controls remain available.',
      inputSchema: DRAIN_TOOL_INPUTS.drain_begin,
      annotations: control,
    },
    async (input, extra) =>
      invoke(() => controller.begin(input), extra.requestId),
  );
  server.registerTool(
    'drain_status',
    {
      title: 'Read broker drain',
      description:
        'Read the retained drain decision and current captured-operation cleanup, with bounded remaining-operation pages.',
      inputSchema: DRAIN_TOOL_INPUTS.drain_status,
      annotations: { ...control, readOnlyHint: true, destructiveHint: false },
    },
    async (input, extra) =>
      invoke(() => controller.status(input), extra.requestId),
  );
  server.registerTool(
    'drain_abort',
    {
      title: 'Abort undecided drain',
      description:
        'Commit abort for the current undecided drain and reopen admission without cancelling work. A prior decision remains unchanged.',
      inputSchema: DRAIN_TOOL_INPUTS.drain_abort,
      annotations: control,
    },
    async (input, extra) =>
      invoke(() => controller.abort(input), extra.requestId),
  );
  server.registerTool(
    'drain_finish',
    {
      title: 'Finish broker drain',
      description:
        'Commit finish or explicit cancellation of the captured operation set. Admission stays stopped until resume; a prior decision remains unchanged.',
      inputSchema: DRAIN_TOOL_INPUTS.drain_finish,
      annotations: control,
    },
    async (input, extra) =>
      invoke(() => controller.finish(input), extra.requestId),
  );
  server.registerTool(
    'drain_resume',
    {
      title: 'Resume broker admission',
      description:
        'Reopen admission for the current decided drain. A cancellation decision requires proved cleanup of every captured operation.',
      inputSchema: DRAIN_TOOL_INPUTS.drain_resume,
      annotations: control,
    },
    async (input, extra) =>
      invoke(() => controller.resume(input), extra.requestId),
  );
}
