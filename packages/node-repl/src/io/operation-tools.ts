/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Managed-operation MCP tools.
 *
 * Every tool validates bounded structural input, then delegates to the broker
 * that owns retained identity, admission, native facts and terminal selection.
 * Unsupported operation kinds and unimplemented options return request-specific
 * capability errors before any effect.
 */

import type { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import type { CallToolResult } from '@modelcontextprotocol/sdk/types.js';
import { z } from 'zod';

import { stampReply } from './clock-transport.js';
import { createDefaultLimits } from './limits.js';
import { formatToolResult } from './mcp-response.js';
import { failure, success } from './response.js';
import type {
  BoundedOutput,
  ByteCursor,
  IoSpec,
  OperationError,
  OperationRef,
  OperationStatus,
  RenderMode,
  ResolvedPlan,
  SessionDescriptor,
  StreamSelector,
  ToolResult,
} from './types.js';
import type {
  CancelToolResult,
  CloseStdinToolResult,
  ListResult,
  OperationRegistry,
  ReadToolResult,
  RunRequest,
  RunResult,
  WaitResult,
  WriteToolResult,
} from './operations.js';
import type { ManagedOperationBroker } from './operations.js';
import {
  EXACT_U64_OVERFLOW,
  isExactU64Overflow,
  parseExactU64Input,
} from './validation.js';
import type {
  TerminalInterruptOutcome,
  TerminalResizeOutcome,
} from './terminal-contract.js';

const DECODERS = [
  'utf-8',
  'utf-8-lossy',
  'utf-16le',
  'system-codepage',
  'bytes',
] as const;
const RENDERS = ['raw', 'lines'] as const;

export interface OperationToolServices {
  readonly broker: ManagedOperationBroker;
  readonly registry: OperationRegistry;
  /**
   * managed.resultMaxBytes for the encoded MCP reply. When absent, the
   * session's captured limits apply, then the default limits.
   */
  readonly resultMaxBytes?: number;
}

/**
 * Emission metadata is sampled again when the reply is sent. Its length can
 * differ from the measured sample only in the local offset digits; reserve a
 * fixed margin rather than borrow it from the result.
 */
export const REPLY_CLOCK_RESERVE_BYTES = 64;
/** Bounded re-paging attempts for one io_read reply; each strictly shrinks. */
const READ_FIT_ATTEMPTS = 16;

type JsonRpcId = string | number;

/**
 * Bytes of the complete JSON-RPC reply a peer reads: the envelope with its ID,
 * the structured result, the text copy and the transport-added response
 * metadata (structured, _meta and the visible block), after JSON escaping.
 */
export function encodedReplyBytes(
  result: CallToolResult,
  requestId: JsonRpcId,
): number {
  return Buffer.byteLength(
    JSON.stringify(stampReply({ jsonrpc: '2.0', id: requestId, result })),
    'utf8',
  );
}

function fitsReply(
  result: CallToolResult,
  requestId: JsonRpcId,
  resultMaxBytes: number,
): boolean {
  return (
    encodedReplyBytes(result, requestId) + REPLY_CLOCK_RESERVE_BYTES <=
    resultMaxBytes
  );
}

const EFFECTFUL_TOOLS = new Set([
  'io_run',
  'io_write',
  'io_close_stdin',
  'io_cancel',
  'io_deadline_extend',
  'io_resize',
  'io_interrupt',
]);

/**
 * RESPONSE_TOO_LARGE in place of a reply that cannot be encoded within
 * managed.resultMaxBytes. The session context snapshot of the original reply
 * is kept. An effectful tool whose call succeeded keeps its small operation
 * reference when that still fits, and says the effect may have happened.
 */
function tooLargeReply(
  tool: string,
  original: ToolResult<unknown>,
  requestId: JsonRpcId,
  resultMaxBytes: number,
): CallToolResult {
  const effected = original.ok && EFFECTFUL_TOOLS.has(tool);
  const error: OperationError = {
    code: 'RESPONSE_TOO_LARGE',
    phase: tool === 'io_run' ? 'launch' : effected ? 'write' : 'read',
    message: effected
      ? `The ${tool} result exceeds managed.resultMaxBytes. The request was accepted; observe it with io_status, or recover it with io_lookup using the original requestId.`
      : `The ${tool} result cannot be encoded within managed.resultMaxBytes, even after paging.`,
    retryable: false,
    certainty: effected ? 'uncertain' : 'proved',
    dimension: 'managed.resultMaxBytes',
    ...(tool === 'io_read' || tool === 'io_wait'
      ? { nextStep: 'Read the output in smaller pages with io_read.' }
      : {}),
  };
  const operation =
    effected &&
    typeof original.result === 'object' &&
    original.result !== null &&
    'operation' in original.result
      ? (original.result as { operation: OperationRef }).operation
      : undefined;
  const bare: ToolResult<never> = {
    ok: false,
    response: original.response,
    error,
  };
  if (operation !== undefined) {
    const withRef = formatToolResult({ ...bare, operation });
    if (fitsReply(withRef, requestId, resultMaxBytes)) return withRef;
  }
  // A ceiling below the refusal itself necessarily receives this smallest
  // explicit refusal; it is never a silently truncated result.
  return formatToolResult(bare);
}

function widestCursor(cursor: ByteCursor): ByteCursor {
  const widest: ByteCursor = {};
  for (const key of ['stdout', 'stderr', 'terminal'] as const)
    if (cursor[key] !== undefined) widest[key] = Number.MAX_SAFE_INTEGER;
  if (cursor.streams !== undefined) {
    widest.streams = {};
    for (const key of Object.keys(cursor.streams))
      widest.streams[key] = Number.MAX_SAFE_INTEGER;
  }
  return widest;
}

/**
 * The encoded budget left for an io_run/io_wait output preview after the rest
 * of the reply is reserved: the JSON-RPC envelope, status, cursor (at its
 * widest, since it is sampled again after the preview), response metadata
 * and the clock margin. The preview appears once as structured JSON and once
 * re-escaped inside the text copy, which at most doubles JSON text, so it may
 * use a third of what remains. Zero means no preview fits.
 */
export function previewEncodedBudget(
  withoutOutput: RunResult | WaitResult,
  descriptor: SessionDescriptor | null,
  requestId: JsonRpcId,
  resultMaxBytes: number,
): number {
  const empty: BoundedOutput = {
    streams: [],
    budget: { bytes: 0, estimatedTokens: 0 },
  };
  const probe =
    'cursor' in withoutOutput
      ? { ...withoutOutput, cursor: widestCursor(withoutOutput.cursor) }
      : withoutOutput;
  const mandatory = encodedReplyBytes(
    formatToolResult(success({ ...probe, output: empty }, descriptor)),
    requestId,
  );
  const remaining = resultMaxBytes - REPLY_CLOCK_RESERVE_BYTES - mandatory;
  if (remaining <= 0) return 0;
  const emptyBytes = Buffer.byteLength(JSON.stringify(empty), 'utf8');
  return Math.floor((remaining + 2 * emptyBytes) / 3);
}

/** Format, measure the full stamped reply, and refuse what cannot fit. */
export function boundedToolResult(
  tool: string,
  envelope: ToolResult<unknown>,
  requestId: JsonRpcId,
  resultMaxBytes: number,
): CallToolResult {
  const formatted = formatToolResult(envelope);
  if (fitsReply(formatted, requestId, resultMaxBytes)) return formatted;
  return tooLargeReply(tool, envelope, requestId, resultMaxBytes);
}

/**
 * io_read paging under the encoded reply ceiling. Retained reads are replays
 * from a cursor, so a page that does not fit is re-read with a smaller
 * maxBytes. The mandatory reply (envelope, metadata, cursor, gaps) is measured
 * first with empty data, and the data share is sized from what remains. A
 * mandatory part that cannot fit, or a one-byte page that still cannot,
 * returns RESPONSE_TOO_LARGE instead of a zero-progress page.
 */
export async function boundedRead<
  T extends {
    readonly cursor: number;
    readonly data: string;
    readonly renderedText: string | null;
  },
>(
  read: (maxBytes: number) => Promise<ToolResult<T>>,
  input: { readonly maxBytes: number; readonly cursor?: number | string },
  requestId: JsonRpcId,
  resultMaxBytes: number,
  tool: string = 'io_read',
): Promise<CallToolResult> {
  const start = parseExactU64Input(input.cursor ?? 0);
  let maxBytes = input.maxBytes;
  let envelope = await read(maxBytes);
  for (let attempt = 0; ; attempt++) {
    const formatted = formatToolResult(envelope);
    const total = encodedReplyBytes(formatted, requestId);
    if (total + REPLY_CLOCK_RESERVE_BYTES <= resultMaxBytes) return formatted;
    if (attempt >= READ_FIT_ATTEMPTS || !envelope.ok || start === null) break;
    const page = envelope.result;
    const consumed = page.cursor - start;
    if (!Number.isSafeInteger(consumed) || consumed <= 1) break;
    const mandatory = encodedReplyBytes(
      formatToolResult({
        ...envelope,
        result: {
          ...page,
          data: '',
          renderedText: page.renderedText === null ? null : '',
        },
      }),
      requestId,
    );
    const available = resultMaxBytes - REPLY_CLOCK_RESERVE_BYTES - mandatory;
    if (available <= 0) break;
    const dataCost = Math.max(1, total - mandatory);
    const next = Math.min(
      consumed - 1,
      Math.max(1, Math.floor((consumed * available) / dataCost)),
    );
    maxBytes = next;
    envelope = await read(maxBytes);
  }
  return tooLargeReply(tool, envelope, requestId, resultMaxBytes);
}

export interface OperationToolHandlers {
  io_run(input: {
    session: string;
    requestId: string;
    spec: IoSpec;
    waitMs?: number;
    render?: RenderMode;
    outputBudget?: RunRequest['outputBudget'];
  }): Promise<ToolResult<RunResult>>;
  io_wait(input: {
    session: string;
    operation: string;
    cursor?: WaitCursorInput;
    afterVersion?: number;
    maxWaitMs?: number;
    render?: RenderMode;
    outputBudget?: RunRequest['outputBudget'];
  }): Promise<ToolResult<WaitResult>>;
  io_status(input: {
    session: string;
    operation: string;
  }): Promise<ToolResult<OperationStatus>>;
  io_list(input: {
    session: string;
    cursor?: string;
  }): Promise<ToolResult<ListResult>>;
  io_read(input: {
    session: string;
    selector: StreamSelector;
    cursor?: number | string;
    maxBytes: number;
    decoder: (typeof DECODERS)[number];
    gapCursor?: string;
    render?: RenderMode;
  }): Promise<ToolResult<ReadToolResult>>;
  io_write(input: {
    session: string;
    selector: StreamSelector;
    writeId: string;
    offset: number | string;
    data: string;
    encoding: 'utf8' | 'base64';
  }): Promise<ToolResult<WriteToolResult>>;
  io_close_stdin(input: {
    session: string;
    selector: StreamSelector;
    finalOffset: number | string;
  }): Promise<ToolResult<CloseStdinToolResult>>;
  io_cancel(input: {
    session: string;
    operation: string;
    gracefulMs?: number;
  }): Promise<ToolResult<CancelToolResult>>;
  io_resize(input: {
    session: string;
    operation: string;
    cols: number;
    rows: number;
  }): Promise<ToolResult<TerminalResizeOutcome>>;
  io_interrupt(input: {
    session: string;
    operation: string;
  }): Promise<ToolResult<TerminalInterruptOutcome>>;
  io_deadline_extend(input: {
    session: string;
    operation: string;
    totalMsFromAdmission: number;
  }): Promise<
    ToolResult<{
      deadlineAt: string;
      accepted: boolean;
      effectiveDeadlineAt?: string;
      limitingStageIndices?: number[];
    }>
  >;
  io_explain(input: {
    session: string;
    spec: IoSpec;
  }): Promise<ToolResult<ResolvedPlan>>;
}

function invalid(message: string, dimension: string): OperationError {
  return {
    code: 'ARGUMENT_INVALID',
    phase: 'admission',
    message,
    retryable: false,
    dimension,
  };
}

function overflow(dimension: string): OperationError {
  return {
    code: EXACT_U64_OVERFLOW,
    phase: 'admission',
    message: `${dimension} exceeds the exact unsigned 64-bit input range`,
    retryable: false,
    dimension,
  };
}

function envelope<T>(
  outcome: { ok: true; value: T } | { ok: false; error: OperationError },
  descriptor: SessionDescriptor | null,
): ToolResult<T> {
  return outcome.ok
    ? success(outcome.value, descriptor)
    : failure(outcome.error, descriptor);
}

function validateSelector(value: StreamSelector): OperationError | null {
  const hasOperation = 'operation' in value;
  const hasEndpoint = 'endpointId' in value;
  if (hasOperation === hasEndpoint) {
    return invalid(
      'selector must address exactly one operation or endpoint',
      'selector',
    );
  }
  if (!Number.isSafeInteger(value.streamNumber) || value.streamNumber < 0) {
    return invalid(
      'streamNumber must be an exact non-negative integer',
      'streamNumber',
    );
  }
  if (value.direction !== 'in' && value.direction !== 'out') {
    return invalid('direction must be "in" or "out"', 'direction');
  }
  return null;
}

function decodeData(
  data: string,
  encoding: 'utf8' | 'base64',
): Uint8Array | OperationError {
  if (encoding !== 'utf8' && encoding !== 'base64') {
    return invalid('encoding must be "utf8" or "base64"', 'encoding');
  }
  if (encoding === 'base64' && !/^[A-Za-z0-9+/]*={0,2}$/.test(data)) {
    return invalid('data is not valid base64', 'data');
  }
  return new Uint8Array(
    Buffer.from(data, encoding === 'base64' ? 'base64' : 'utf8'),
  );
}

export function operationToolHandlers(
  services: OperationToolServices,
): OperationToolHandlers {
  const { broker, registry } = services;
  const describe = (session: string): SessionDescriptor | null =>
    registry.describe(session);

  return {
    async io_run(input) {
      const result = await broker.run({
        session: input.session,
        requestId: input.requestId,
        spec: input.spec,
        ...(input.waitMs === undefined ? {} : { waitMs: input.waitMs }),
        ...(input.render === undefined ? {} : { render: input.render }),
        ...(input.outputBudget === undefined
          ? {}
          : { outputBudget: input.outputBudget }),
      });
      return envelope(result, describe(input.session));
    },

    async io_wait(input) {
      const descriptor = describe(input.session);
      let cursor: ByteCursor | undefined;
      if (input.cursor !== undefined) {
        const validated = validateWaitCursor(input.cursor);
        if (!validated.ok) return failure(validated.error, descriptor);
        cursor = validated.cursor;
      }
      const result = await broker.wait({
        session: input.session,
        operation: input.operation,
        ...(cursor === undefined ? {} : { cursor }),
        ...(input.afterVersion === undefined
          ? {}
          : { afterVersion: input.afterVersion }),
        ...(input.maxWaitMs === undefined
          ? {}
          : { maxWaitMs: input.maxWaitMs }),
        ...(input.render === undefined ? {} : { render: input.render }),
        ...(input.outputBudget === undefined
          ? {}
          : { outputBudget: input.outputBudget }),
      });
      return envelope(result, describe(input.session));
    },

    async io_status(input) {
      return envelope(broker.status(input), describe(input.session));
    },

    async io_list(input) {
      return envelope(broker.list(input), describe(input.session));
    },

    async io_read(input) {
      const descriptor = describe(input.session);
      const selectorError = validateSelector(input.selector);
      if (selectorError !== null) {
        return failure(selectorError, descriptor);
      }
      if (!DECODERS.includes(input.decoder)) {
        return failure(
          invalid('decoder is not a supported decoder', 'decoder'),
          descriptor,
        );
      }
      if (input.render !== undefined && !RENDERS.includes(input.render)) {
        return failure(
          invalid('render is not a supported mode', 'render'),
          descriptor,
        );
      }
      const rawCursor = input.cursor ?? 0;
      const cursor = parseExactU64Input(rawCursor);
      if (cursor === null) {
        return failure(
          isExactU64Overflow(rawCursor)
            ? overflow('cursor')
            : invalid('cursor must be an exact non-negative offset', 'cursor'),
          descriptor,
        );
      }
      if (!Number.isSafeInteger(input.maxBytes) || input.maxBytes <= 0) {
        return failure(
          invalid('maxBytes must be a positive exact byte count', 'maxBytes'),
          descriptor,
        );
      }
      const result = await broker.read({
        session: input.session,
        selector: input.selector,
        cursor,
        maxBytes: input.maxBytes,
        decoder: input.decoder,
        ...(input.gapCursor === undefined
          ? {}
          : { gapCursor: input.gapCursor }),
        ...(input.render === undefined ? {} : { render: input.render }),
      });
      return envelope(result, describe(input.session));
    },

    async io_write(input) {
      const descriptor = describe(input.session);
      const selectorError = validateSelector(input.selector);
      if (selectorError !== null) {
        return failure(selectorError, descriptor);
      }
      const offset = parseExactU64Input(input.offset);
      if (offset === null) {
        return failure(
          isExactU64Overflow(input.offset)
            ? overflow('offset')
            : invalid(
                'offset must be an exact non-negative byte count',
                'offset',
              ),
          descriptor,
        );
      }
      const bytes = decodeData(input.data, input.encoding);
      if (!(bytes instanceof Uint8Array)) {
        return failure(bytes, descriptor);
      }
      const result = await broker.write({
        session: input.session,
        selector: input.selector,
        writeId: input.writeId,
        offset,
        bytes,
      });
      return envelope(result, describe(input.session));
    },

    async io_close_stdin(input) {
      const descriptor = describe(input.session);
      const selectorError = validateSelector(input.selector);
      if (selectorError !== null) {
        return failure(selectorError, descriptor);
      }
      const finalOffset = parseExactU64Input(input.finalOffset);
      if (finalOffset === null) {
        return failure(
          isExactU64Overflow(input.finalOffset)
            ? overflow('finalOffset')
            : invalid(
                'finalOffset must be an exact non-negative byte count',
                'finalOffset',
              ),
          descriptor,
        );
      }
      const result = await broker.closeStdin({
        session: input.session,
        selector: input.selector,
        finalOffset,
      });
      return envelope(result, describe(input.session));
    },

    async io_cancel(input) {
      const result = await broker.cancel({
        session: input.session,
        operation: input.operation,
      });
      if (!result.ok) return envelope(result, describe(input.session));
      let status: OperationStatus | null = null;
      const current = await broker.status({
        session: input.session,
        operation: input.operation,
      });
      if (current.ok) status = current.value;
      if (input.gracefulMs !== undefined && input.gracefulMs > 0) {
        const deadline = performance.now() + input.gracefulMs;
        while (status !== null && !status.cleanupComplete) {
          const remaining = deadline - performance.now();
          if (remaining <= 0) break;
          const waited = await broker.wait({
            session: input.session,
            operation: input.operation,
            afterVersion: status.version,
            maxWaitMs: Math.ceil(Math.min(remaining, 250)),
          });
          if (!waited.ok) break;
          status = waited.value.status;
        }
      }
      if (status === null) return envelope(result, describe(input.session));
      return envelope(
        {
          ok: true,
          value: {
            ...result.value,
            cleanup: status.cleanupComplete
              ? status.cleanupCertainty === 'proved'
                ? 'complete'
                : 'uncertain'
              : status.cleanupCertainty === 'uncertain'
                ? 'uncertain'
                : 'pending',
            scope: status.cleanupScope ?? result.value.scope,
          },
        },
        describe(input.session),
      );
    },
    async io_interrupt(input) {
      try {
        const result = await broker.interrupt(input);
        return envelope(result, describe(input.session));
      } catch (cause) {
        return failure(
          {
            code: 'INTERNAL',
            phase: 'running',
            retryable: false,
            certainty: 'uncertain',
            message:
              cause instanceof Error
                ? cause.message
                : 'Terminal interrupt failed.',
          },
          describe(input.session),
        );
      }
    },

    async io_resize(input) {
      if (
        ![input.cols, input.rows].every(
          (value) => Number.isSafeInteger(value) && value >= 1 && value <= 1000,
        )
      )
        return failure(
          invalid(
            'cols and rows must be exact integers from 1 to 1000',
            'terminal',
          ),
          describe(input.session),
        );
      try {
        const result = await broker.resize(input);
        return envelope(result, describe(input.session));
      } catch (cause) {
        return failure(
          {
            code: 'INTERNAL',
            phase: 'running',
            retryable: false,
            certainty: 'uncertain',
            message:
              cause instanceof Error
                ? cause.message
                : 'Terminal resize failed.',
          },
          describe(input.session),
        );
      }
    },

    async io_deadline_extend(input) {
      const descriptor = describe(input.session);
      if (
        !Number.isSafeInteger(input.totalMsFromAdmission) ||
        input.totalMsFromAdmission <= 0
      ) {
        return failure(
          invalid(
            'totalMsFromAdmission must be a positive exact millisecond count',
            'totalMsFromAdmission',
          ),
          descriptor,
        );
      }
      const result = await broker.extendDeadline(input);
      return envelope(result, describe(input.session));
    },

    async io_explain(input) {
      const result = await broker.explain(input);
      return envelope(result, describe(input.session));
    },
  };
}

const selectorSchema = z.object({
  operation: z.string().min(1).optional(),
  endpointId: z.string().min(1).optional(),
  streamNumber: z.number().int().nonnegative(),
  direction: z.enum(['in', 'out']),
});

const cursorSchema = z.union([z.number(), z.string()]);

const readOnly = {
  readOnlyHint: true,
  destructiveHint: false,
  idempotentHint: true,
  openWorldHint: false,
} as const;

export function registerOperationTools(
  server: McpServer,
  services: OperationToolServices,
): void {
  const handlers = operationToolHandlers(services);
  const defaultResultMaxBytes = createDefaultLimits().managed.resultMaxBytes;
  const capFor = (session: string): number =>
    services.resultMaxBytes ??
    services.registry.describe(session)?.limits.managed.resultMaxBytes ??
    defaultResultMaxBytes;
  const bounded = (
    tool: string,
    session: string,
    requestId: JsonRpcId,
    envelope: ToolResult<unknown>,
  ): CallToolResult =>
    boundedToolResult(tool, envelope, requestId, capFor(session));
  const outputBudget =
    (session: string, requestId: JsonRpcId): RunRequest['outputBudget'] =>
    (withoutOutput) =>
      previewEncodedBudget(
        withoutOutput,
        services.registry.describe(session),
        requestId,
        capFor(session),
      );

  server.registerTool(
    'io_run',
    {
      title: 'Run a managed operation',
      description:
        'Admit, launch and observe a managed operation. The initial slice accepts spawn in bytes mode.',
      inputSchema: {
        session: z.string(),
        requestId: z.string(),
        spec: z.unknown(),
        waitMs: z.number().int().positive().optional(),
        render: z.enum(RENDERS).optional(),
      },
      annotations: {
        readOnlyHint: false,
        destructiveHint: false,
        idempotentHint: true,
        openWorldHint: false,
      },
    },
    async (input, extra) =>
      bounded(
        'io_run',
        input.session,
        extra.requestId,
        await handlers.io_run({
          session: input.session,
          requestId: input.requestId,
          spec: input.spec as IoSpec,
          ...(input.waitMs === undefined ? {} : { waitMs: input.waitMs }),
          ...(input.render === undefined ? {} : { render: input.render }),
          outputBudget: outputBudget(input.session, extra.requestId),
        }),
      ),
  );

  server.registerTool(
    'io_wait',
    {
      title: 'Wait for operation change',
      description:
        'Long-poll for changed state or new bytes. Repeated waits without a change return changed:false. After a terminal state, pass afterVersion (the last seen status.version) to wait for cleanup and resolution instead of returning at once.',
      inputSchema: {
        session: z.string(),
        operation: z.string(),
        cursor: z
          .object({
            stdout: cursorSchema.optional(),
            stderr: cursorSchema.optional(),
            terminal: cursorSchema.optional(),
            streams: z
              .record(z.string().regex(/^[1-9][0-9]*$/), cursorSchema)
              .optional(),
          })
          .optional(),
        afterVersion: z.number().int().nonnegative().optional(),
        maxWaitMs: z.number().int().positive().optional(),
        render: z.enum(RENDERS).optional(),
      },
      annotations: readOnly,
    },
    async (input, extra) =>
      bounded(
        'io_wait',
        input.session,
        extra.requestId,
        await handlers.io_wait({
          session: input.session,
          operation: input.operation,
          ...(input.cursor === undefined ? {} : { cursor: input.cursor }),
          ...(input.afterVersion === undefined
            ? {}
            : { afterVersion: input.afterVersion }),
          ...(input.maxWaitMs === undefined
            ? {}
            : { maxWaitMs: input.maxWaitMs }),
          ...(input.render === undefined ? {} : { render: input.render }),
          outputBudget: outputBudget(input.session, extra.requestId),
        }),
      ),
  );

  server.registerTool(
    'io_status',
    {
      title: 'Operation status',
      description:
        'Read the retained operation record. Works without waiting for output or fsync.',
      inputSchema: { session: z.string(), operation: z.string() },
      annotations: readOnly,
    },
    async (input, extra) =>
      bounded(
        'io_status',
        input.session,
        extra.requestId,
        await handlers.io_status(input),
      ),
  );

  server.registerTool(
    'io_list',
    {
      title: 'List operations',
      description:
        'List operations retained by this broker for the session, including terminal ones.',
      inputSchema: { session: z.string(), cursor: z.string().optional() },
      annotations: readOnly,
    },
    async (input, extra) =>
      bounded(
        'io_list',
        input.session,
        extra.requestId,
        await handlers.io_list({
          session: input.session,
          ...(input.cursor === undefined ? {} : { cursor: input.cursor }),
        }),
      ),
  );

  server.registerTool(
    'io_read',
    {
      title: 'Read retained output',
      description:
        'Replay retained output from a byte cursor with an explicit decoder and exact gap records.',
      inputSchema: {
        session: z.string(),
        selector: selectorSchema,
        cursor: cursorSchema.optional(),
        maxBytes: z.number().int().positive(),
        decoder: z.enum(DECODERS),
        gapCursor: z.string().optional(),
        render: z.enum(RENDERS).optional(),
      },
      annotations: readOnly,
    },
    async (input, extra) =>
      boundedRead(
        (maxBytes) =>
          handlers.io_read({
            session: input.session,
            selector: input.selector as StreamSelector,
            maxBytes,
            decoder: input.decoder,
            ...(input.cursor === undefined ? {} : { cursor: input.cursor }),
            ...(input.gapCursor === undefined
              ? {}
              : { gapCursor: input.gapCursor }),
            ...(input.render === undefined ? {} : { render: input.render }),
          }),
        input,
        extra.requestId,
        capFor(input.session),
      ),
  );

  server.registerTool(
    'io_write',
    {
      title: 'Write to managed stdin',
      description:
        'Nonempty contiguous write with an idempotent write ID and exact acknowledgement.',
      inputSchema: {
        session: z.string(),
        selector: selectorSchema,
        writeId: z.string().min(1).max(128),
        offset: cursorSchema,
        data: z.string(),
        encoding: z.enum(['utf8', 'base64']),
      },
      annotations: {
        readOnlyHint: false,
        destructiveHint: false,
        idempotentHint: true,
        openWorldHint: false,
      },
    },
    async (input, extra) =>
      bounded(
        'io_write',
        input.session,
        extra.requestId,
        await handlers.io_write({
          session: input.session,
          selector: input.selector as StreamSelector,
          writeId: input.writeId,
          offset: input.offset,
          data: input.data,
          encoding: input.encoding,
        }),
      ),
  );

  server.registerTool(
    'io_close_stdin',
    {
      title: 'Close managed stdin',
      description:
        'Fence the local input writer at an exact final offset. Not a peer-EOF claim.',
      inputSchema: {
        session: z.string(),
        selector: selectorSchema,
        finalOffset: cursorSchema,
      },
      annotations: {
        readOnlyHint: false,
        destructiveHint: false,
        idempotentHint: true,
        openWorldHint: false,
      },
    },
    async (input, extra) =>
      bounded(
        'io_close_stdin',
        input.session,
        extra.requestId,
        await handlers.io_close_stdin({
          session: input.session,
          selector: input.selector as StreamSelector,
          finalOffset: input.finalOffset,
        }),
      ),
  );

  server.registerTool(
    'io_cancel',
    {
      title: 'Cancel an operation',
      description:
        'Idempotent cancellation request. Acknowledgement is not cleanup completion.',
      inputSchema: { session: z.string(), operation: z.string() },
      annotations: {
        readOnlyHint: false,
        destructiveHint: true,
        idempotentHint: true,
        openWorldHint: false,
      },
    },
    async (input, extra) =>
      bounded(
        'io_cancel',
        input.session,
        extra.requestId,
        await handlers.io_cancel(input),
      ),
  );

  server.registerTool(
    'io_deadline_extend',
    {
      title: 'Extend an operation deadline',
      description:
        'Acknowledged extension as total time from admission. Never revives elapsed work.',
      inputSchema: {
        session: z.string(),
        operation: z.string(),
        totalMsFromAdmission: z.number().int().positive(),
      },
      annotations: {
        readOnlyHint: false,
        destructiveHint: false,
        idempotentHint: true,
        openWorldHint: false,
      },
    },
    async (input, extra) =>
      bounded(
        'io_deadline_extend',
        input.session,
        extra.requestId,
        await handlers.io_deadline_extend(input),
      ),
  );

  server.registerTool(
    'io_resize',
    {
      title: 'Resize a terminal',
      description:
        'Request terminal geometry and report whether it was applied, with the last observed size.',
      inputSchema: {
        session: z.string().min(1),
        operation: z.string().min(1).max(256),
        cols: z.number().int().min(1).max(1000),
        rows: z.number().int().min(1).max(1000),
      },
      annotations: {
        readOnlyHint: false,
        destructiveHint: false,
        idempotentHint: true,
        openWorldHint: false,
      },
    },
    async (input, extra) =>
      bounded(
        'io_resize',
        input.session,
        extra.requestId,
        await handlers.io_resize(input),
      ),
  );
  server.registerTool(
    'io_interrupt',
    {
      title: 'Interrupt a terminal',
      description:
        'Request the terminal interrupt byte for a live terminal and report whether it reached the input lane; the terminal snapshot stays authoritative.',
      inputSchema: {
        session: z.string().min(1),
        operation: z.string().min(1).max(256),
      },
      annotations: {
        readOnlyHint: false,
        destructiveHint: false,
        idempotentHint: false,
        openWorldHint: false,
      },
    },
    async (input, extra) =>
      bounded(
        'io_interrupt',
        input.session,
        extra.requestId,
        await handlers.io_interrupt(input),
      ),
  );

  server.registerTool(
    'io_explain',
    {
      title: 'Explain an operation',
      description:
        'Resolve executable, argv, cwd, environment baseline, budgets and cleanup scope without running anything.',
      inputSchema: { session: z.string(), spec: z.unknown() },
      annotations: readOnly,
    },
    async (input, extra) =>
      bounded(
        'io_explain',
        input.session,
        extra.requestId,
        await handlers.io_explain({
          session: input.session,
          spec: input.spec as IoSpec,
        }),
      ),
  );
}

interface WaitCursorInput {
  stdout?: number | string;
  stderr?: number | string;
  terminal?: number | string;
  streams?: Record<string, number | string>;
}

/**
 * io_wait cursor validation mirrors io_read exactly: every supplied value must
 * parse as an exact unsigned 64-bit offset, overflow is distinguished from a
 * malformed value, and the error names cursor.<key> so the caller knows which
 * stream entry was refused. Nothing is silently dropped: a cursor the caller
 * typed is either applied whole or the wait is refused.
 */
function validateWaitCursor(
  value: WaitCursorInput,
): { ok: true; cursor: ByteCursor } | { ok: false; error: OperationError } {
  const cursor: ByteCursor = {};
  const fail = (
    raw: number | string,
    dimension: string,
  ): { ok: false; error: OperationError } => ({
    ok: false,
    error: isExactU64Overflow(raw)
      ? overflow(dimension)
      : invalid('cursor must be an exact non-negative offset', dimension),
  });
  for (const key of ['stdout', 'stderr', 'terminal'] as const) {
    const raw = value[key];
    if (raw === undefined) continue;
    const parsed = parseExactU64Input(raw);
    if (parsed === null) return fail(raw, `cursor.${key}`);
    cursor[key] = parsed;
  }
  if (value.streams !== undefined) {
    cursor.streams = {};
    for (const [number, raw] of Object.entries(value.streams)) {
      // Exact positive safe integers only, canonical decimal: Number() alone
      // would accept '', '03', '-1' and '1.0', and a digits-only key beyond
      // the safe range either loses precision or exceeds the selectors'
      // stream-number domain, after which the entry is silently dropped or
      // misattributed. Zero is not a stream number.
      if (
        !/^[1-9][0-9]*$/.test(number) ||
        !Number.isSafeInteger(Number(number)) ||
        String(Number(number)) !== number
      )
        return {
          ok: false,
          error: invalid(
            'pipeline stream cursor keys must be exact stream numbers',
            `cursor.streams.${number}`,
          ),
        };
      const parsed = parseExactU64Input(raw);
      if (parsed === null) return fail(raw, `cursor.streams.${number}`);
      cursor.streams[number] = parsed;
    }
  }
  return { ok: true, cursor };
}
