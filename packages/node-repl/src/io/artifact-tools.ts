/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Artifact MCP tools.
 *
 * Receipts are opaque handles, never filesystem paths: parsing one cannot grant
 * access to arbitrary data. Every tool is installation-scoped, works without a
 * live session, and returns through the shared tool-result formatter.
 */

import type { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { z } from 'zod';

import { formatToolResult } from './mcp-response.js';
import {
  boundedRead,
  encodedReplyBytes,
  REPLY_CLOCK_RESERVE_BYTES,
} from './operation-tools.js';
import { failure, success } from './response.js';
import type {
  ArtifactReceipt,
  ArtifactView,
  OperationError,
  RenderMode,
  ToolResult,
} from './types.js';
import type {
  CaptureReadRequest,
  OutputReadResult,
  OutputStore,
} from './output-contract.js';
import {
  EXACT_U64_OVERFLOW,
  isExactU64Overflow,
  parseExactU64Input,
} from './validation.js';

const RECEIPT_MAX_LENGTH = 128;
const DECODERS = [
  'utf-8',
  'utf-8-lossy',
  'utf-16le',
  'system-codepage',
  'bytes',
] as const;
const RENDERS = ['raw', 'lines'] as const;
const STATES = [
  'complete',
  'partial',
  'uncertain',
  'released',
  'expired',
] as const;

export type ArtifactToolName =
  | 'io_artifact'
  | 'io_artifact_read'
  | 'io_artifact_export'
  | 'io_artifact_list'
  | 'io_artifact_release';

export interface ArtifactReadToolResult extends OutputReadResult {
  readonly artifact: ArtifactReceipt;
}

export interface ArtifactExportToolResult {
  readonly receiptId: string;
  readonly localPath: string;
  readonly bytes: number;
  readonly digest: ArtifactReceipt['digest'];
}

export interface ArtifactListToolResult {
  readonly artifacts: ArtifactReceipt[];
  readonly nextCursor: string | null;
}

export interface ArtifactReleaseToolResult {
  readonly receiptId: string;
  readonly state: 'released';
  readonly releasedAt: string;
}

export interface ArtifactToolHandlers {
  io_artifact(input: { receipt: string }): Promise<ToolResult<ArtifactView>>;
  io_artifact_read(input: {
    receipt: string;
    cursor?: number | string;
    maxBytes: number;
    decoder: (typeof DECODERS)[number];
    gapCursor?: string;
    render?: RenderMode;
  }): Promise<ToolResult<ArtifactReadToolResult>>;
  io_artifact_export(input: {
    receipt: string;
    destination: string;
    overwrite?: boolean;
    digest?: 'sha-256';
  }): Promise<ToolResult<ArtifactExportToolResult>>;
  io_artifact_list(input: {
    cursor?: string;
    state?: ArtifactReceipt['state'];
  }): Promise<ToolResult<ArtifactListToolResult>>;
  io_artifact_release(input: {
    receipt: string;
  }): Promise<ToolResult<ArtifactReleaseToolResult>>;
}

function invalidReceipt(): OperationError {
  return {
    code: 'ARGUMENT_INVALID',
    phase: 'artifact',
    message: 'receipt must be an opaque artifact handle, not a path',
    retryable: false,
  };
}

function receiptError(receipt: unknown): OperationError | null {
  if (
    typeof receipt !== 'string' ||
    receipt.length === 0 ||
    receipt.length > RECEIPT_MAX_LENGTH ||
    /[\\/\0]/.test(receipt)
  ) {
    return invalidReceipt();
  }
  return null;
}

function internalError(error: unknown): OperationError {
  return {
    code: 'INTERNAL',
    phase: 'artifact',
    message:
      error instanceof Error ? error.message : 'the artifact tool failed',
    retryable: false,
    certainty: 'uncertain',
  };
}

function unwrap<T>(
  outcome: { ok: true; value: T } | { ok: false; error: OperationError },
): ToolResult<T> {
  return outcome.ok ? success(outcome.value) : failure(outcome.error);
}

export function artifactToolHandlers(store: OutputStore): ArtifactToolHandlers {
  return {
    async io_artifact(input) {
      const bad = receiptError(input.receipt);
      if (bad !== null) {
        return failure(bad);
      }
      try {
        return unwrap(await store.artifact(input.receipt));
      } catch (error) {
        return failure(internalError(error));
      }
    },

    async io_artifact_read(input) {
      const bad = receiptError(input.receipt);
      if (bad !== null) {
        return failure(bad);
      }
      if (!DECODERS.includes(input.decoder)) {
        return failure({
          code: 'ARGUMENT_INVALID',
          phase: 'read',
          message: 'decoder is not a supported decoder',
          retryable: false,
        });
      }
      if (input.render !== undefined && !RENDERS.includes(input.render)) {
        return failure({
          code: 'ARGUMENT_INVALID',
          phase: 'read',
          message: 'render is not a supported mode',
          retryable: false,
        });
      }
      const rawCursor = input.cursor ?? 0;
      const cursor = parseExactU64Input(rawCursor);
      if (cursor === null) {
        return failure(
          isExactU64Overflow(rawCursor)
            ? {
                code: EXACT_U64_OVERFLOW,
                phase: 'read',
                message: 'cursor exceeds the exact unsigned 64-bit input range',
                retryable: false,
                dimension: 'cursor',
              }
            : {
                code: 'ARGUMENT_INVALID',
                phase: 'read',
                message: 'cursor must be an exact non-negative byte offset',
                retryable: false,
              },
        );
      }
      if (!Number.isSafeInteger(input.maxBytes) || input.maxBytes <= 0) {
        return failure({
          code: 'ARGUMENT_INVALID',
          phase: 'read',
          message: 'maxBytes must be a positive exact byte count',
          retryable: false,
        });
      }
      const request: CaptureReadRequest & { receipt: string } = {
        receipt: input.receipt,
        cursor,
        maxBytes: input.maxBytes,
        decoder: input.decoder,
        ...(input.gapCursor === undefined
          ? {}
          : { gapCursor: input.gapCursor }),
        ...(input.render === undefined ? {} : { render: input.render }),
      };
      try {
        return unwrap(await store.readArtifact(request));
      } catch (error) {
        return failure(internalError(error));
      }
    },

    async io_artifact_export(input) {
      const bad = receiptError(input.receipt);
      if (bad !== null) {
        return failure(bad);
      }
      if (
        typeof input.destination !== 'string' ||
        input.destination.length === 0
      ) {
        return failure({
          code: 'ARGUMENT_INVALID',
          phase: 'artifact',
          message: 'destination must be a non-empty path',
          retryable: false,
        });
      }
      try {
        return unwrap(
          await store.exportArtifact({
            receipt: input.receipt,
            destination: input.destination,
            ...(input.overwrite === undefined
              ? {}
              : { overwrite: input.overwrite }),
            ...(input.digest === undefined ? {} : { digest: input.digest }),
          }),
        );
      } catch (error) {
        return failure(internalError(error));
      }
    },

    async io_artifact_list(input) {
      if (input.state !== undefined && !STATES.includes(input.state)) {
        return failure({
          code: 'ARGUMENT_INVALID',
          phase: 'artifact',
          message: 'state is not a canonical artifact state',
          retryable: false,
        });
      }
      try {
        return unwrap(
          await store.listArtifacts({
            ...(input.cursor === undefined ? {} : { cursor: input.cursor }),
            ...(input.state === undefined ? {} : { state: input.state }),
          }),
        );
      } catch (error) {
        return failure(internalError(error));
      }
    },

    async io_artifact_release(input) {
      const bad = receiptError(input.receipt);
      if (bad !== null) {
        return failure(bad);
      }
      try {
        return unwrap(await store.releaseArtifact(input.receipt));
      } catch (error) {
        return failure(internalError(error));
      }
    },
  };
}

const receiptSchema = z.string().min(1).max(RECEIPT_MAX_LENGTH);
const cursorSchema = z.union([z.number(), z.string()]);

export function registerArtifactTools(
  server: McpServer,
  store: OutputStore,
  resultMaxBytes: number,
): void {
  const handlers = artifactToolHandlers(store);

  const fits = (
    result: Parameters<typeof encodedReplyBytes>[0],
    requestId: string | number,
  ): boolean =>
    encodedReplyBytes(result, requestId) + REPLY_CLOCK_RESERVE_BYTES <=
    resultMaxBytes;

  /** The smallest explicit refusal; always tiny enough to fit itself. */
  const tooLargeRefusal = (tool: string) =>
    formatToolResult(
      failure({
        code: 'RESPONSE_TOO_LARGE',
        phase: tool === 'io_artifact_read' ? 'read' : 'artifact',
        message: `The ${tool} result cannot be encoded within managed.resultMaxBytes.`,
        retryable: false,
      }),
    );

  /**
   * Effectful oversize reconciliation (io_artifact_export/io_artifact_release):
   * the effect already occurred when a success cannot fit, so the reply says
   * exactly that and names the receipt as the reconciliation handle. It never
   * certifies nonexecution and never suggests io_status.
   */
  const effectOccurredReply = (tool: string, receipt: string) =>
    formatToolResult(
      failure({
        code: 'RESPONSE_TOO_LARGE',
        phase: 'artifact',
        message: `The ${tool} effect completed, but the success reply cannot be encoded within managed.resultMaxBytes. Reconcile with io_artifact using the receipt '${receipt}'.`,
        retryable: false,
        certainty: 'proved',
      }),
    );
  const readOnly = {
    readOnlyHint: true,
    destructiveHint: false,
    idempotentHint: true,
    openWorldHint: false,
  } as const;

  server.registerTool(
    'io_artifact',
    {
      title: 'Read artifact metadata',
      description:
        'Return a managed artifact receipt and a bounded preview without requiring the original session.',
      inputSchema: { receipt: receiptSchema },
      annotations: readOnly,
    },
    async ({ receipt }, extra) => {
      const formatted = formatToolResult(
        await handlers.io_artifact({ receipt }),
      );
      if (!fits(formatted, extra.requestId))
        return tooLargeRefusal('io_artifact');
      return formatted;
    },
  );

  server.registerTool(
    'io_artifact_read',
    {
      title: 'Read artifact bytes',
      description:
        'Replay retained artifact bytes from a cursor with an explicit decoder and exact gap records.',
      inputSchema: {
        receipt: receiptSchema,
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
          handlers.io_artifact_read({
            receipt: input.receipt,
            maxBytes,
            decoder: input.decoder,
            ...(input.cursor === undefined ? {} : { cursor: input.cursor }),
            ...(input.gapCursor === undefined
              ? {}
              : { gapCursor: input.gapCursor }),
            ...(input.render === undefined ? {} : { render: input.render }),
          }),
        {
          maxBytes: input.maxBytes,
          ...(input.cursor === undefined ? {} : { cursor: input.cursor }),
        },
        extra.requestId,
        resultMaxBytes,
        'io_artifact_read',
      ),
  );

  server.registerTool(
    'io_artifact_export',
    {
      title: 'Export artifact bytes',
      description:
        'Copy retained artifact bytes into a caller-chosen file outside managed retention.',
      inputSchema: {
        receipt: receiptSchema,
        destination: z.string().min(1),
        overwrite: z.boolean().optional(),
        digest: z.literal('sha-256').optional(),
      },
      annotations: {
        readOnlyHint: false,
        destructiveHint: false,
        idempotentHint: false,
        openWorldHint: false,
      },
    },
    async (input, extra) => {
      const envelope = await handlers.io_artifact_export({
        receipt: input.receipt,
        destination: input.destination,
        ...(input.overwrite === undefined
          ? {}
          : { overwrite: input.overwrite }),
        ...(input.digest === undefined ? {} : { digest: input.digest }),
      });
      const formatted = formatToolResult(envelope);
      if (fits(formatted, extra.requestId)) return formatted;
      return envelope.ok
        ? effectOccurredReply('io_artifact_export', input.receipt)
        : tooLargeRefusal('io_artifact_export');
    },
  );

  server.registerTool(
    'io_artifact_list',
    {
      title: 'List artifacts',
      description:
        'Page installation-scoped artifact receipts with their retention state.',
      inputSchema: {
        cursor: z.string().optional(),
        state: z.enum(STATES).optional(),
      },
      annotations: readOnly,
    },
    async (input, extra) => {
      const formatted = formatToolResult(
        await handlers.io_artifact_list({
          ...(input.cursor === undefined ? {} : { cursor: input.cursor }),
          ...(input.state === undefined ? {} : { state: input.state }),
        }),
      );
      if (!fits(formatted, extra.requestId))
        return tooLargeRefusal('io_artifact_list');
      return formatted;
    },
  );

  server.registerTool(
    'io_artifact_release',
    {
      title: 'Release an artifact',
      description:
        'Delete verified managed artifact bytes and keep the receipt as an audit tombstone.',
      inputSchema: { receipt: receiptSchema },
      annotations: {
        readOnlyHint: false,
        destructiveHint: true,
        idempotentHint: true,
        openWorldHint: false,
      },
    },
    async ({ receipt }, extra) => {
      const envelope = await handlers.io_artifact_release({ receipt });
      const formatted = formatToolResult(envelope);
      if (fits(formatted, extra.requestId)) return formatted;
      return envelope.ok
        ? effectOccurredReply('io_artifact_release', receipt)
        : tooLargeRefusal('io_artifact_release');
    },
  );
}
