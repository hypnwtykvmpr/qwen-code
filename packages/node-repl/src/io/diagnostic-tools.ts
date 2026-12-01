/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * `io_diagnose`: a bounded, read-only diagnostic bundle.
 *
 * Registration is separate from the server so the root wiring owns the inject-
 * ion points. The tool never starts, resumes, reconciles, expires or releases
 * anything, and it does not record its own read as an operation event.
 */

import type { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { z } from 'zod';

import { formatToolResult } from './mcp-response.js';
import { stampReply } from './clock-transport.js';
import {
  assembleWithinBudget,
  diagnosticRowBound,
  type DiagnosticCollector,
  type DiagnosticSelection,
  type DiagnosticSources,
} from './diagnostics.js';
import { failure, success } from './response.js';
import type { DiagnosticBundle, OperationError, ToolResult } from './types.js';

export interface DiagnosticToolDependencies {
  readonly sources: DiagnosticSources;
  readonly collector: DiagnosticCollector;
}

const HANDLE_MAX_LENGTH = 256;

function tooLarge(): OperationError {
  return {
    code: 'RESPONSE_TOO_LARGE',
    phase: 'read',
    message:
      'the diagnostic bundle does not fit the configured result bound even without detail rows',
    retryable: false,
    certainty: 'proved',
  };
}

export async function diagnose(
  dependencies: DiagnosticToolDependencies,
  input: { readonly session?: string },
): Promise<ToolResult<DiagnosticBundle>> {
  let selection: DiagnosticSelection | null = null;
  if (input.session !== undefined) {
    selection = dependencies.sources.resolveSession(input.session);
    if (!selection.ok) return failure(selection.error, null);
  }

  const generatedAt = dependencies.sources.nowIso();
  const descriptor = selection?.descriptor ?? null;
  const assembled = assembleWithinBudget(
    {
      sources: dependencies.sources,
      collector: dependencies.collector,
      selector: selection === null ? null : selection.selector,
      rowBound: diagnosticRowBound(dependencies.sources.limits.paginationMax),
      generatedAt,
    },
    (bundle) => {
      const stamped = stampReply({
        jsonrpc: '2.0',
        id: 0,
        result: formatToolResult(success(bundle, descriptor)),
      });
      // Include both public representations and transport-added metadata.
      // The JSON-RPC request ID is outside the bounded MCP result.
      return 'result' in stamped
        ? Buffer.byteLength(JSON.stringify(stamped.result), 'utf8')
        : Infinity;
    },
  );

  if (assembled === null) return failure(tooLarge(), descriptor);
  return success(assembled, descriptor);
}

export function registerDiagnosticTools(
  server: McpServer,
  dependencies: DiagnosticToolDependencies,
): void {
  const readOnly = {
    readOnlyHint: true,
    destructiveHint: false,
    idempotentHint: true,
    openWorldHint: false,
  } as const;

  server.registerTool(
    'io_diagnose',
    {
      title: 'Diagnose broker state',
      description:
        'Return a bounded diagnostic bundle of observed sessions, capacity, records, artifacts, native cleanup and recent errors. Read-only: it starts, resumes, reconciles or releases nothing.',
      inputSchema: {
        session: z.string().min(1).max(HANDLE_MAX_LENGTH).optional(),
      },
      annotations: readOnly,
    },
    async ({ session }) =>
      formatToolResult(
        await diagnose(dependencies, session === undefined ? {} : { session }),
      ),
  );
}
