/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

import type { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import type { CallToolResult } from '@modelcontextprotocol/sdk/types.js';
import { z } from 'zod';

import { formatToolResult } from '../io/mcp-response.js';
import { failure, success } from '../io/response.js';
import type { SessionDescriptor, ToolResult } from '../io/types.js';
import type { SessionRegistry, SessionResult } from './registry.js';

export type SessionRespond = <T>(
  result: SessionResult<T>,
  session: SessionDescriptor | null,
) => ToolResult<T>;

export interface SessionToolOptions {
  registry: SessionRegistry;
  /** Common fresh-response adapter supplied by the coordinator. */
  respond?: SessionRespond;
  /**
   * Shared MCP renderer. Production uses `formatToolResult`; tests inject a
   * silent renderer so they can assert transport behaviour without payloads.
   */
  render?: (envelope: ToolResult<unknown>) => CallToolResult;
}

const GRACE_NOTE =
  'Pass the returned descriptor.handle unchanged. Reset, resume and list return handles for the descriptor generation; retain identity fields for diagnostics.';

function defaultRespond<T>(
  result: SessionResult<T>,
  session: SessionDescriptor | null,
): ToolResult<T> {
  return result.ok
    ? success(result.result, session)
    : failure(result.error, session);
}

/**
 * Register the experimental session and JavaScript tools on a dedicated server.
 * The legacy tool list is untouched: this function is only called by the
 * experimental entry point.
 */
export function registerSessionTools(
  server: McpServer,
  options: SessionToolOptions,
): void {
  const respond = options.respond ?? defaultRespond;
  const render = options.render ?? formatToolResult;
  const { registry } = options;
  const metadata = (handle: string) => registry.describe(handle);

  server.registerTool(
    'session_open',
    {
      title: 'Open a JavaScript session',
      description: `Open an explicit persistent JavaScript session. ${GRACE_NOTE}`,
      annotations: {
        readOnlyHint: false,
        destructiveHint: false,
        idempotentHint: true,
        openWorldHint: false,
      },
      inputSchema: {
        requestId: z.string().min(1),
        cwd: z.string().min(1),
        label: z.string().min(1).max(80).optional(),
        envPatch: z.record(z.string(), z.string().nullable()).optional(),
      },
    },
    async ({ requestId, cwd, label, envPatch }): Promise<CallToolResult> => {
      const result = await registry.open({
        requestId,
        cwd,
        ...(label === undefined ? {} : { label }),
        ...(envPatch === undefined ? {} : { envPatch }),
      });
      return render(respond(result, result.ok ? result.result : null));
    },
  );

  server.registerTool(
    'session_list',
    {
      title: 'List JavaScript sessions',
      description: 'List admitted sessions for this installation.',
      annotations: {
        readOnlyHint: true,
        destructiveHint: false,
        idempotentHint: true,
        openWorldHint: false,
      },
      inputSchema: {
        cursor: z.string().optional(),
        includeClosed: z.boolean().optional(),
      },
    },
    async ({ cursor, includeClosed }): Promise<CallToolResult> => {
      const result = await registry.list({
        ...(cursor === undefined ? {} : { cursor }),
        ...(includeClosed === undefined ? {} : { includeClosed }),
      });
      return render(respond(result, null));
    },
  );

  server.registerTool(
    'session_resume',
    {
      title: 'Resume a session handle',
      description: 'Re-attach an unexpired session handle.',
      annotations: {
        readOnlyHint: true,
        destructiveHint: false,
        idempotentHint: true,
        openWorldHint: false,
      },
      inputSchema: { session: z.string().min(1) },
    },
    async ({ session }): Promise<CallToolResult> => {
      const result = await registry.resume(session);
      // A successful call returns the descriptor it produced. A failure has no
      // returned descriptor, so it reports the recorded version it observed.
      return render(
        respond(result, result.ok ? result.result : metadata(session)),
      );
    },
  );

  server.registerTool(
    'session_update',
    {
      title: 'Update session configuration',
      description:
        'Change the cwd or environment snapshot used by later starts. Running work keeps its own state.',
      annotations: {
        readOnlyHint: false,
        destructiveHint: false,
        idempotentHint: false,
        openWorldHint: false,
      },
      inputSchema: {
        session: z.string().min(1),
        cwd: z.string().min(1).optional(),
        envPatch: z.record(z.string(), z.string().nullable()).optional(),
      },
    },
    async ({ session, cwd, envPatch }): Promise<CallToolResult> => {
      const result = await registry.update(session, {
        ...(cwd === undefined ? {} : { cwd }),
        ...(envPatch === undefined ? {} : { envPatch }),
      });
      return render(
        respond(result, result.ok ? result.result : metadata(session)),
      );
    },
  );

  server.registerTool(
    'session_close',
    {
      title: 'Close a session',
      description:
        'Stop further execution and report cleanup; completed artifacts stay readable.',
      annotations: {
        readOnlyHint: false,
        destructiveHint: true,
        idempotentHint: true,
        openWorldHint: false,
      },
      inputSchema: { session: z.string().min(1) },
    },
    async ({ session }): Promise<CallToolResult> => {
      const result = await registry.close(session);
      return render(respond(result, metadata(session)));
    },
  );

  server.registerTool(
    'js',
    {
      title: 'JavaScript',
      description:
        'Execute JavaScript in the session selected by its opaque handle. Persistent bindings, top-level await and images are preserved.',
      annotations: {
        readOnlyHint: false,
        destructiveHint: true,
        idempotentHint: false,
        openWorldHint: true,
      },
      inputSchema: {
        session: z.string().min(1),
        requestId: z.string().min(1),
        code: z.string().min(1),
        timeout_ms: z.number().int().min(1).optional(),
        title: z.string().min(1).max(80).optional(),
        queueTimeoutMs: z.number().int().min(1).optional(),
      },
    },
    async (
      { session, requestId, code, timeout_ms, title, queueTimeoutMs },
      extra?: { signal?: AbortSignal },
    ): Promise<CallToolResult> => {
      const executing = registry.execute(session, {
        requestId,
        code,
        ...(timeout_ms === undefined ? {} : { timeoutMs: timeout_ms }),
        ...(title === undefined ? {} : { title }),
        ...(queueTimeoutMs === undefined ? {} : { queueTimeoutMs }),
      });
      // The originating MCP cancellation maps to js_cancel for this request
      // only; it never touches other admitted session work.
      const signal = extra?.signal;
      const onAbort = () => {
        void registry.cancel(session, requestId);
      };
      if (signal !== undefined) {
        signal.addEventListener('abort', onAbort, { once: true });
        if (signal.aborted) {
          onAbort();
        }
      }
      try {
        const result = await executing;
        return render(respond(result, metadata(session)));
      } finally {
        if (signal !== undefined) {
          signal.removeEventListener('abort', onAbort);
        }
      }
    },
  );

  server.registerTool(
    'js_reset',
    {
      title: 'Reset a session',
      description:
        'Cancel this session only, replace its kernel and increment its generation.',
      annotations: {
        readOnlyHint: false,
        destructiveHint: true,
        idempotentHint: true,
        openWorldHint: false,
      },
      inputSchema: { session: z.string().min(1) },
    },
    async ({ session }): Promise<CallToolResult> => {
      const result = await registry.reset(session);
      return render(respond(result, metadata(session)));
    },
  );

  server.registerTool(
    'js_status',
    {
      title: 'Evaluation status',
      description: 'Read an evaluation snapshot while its kernel may be busy.',
      annotations: {
        readOnlyHint: true,
        destructiveHint: false,
        idempotentHint: true,
        openWorldHint: false,
      },
      inputSchema: {
        session: z.string().min(1),
        requestId: z.string().min(1),
      },
    },
    async ({ session, requestId }): Promise<CallToolResult> => {
      const result = await registry.status(session, requestId);
      return render(respond(result, metadata(session)));
    },
  );

  server.registerTool(
    'js_cancel',
    {
      title: 'Cancel an evaluation',
      description:
        'Withdraw a queued evaluation or request cancellation of a running one.',
      annotations: {
        readOnlyHint: false,
        destructiveHint: true,
        idempotentHint: true,
        openWorldHint: false,
      },
      inputSchema: {
        session: z.string().min(1),
        requestId: z.string().min(1),
      },
    },
    async ({ session, requestId }): Promise<CallToolResult> => {
      const result = await registry.cancel(session, requestId);
      return render(respond(result, metadata(session)));
    },
  );
}
