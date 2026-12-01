/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Desktop lease tools. They expose the coordinator's transitions and nothing
 * else; the CUA gate is what enforces a lease on real actions. Every tool
 * resolves the calling session first so the recorded owner is a real handle,
 * not a caller-supplied string.
 */

import type { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { z } from 'zod';

import type { DesktopLeaseCoordinator } from './desktop-lease.js';
import type { SessionRegistry } from '../sessions/registry.js';
import type { DesktopLease, OperationError, ToolResult } from './types.js';
import { failure, success } from './response.js';
import { formatToolResult } from './mcp-response.js';

export interface DesktopToolServices {
  readonly registry: SessionRegistry;
  readonly coordinator: DesktopLeaseCoordinator;
}

function toolError(
  code: OperationError['code'],
  phase: OperationError['phase'],
  message: string,
): OperationError {
  return { code, phase, message, retryable: false };
}

const session = z.string().min(1).max(512);
const leaseId = z.string().min(1).max(128);

const acquireInput = z.object({
  session,
  requestId: z.string().min(1).max(256),
  deadlineMs: z.number().int().nonnegative().max(120_000).optional(),
});
const renewInput = z.object({
  session,
  leaseId,
  aheadMs: z.number().int().positive().max(120_000).optional(),
});
const statusInput = z.object({
  session,
  leaseId: leaseId.optional(),
});
const releaseInput = z.object({
  session,
  leaseId,
  quiesce: z.boolean().optional(),
});
const handoffInput = z.object({
  session,
  leaseId,
  toSession: z.string().min(1).max(512),
  requestId: z.string().min(1).max(256),
});
const pauseInput = z.object({
  session,
  requestId: z.string().min(1).max(256),
  deadlineMs: z.number().int().nonnegative().max(120_000).optional(),
});

export interface DesktopToolHandlers {
  desktop_acquire(
    input: z.infer<typeof acquireInput>,
    signal?: AbortSignal,
  ): Promise<ToolResult<DesktopLease>>;
  desktop_renew(
    input: z.infer<typeof renewInput>,
  ): Promise<ToolResult<DesktopLease>>;
  desktop_status(
    input: z.infer<typeof statusInput>,
  ): Promise<ToolResult<unknown>>;
  desktop_release(
    input: z.infer<typeof releaseInput>,
  ): Promise<ToolResult<unknown>>;
  desktop_handoff(
    input: z.infer<typeof handoffInput>,
  ): Promise<ToolResult<DesktopLease>>;
  desktop_pause(
    input: z.infer<typeof pauseInput>,
  ): Promise<ToolResult<{ pausedAt: string; epoch: string }>>;
}

export function desktopToolHandlers(
  services: DesktopToolServices,
): DesktopToolHandlers {
  const owner = (
    handle: string,
  ):
    | { ok: true; generation: number; sessionId: string }
    | { ok: false; error: OperationError } => {
    const descriptor = services.registry.describe(handle);
    if (descriptor === null)
      return {
        ok: false,
        error: toolError(
          'SESSION_UNKNOWN',
          'admission',
          'No session matches this handle in the current broker.',
        ),
      };
    if (descriptor.state !== 'open')
      return {
        ok: false,
        error: toolError(
          'SESSION_CLOSED',
          'admission',
          'The session is not open.',
        ),
      };
    return {
      ok: true,
      generation: descriptor.generation,
      sessionId: descriptor.sessionId,
    };
  };
  const envelope = <T>(
    result: { ok: boolean; value?: T; error?: OperationError },
    handle: string,
  ): ToolResult<T> =>
    result.ok
      ? success(result.value as T)
      : failure(result.error!, services.registry.describe(handle));
  return {
    async desktop_acquire(input, signal) {
      const parsed = acquireInput.safeParse(input);
      if (!parsed.success)
        return failure(
          toolError(
            'ARGUMENT_INVALID',
            'admission',
            'desktop_acquire input is invalid.',
          ),
        );
      const caller = owner(parsed.data.session);
      if (!caller.ok) return failure(caller.error);
      const descriptor = services.registry.describe(parsed.data.session)!;
      return envelope(
        await services.coordinator.acquire({
          requestId: parsed.data.requestId,
          caller: {
            sessionId: descriptor.sessionId,
            generation: descriptor.generation,
          },
          ...(parsed.data.deadlineMs === undefined
            ? {}
            : { deadlineMs: parsed.data.deadlineMs }),
          ...(signal === undefined ? {} : { signal }),
        }),
        parsed.data.session,
      );
    },
    async desktop_renew(input) {
      const parsed = renewInput.safeParse(input);
      if (!parsed.success)
        return failure(
          toolError(
            'ARGUMENT_INVALID',
            'admission',
            'desktop_renew input is invalid.',
          ),
        );
      const caller = owner(parsed.data.session);
      if (!caller.ok) return failure(caller.error);
      return envelope(
        services.coordinator.renew({
          leaseId: parsed.data.leaseId,
          caller: {
            sessionId: caller.sessionId,
            generation: caller.generation,
          },
          ...(parsed.data.aheadMs === undefined
            ? {}
            : { aheadMs: parsed.data.aheadMs }),
        }),
        parsed.data.session,
      );
    },
    async desktop_status(input) {
      const parsed = statusInput.safeParse(input);
      if (!parsed.success)
        return failure(
          toolError(
            'ARGUMENT_INVALID',
            'admission',
            'desktop_status input is invalid.',
          ),
        );
      const caller = owner(parsed.data.session);
      if (!caller.ok) return failure(caller.error);
      return envelope(
        services.coordinator.status({
          caller: {
            sessionId: caller.sessionId,
            generation: caller.generation,
          },
          ...(parsed.data.leaseId === undefined
            ? {}
            : { leaseId: parsed.data.leaseId }),
        }),
        parsed.data.session,
      );
    },
    async desktop_release(input) {
      const parsed = releaseInput.safeParse(input);
      if (!parsed.success)
        return failure(
          toolError(
            'ARGUMENT_INVALID',
            'admission',
            'desktop_release input is invalid.',
          ),
        );
      const caller = owner(parsed.data.session);
      if (!caller.ok) return failure(caller.error);
      return envelope(
        await services.coordinator.release({
          leaseId: parsed.data.leaseId,
          caller: {
            sessionId: caller.sessionId,
            generation: caller.generation,
          },
          ...(parsed.data.quiesce === undefined
            ? {}
            : { quiesce: parsed.data.quiesce }),
        }),
        parsed.data.session,
      );
    },
    async desktop_handoff(input) {
      const parsed = handoffInput.safeParse(input);
      if (!parsed.success)
        return failure(
          toolError(
            'ARGUMENT_INVALID',
            'admission',
            'desktop_handoff input is invalid.',
          ),
        );
      const caller = owner(parsed.data.session);
      if (!caller.ok) return failure(caller.error);
      const target = owner(parsed.data.toSession);
      if (!target.ok) return failure(target.error);
      return envelope(
        await services.coordinator.handoff({
          leaseId: parsed.data.leaseId,
          caller: {
            sessionId: caller.sessionId,
            generation: caller.generation,
          },
          toSession: target.sessionId,
          toGeneration: target.generation,
          requestId: parsed.data.requestId,
        }),
        parsed.data.session,
      );
    },
    async desktop_pause(input) {
      const parsed = pauseInput.safeParse(input);
      if (!parsed.success)
        return failure(
          toolError(
            'ARGUMENT_INVALID',
            'admission',
            'desktop_pause input is invalid.',
          ),
        );
      const caller = owner(parsed.data.session);
      if (!caller.ok) return failure(caller.error);
      return envelope(
        await services.coordinator.pause({
          requestId: parsed.data.requestId,
          caller: {
            sessionId: caller.sessionId,
            generation: caller.generation,
          },
          ...(parsed.data.deadlineMs === undefined
            ? {}
            : { deadlineMs: parsed.data.deadlineMs }),
        }),
        parsed.data.session,
      );
    },
  };
}

export function registerDesktopTools(
  server: McpServer,
  services: DesktopToolServices,
): void {
  const handlers = desktopToolHandlers(services);
  const mutating = {
    readOnlyHint: false,
    destructiveHint: false,
    idempotentHint: false,
    openWorldHint: false,
  } as const;
  server.registerTool(
    'desktop_acquire',
    {
      title: 'Acquire the desktop lease',
      description:
        'Take the single desktop lease for this broker process. Another holder makes this request busy.',
      inputSchema: acquireInput.shape,
      annotations: mutating,
    },
    async (input, extra) =>
      formatToolResult(await handlers.desktop_acquire(input, extra.signal)),
  );
  server.registerTool(
    'desktop_renew',
    {
      title: 'Renew the desktop lease',
      description:
        'Extend the live desktop lease, at most 120 seconds ahead of now.',
      inputSchema: renewInput.shape,
      annotations: mutating,
    },
    async (input) => formatToolResult(await handlers.desktop_renew(input)),
  );
  server.registerTool(
    'desktop_status',
    {
      title: 'Desktop lease status',
      description:
        'Report the holder, epoch, in-flight action count and capability set without claiming control.',
      inputSchema: statusInput.shape,
      annotations: {
        readOnlyHint: true,
        destructiveHint: false,
        idempotentHint: true,
        openWorldHint: false,
      },
    },
    async (input) => formatToolResult(await handlers.desktop_status(input)),
  );
  server.registerTool(
    'desktop_release',
    {
      title: 'Release the desktop lease',
      description:
        'Release the lease. With actions in flight, quiesce waits boundedly or the release is refused.',
      inputSchema: releaseInput.shape,
      annotations: { ...mutating, destructiveHint: true },
    },
    async (input) => formatToolResult(await handlers.desktop_release(input)),
  );
  server.registerTool(
    'desktop_handoff',
    {
      title: 'Hand the desktop to another session',
      description:
        'Move the lease to another open session only when no action is in flight.',
      inputSchema: handoffInput.shape,
      annotations: { ...mutating, destructiveHint: true },
    },
    async (input) => formatToolResult(await handlers.desktop_handoff(input)),
  );
  server.registerTool(
    'desktop_pause',
    {
      title: 'Pause desktop control',
      description:
        'Return control to the person at this computer: stop admitting actions and bump the epoch.',
      inputSchema: pauseInput.shape,
      annotations: { ...mutating, destructiveHint: true },
    },
    async (input) => formatToolResult(await handlers.desktop_pause(input)),
  );
}
