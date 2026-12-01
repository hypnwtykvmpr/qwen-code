/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

import type { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import type { CallToolResult } from '@modelcontextprotocol/sdk/types.js';
import { describe, expect, it, vi } from 'vitest';

import type {
  OperationError,
  SessionDescriptor,
  ToolResult,
} from '../io/types.js';
import type { SessionRegistry } from './registry.js';
import { registerSessionTools } from './tools.js';

type Handler = (
  args: Record<string, unknown>,
  extra?: unknown,
) => Promise<CallToolResult>;

/** The registry fields these tools read; the rest of the class is not used. */
function descriptor(generation: number): SessionDescriptor {
  return {
    handle: 'h.g' + generation.toString(16),
    hostId: 'test-host',
    brokerInstance: 'test-broker',
    sessionId: 's-00000000-0000-7000-8000-000000000000',
    generation,
    state: 'open',
    expiresAt: null,
  } as unknown as SessionDescriptor;
}

function serve(
  stale: SessionDescriptor,
  returned: SessionDescriptor,
  failure?: OperationError,
) {
  const handlers = new Map<string, Handler>();
  const outcome =
    failure === undefined
      ? { ok: true as const, result: returned }
      : { ok: false as const, error: failure };
  const registry = {
    resume: vi.fn(async () => outcome),
    update: vi.fn(async () => outcome),
    describe: vi.fn(() => stale),
  } as unknown as SessionRegistry;
  const envelopes: Array<ToolResult<unknown>> = [];
  registerSessionTools(
    {
      registerTool: (name: string, _config: unknown, handler: unknown) => {
        handlers.set(name, handler as Handler);
      },
    } as unknown as McpServer,
    {
      registry,
      render: (envelope) => {
        envelopes.push(envelope);
        return { content: [] };
      },
    },
  );
  return { handlers, registry, envelopes };
}

describe('session reply metadata', () => {
  it('reports the descriptor the resume returned, without a second read', async () => {
    const { handlers, registry, envelopes } = serve(
      descriptor(1),
      descriptor(2),
    );
    await handlers.get('session_resume')!({ session: 'h.g2' });

    expect(registry.describe).not.toHaveBeenCalled();
    expect(envelopes[0]?.response.session?.owner.generation).toBe(2);
  });

  it('reports the descriptor the update returned, without a second read', async () => {
    const { handlers, registry, envelopes } = serve(
      descriptor(1),
      descriptor(2),
    );
    await handlers.get('session_update')!({ session: 'h.g2', cwd: 'C:\\work' });

    expect(registry.describe).not.toHaveBeenCalled();
    expect(envelopes[0]?.response.session?.owner.generation).toBe(2);
  });

  it('reports the recorded descriptor when resume fails on an expired session', async () => {
    const { handlers, registry, envelopes } = serve(
      descriptor(1),
      descriptor(2),
      {
        code: 'SESSION_EXPIRED',
        phase: 'admission',
        message:
          'The session expired; memoized JavaScript state is not recreated.',
        retryable: false,
      },
    );
    await handlers.get('session_resume')!({ session: 'h.g1' });

    expect(envelopes[0]?.ok).toBe(false);
    expect(registry.describe).toHaveBeenCalledOnce();
    expect(envelopes[0]?.response.session?.owner.generation).toBe(1);
  });
});
