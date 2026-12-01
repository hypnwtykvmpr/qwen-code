/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { CallToolResultSchema } from '@modelcontextprotocol/sdk/types.js';
import { describe, expect, it, vi } from 'vitest';
import type { DrainController } from './drain-contract.js';
import { createDrainControlDispatcher } from './drain-control-dispatch.js';
import {
  drainBodyBudget,
  drainEnvelope,
  formatDrainResult,
  registerDrainTools,
} from './drain-tools.js';
import { stampReply } from './clock-transport.js';
import { formatToolResult } from './mcp-response.js';
import { success } from './response.js';
import type { DrainStatus } from './types.js';

const status: DrainStatus = {
  drainId: 'drain-1',
  requestId: 'r1.1800000000000.00000000000000000000000000000001',
  brokerInstance: 'broker',
  state: 'stopped',
  beganAt: '2027-01-15T08:00:00.000Z',
  deadlineAt: '2027-01-15T08:00:01.000Z',
  onDeadline: 'cancel',
  admission: 'stopped',
  committed: 'none',
  cleanup: {
    complete: false,
    pending: ['op-1'],
    scope: null,
    certainty: 'uncertain',
  },
  remaining: { operations: ['op-1'], nextCursor: 'next', total: 2 },
  resultAt: null,
};
async function harness(resultMaxBytes = 1048576) {
  const result = async () => ({
    ok: true as const,
    value: structuredClone(status),
  });
  const controller: DrainController = {
    begin: vi.fn(result),
    status: vi.fn(result),
    abort: vi.fn(result),
    finish: vi.fn(result),
    resume: vi.fn(result),
    lookup: () => null,
    diagnosticSnapshot: () => ({
      implemented: true,
      active: null,
      retained: 0,
      cap: 16,
    }),
    close: async () => ({ ok: true, value: undefined }),
  };
  const server = new McpServer({ name: 'drain-test', version: '1' });
  registerDrainTools(server, controller, resultMaxBytes);
  const client = new Client({ name: 'drain-test-client', version: '1' });
  const [a, b] = InMemoryTransport.createLinkedPair();
  await server.connect(b);
  await client.connect(a);
  return {
    controller,
    client,
    transport: a,
    dispose: async () => {
      await client.close();
      await server.close();
    },
  };
}

describe('drain control dispatcher', () => {
  const dispatcher = (
    controller: DrainController,
    resultMaxBytes = 1_048_576,
  ) =>
    createDrainControlDispatcher({
      controller,
      resultMaxBytes,
      installationId: 'installation',
      brokerInstance: 'broker',
      retryTimestamp: () => 1_800_000_000_000,
    });
  const okController = (
    lookup: ReturnType<DrainController['lookup']> = null,
  ): DrainController => ({
    begin: vi.fn(async () => ({
      ok: true as const,
      value: structuredClone(status),
    })),
    status: vi.fn(async () => ({
      ok: true as const,
      value: structuredClone(status),
    })),
    abort: vi.fn(async () => ({
      ok: true as const,
      value: structuredClone(status),
    })),
    finish: vi.fn(async () => ({
      ok: true as const,
      value: structuredClone(status),
    })),
    resume: vi.fn(async () => ({
      ok: true as const,
      value: structuredClone(status),
    })),
    lookup: () => lookup,
    diagnosticSnapshot: () => ({
      implemented: true,
      active: null,
      retained: 0,
      cap: 16,
    }),
    close: async () => ({ ok: true, value: undefined }),
  });
  const resultOf = (reply: unknown) =>
    (
      reply as {
        structuredContent: {
          ok: boolean;
          result?: unknown;
          error?: { code: string };
        };
      }
    ).structuredContent;

  it('serves the broker retry identity without touching the drain record', async () => {
    const controller = okController();
    const reply = await dispatcher(controller)({
      id: 7,
      method: 'capabilities',
      params: {},
    });
    expect(resultOf(reply)).toMatchObject({
      ok: true,
      result: {
        retryTimestamp: 1_800_000_000_000,
        installationId: 'installation',
        brokerInstance: 'broker',
      },
    });
    expect(controller.begin).not.toHaveBeenCalled();
  });

  it('keeps the lookup miss as the single missing outcome and the hit as a drain record', async () => {
    const miss = resultOf(
      await dispatcher(okController())({
        id: 1,
        method: 'io_lookup',
        params: { requestId: status.requestId },
      }),
    );
    expect(miss).toMatchObject({
      ok: true,
      result: { lookupKind: 'unknown-or-expired', requestId: status.requestId },
    });
    const hit = resultOf(
      await dispatcher(okController(structuredClone(status)))({
        id: 2,
        method: 'io_lookup',
        params: { requestId: status.requestId },
      }),
    );
    expect(hit).toMatchObject({
      ok: true,
      result: { lookupKind: 'drain', drain: { drainId: status.drainId } },
    });
    const malformed = resultOf(
      await dispatcher(okController())({
        id: 3,
        method: 'io_lookup',
        params: { requestId: 'not-a-request' },
      }),
    );
    expect(malformed).toMatchObject({
      ok: false,
      error: { code: 'ARGUMENT_INVALID' },
    });
  });

  it('refuses an unknown method or extra params before invoking the drain owner', async () => {
    const controller = okController();
    const invoke = dispatcher(controller);
    for (const request of [
      { id: 1, method: 'drain_pause', params: {} },
      {
        id: 2,
        method: 'drain_status',
        params: { drainId: 'drain-1', extra: 1 },
      },
      {
        id: 3,
        method: 'drain_begin',
        params: {
          deadlineMs: 0,
          onDeadline: 'abort',
          requestId: status.requestId,
        },
      },
    ] as const) {
      expect(resultOf(await invoke(request as never))).toMatchObject({
        ok: false,
        error: { code: 'ARGUMENT_INVALID' },
      });
    }
    expect(controller.begin).not.toHaveBeenCalled();
    expect(controller.status).not.toHaveBeenCalled();
  });

  it('forwards the exact begin identity and keeps a refused drain error intact', async () => {
    const controller = okController();
    const params = {
      requestId: status.requestId,
      deadlineMs: 1_000,
      onDeadline: 'cancel' as const,
    };
    const accepted = resultOf(
      await dispatcher(controller)({ id: 4, method: 'drain_begin', params }),
    );
    expect(accepted).toMatchObject({
      ok: true,
      result: { drainId: status.drainId },
    });
    expect(controller.begin).toHaveBeenCalledExactlyOnceWith(params);

    const refusedController = okController();
    refusedController.begin = vi.fn(async () => ({
      ok: false as const,
      error: {
        code: 'DRAIN_ALREADY_ACTIVE' as const,
        phase: 'drain' as const,
        message: 'active',
        retryable: false as const,
        certainty: 'proved' as const,
        retained: null,
        drainId: status.drainId,
        alternatives: [status.drainId],
      },
    }));
    const refused = resultOf(
      await dispatcher(refusedController)({
        id: 5,
        method: 'drain_begin',
        params: { ...params, requestId: status.requestId },
      }),
    );
    expect(refused).toMatchObject({
      ok: false,
      error: {
        code: 'DRAIN_ALREADY_ACTIVE',
        drainId: status.drainId,
        alternatives: [status.drainId],
      },
    });
  });
});

it('registers the five broker controls and forwards exact inputs without a session or ordinary admission', async () => {
  const h = await harness();
  try {
    const tools = await h.client.listTools();
    expect(tools.tools.map((t) => t.name).sort()).toEqual([
      'drain_abort',
      'drain_begin',
      'drain_finish',
      'drain_resume',
      'drain_status',
    ]);
    const calls = [
      [
        'drain_begin',
        'begin',
        { requestId: status.requestId, deadlineMs: 1000, onDeadline: 'cancel' },
      ],
      ['drain_status', 'status', { drainId: status.drainId, cursor: 'next' }],
      ['drain_abort', 'abort', { drainId: status.drainId }],
      [
        'drain_finish',
        'finish',
        { drainId: status.drainId, cancelRemaining: false },
      ],
      ['drain_resume', 'resume', { drainId: status.drainId }],
    ] as const;
    for (const [name, method, args] of calls) {
      const result = await h.client.callTool({ name, arguments: args });
      expect(result.structuredContent).toMatchObject({
        ok: true,
        result: status,
        response: { session: null },
      });
      expect(h.controller[method]).toHaveBeenCalledExactlyOnceWith(args);
    }
  } finally {
    await h.dispose();
  }
});

it('rejects malformed and extra fields before calling a drain owner', async () => {
  const h = await harness();
  try {
    const begin = {
      requestId: status.requestId,
      deadlineMs: 1000,
      onDeadline: 'abort',
    };
    for (const arguments_ of [
      { ...begin, requestId: 'bad' },
      { ...begin, deadlineMs: 0 },
      { ...begin, deadlineMs: 0.5 },
      { ...begin, onDeadline: 'ignore' },
      { ...begin, session: 'foreign' },
    ])
      expect(
        (
          await h.client.callTool({
            name: 'drain_begin',
            arguments: arguments_,
          })
        ).isError,
      ).toBe(true);
    expect(h.controller.begin).not.toHaveBeenCalled();
    expect(
      (
        await h.client.callTool({
          name: 'drain_finish',
          arguments: { drainId: status.drainId },
        })
      ).isError,
    ).toBe(true);
    expect(h.controller.finish).not.toHaveBeenCalled();
  } finally {
    await h.dispose();
  }
});

it('delivers a stale-epoch retained status as structured recovery context and keeps alternatives as IDs', async () => {
  const h = await harness();
  try {
    vi.mocked(h.controller.resume).mockResolvedValueOnce({
      ok: false,
      error: {
        code: 'DRAIN_EPOCH_STALE',
        phase: 'drain',
        message: 'Retained epoch is lookup-only.',
        retryable: false,
        certainty: 'proved',
        drainId: status.drainId,
        alternatives: [status.drainId],
        retained: status,
      },
    });
    const result = await h.client.callTool({
      name: 'drain_resume',
      arguments: { drainId: status.drainId },
    });
    expect(result.isError).toBe(true);
    expect(result.structuredContent).toMatchObject({
      ok: false,
      error: { code: 'DRAIN_EPOCH_STALE', alternatives: ['drain-1'] },
      status,
    });
  } finally {
    await h.dispose();
  }
});

it('detaches retained status and alternatives from owner mutation', () => {
  const retained = structuredClone(status);
  const alternatives = ['drain-1'];
  const result = drainEnvelope({
    ok: false,
    error: {
      code: 'DRAIN_NOT_QUIESCENT',
      phase: 'drain',
      message: 'Pending cleanup.',
      retryable: true,
      certainty: 'uncertain',
      retained,
      alternatives,
    },
  });
  retained.cleanup.pending.length = 0;
  alternatives.push('changed');
  expect(result).toMatchObject({
    ok: false,
    error: { alternatives: ['drain-1'] },
    status: { cleanup: { pending: ['op-1'] } },
  });
});

it('refuses an unfunded metadata envelope before invoking any control', async () => {
  const h = await harness(128);
  try {
    const result = await h.client.callTool({
      name: 'drain_begin',
      arguments: {
        requestId: status.requestId,
        deadlineMs: 1000,
        onDeadline: 'cancel',
      },
    });
    expect(result.structuredContent).toMatchObject({
      ok: false,
      error: {
        code: 'RESPONSE_TOO_LARGE',
        certainty: 'proved',
      },
    });
    expect(h.controller.begin).not.toHaveBeenCalled();
  } finally {
    await h.dispose();
  }
});

it('measures escaped text, structured status and clock metadata jointly without truncating pending IDs', () => {
  const value = structuredClone(status);
  value.cleanup.pending = Array.from(
    { length: 16 },
    (_, i) => `${i}${'\u0001"\\'.repeat(60)}`,
  );
  value.remaining.operations = [...value.cleanup.pending];
  const envelope = success(value);
  const stamped = stampReply({
    jsonrpc: '2.0',
    id: 0,
    result: formatToolResult(envelope),
  });
  if (!('result' in stamped)) throw new Error('Missing result');
  const bytes = Buffer.byteLength(JSON.stringify(stamped));
  const accepted = formatDrainResult(envelope, bytes + 128, value.drainId);
  expect(accepted.structuredContent).toMatchObject({ ok: true, result: value });
  const refused = formatDrainResult(envelope, bytes - 1, value.drainId);
  expect(refused.structuredContent).toMatchObject({
    ok: false,
    error: {
      code: 'RESPONSE_TOO_LARGE',
      drainId: value.drainId,
    },
  });
  expect(refused.structuredContent).not.toHaveProperty('status');
  // Actual accepted output remains inside the conservative reservation for
  // two representations, including the worst-case string escaping.
  const ceiling = 3 * Buffer.byteLength(JSON.stringify(value)) + 4096;
  expect(bytes).toBeLessThanOrEqual(ceiling);
  expect(drainBodyBudget(ceiling)).toBe(
    Buffer.byteLength(JSON.stringify(value)),
  );
});

it('funds the actual SDK JSON-RPC string identity before invoking a control', async () => {
  const h = await harness(8192);
  const correlation = '\u0001"\\'.repeat(4096);
  const previous = h.transport.onmessage;
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    const response = await new Promise<unknown>((resolve, reject) => {
      timer = setTimeout(
        () => reject(new Error('Missing raw RPC reply')),
        2000,
      );
      h.transport.onmessage = (message, extra) => {
        if (
          'id' in message &&
          message.id === correlation &&
          'result' in message
        )
          resolve(message.result);
        else previous?.(message, extra);
      };
      void h.transport
        .send({
          jsonrpc: '2.0',
          id: correlation,
          method: 'tools/call',
          params: {
            name: 'drain_begin',
            arguments: {
              requestId: status.requestId,
              deadlineMs: 1000,
              onDeadline: 'abort',
            },
          },
        })
        .catch(reject);
    });
    expect(
      CallToolResultSchema.parse(response).structuredContent,
    ).toMatchObject({
      ok: false,
      error: { code: 'RESPONSE_TOO_LARGE', certainty: 'proved' },
    });
    expect(h.controller.begin).not.toHaveBeenCalled();
    const final = formatDrainResult(
      success(status),
      8192,
      status.drainId,
      correlation,
    );
    expect(final.structuredContent).toMatchObject({
      ok: false,
      error: { code: 'RESPONSE_TOO_LARGE' },
    });
  } finally {
    clearTimeout(timer);
    h.transport.onmessage = previous;
    await h.dispose();
  }
});
