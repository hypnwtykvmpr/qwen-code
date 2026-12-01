import { withSessionHandle } from '../sessions/handles.js';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { describe, expect, it } from 'vitest';

import { pipeToolHandlers, registerPipeTools } from './pipe-tools.js';
import type { EndpointDescriptor, SessionDescriptor } from './types.js';

const owner = {
  hostId: 'h',
  brokerInstance: 'b',
  sessionId: 's',
  generation: 1,
};
const stream = (direction: 'out' | 'in') => ({
  owner,
  workerIncarnation: 'w1',
  operationId: null,
  endpointId: 'ep.1',
  streamNumber: 7,
  kind: 'pipe' as const,
  direction,
  media: 'bytes' as const,
  halfClose: 'unsupported' as const,
  finalOffset: null,
});

function connection(
  overrides: Partial<EndpointDescriptor> = {},
): EndpointDescriptor {
  return {
    endpointId: 'ep.1',
    requestId: 'r1.1700000000000.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
    owner,
    workerIncarnation: 'w1',
    state: 'ready',
    kind: 'pipe-connection',
    listenerId: 'ls.1',
    endpoint: null,
    streams: [stream('out'), stream('in')],
    consumerMode: 'live',
    retainedRange: null,
    capture: null,
    createdAt: '2026-01-01T00:00:00.000Z',
    deadlineAt: null,
    counters: {
      accepted: 0,
      written: 0,
      peerRead: null,
      retained: 0,
      discarded: 0,
    },
    error: null,
    ...overrides,
  };
}

function session(): SessionDescriptor {
  return withSessionHandle({
    hostId: owner.hostId,
    brokerInstance: owner.brokerInstance,
    sessionId: owner.sessionId,
    generation: owner.generation,
    label: null,
    cwd: process.cwd(),
    envBaselineId: 'env',
    configVersion: 1,
    state: 'open',
    backend: {
      broker: { kind: 'typescript', version: 't' },
      kernel: { kind: 'node-persistent', nodeVersion: 'v22' },
      native: {
        kind: 'node-reference',
        version: 't',
        workerIncarnation: 'w1',
        cleanupScope: 'job',
      },
    },
    capabilities: {
      features: {} as SessionDescriptor['capabilities']['features'],
    },
    limits: {} as SessionDescriptor['limits'],
    activeJobs: 0,
    usage: { rssBytes: null, cpuMs: null, openHandles: null },
    protocolVersion: '1.0',
    createdAt: '2026-01-01T00:00:00.000Z',
    lastActivityAt: '2026-01-01T00:00:00.000Z',
    expiresAt: null,
  });
}

function fakePipes(
  options: {
    accept?: () => Promise<unknown>;
    status?: () => Promise<unknown>;
  } = {},
) {
  return {
    accept:
      options.accept ?? (async () => ({ ok: true, result: connection() })),
    status:
      options.status ?? (async () => ({ ok: true, result: connection() })),
    closeListener: async () => ({
      ok: true,
      result: { closed: true, pending: ['connection:ep.1'] },
    }),
    list: () => [connection()],
  };
}

const services = (pipes: unknown) =>
  ({
    pipes: pipes as never,
    registry: { describe: () => session() } as never,
  }) as never;

describe('pipe tools', () => {
  it('keeps metadata and current session when the registry throws', async () => {
    const handlers = pipeToolHandlers(
      services(
        fakePipes({
          accept: async () => {
            throw new Error('held transport failed');
          },
        }),
      ),
    );
    const result = await handlers.io_pipe_accept({
      session: 's',
      listener: 'ls.1',
      requestId: 'request',
    });
    expect(result).toMatchObject({
      ok: false,
      error: { code: 'INTERNAL', certainty: 'uncertain' },
      response: {
        serverTime: expect.any(String),
        session: { owner: { sessionId: 's' } },
      },
    });
  });

  it('distinguishes an exact-ceiling overflow from a malformed final offset', async () => {
    const handlers = pipeToolHandlers(services(fakePipes()));
    const input = {
      session: 's',
      selector: {
        endpointId: 'ep.1',
        streamNumber: 7,
        direction: 'in' as const,
      },
    };
    expect(
      await handlers.io_stream_shutdown({
        ...input,
        finalOffset: '9007199254740991',
      }),
    ).toMatchObject({ ok: false, error: { code: 'CAPABILITY_UNAVAILABLE' } });
    expect(
      await handlers.io_stream_shutdown({
        ...input,
        finalOffset: '9007199254740992',
      }),
    ).toMatchObject({
      ok: false,
      error: { code: 'STREAM_OFFSET_OVERFLOW', dimension: 'finalOffset' },
    });
    expect(
      await handlers.io_stream_shutdown({
        ...input,
        finalOffset: 'not-a-number',
      }),
    ).toMatchObject({ ok: false, error: { code: 'ARGUMENT_INVALID' } });
  });

  it('projects a ready duplex accept with shared identity and session metadata', async () => {
    const handlers = pipeToolHandlers(services(fakePipes()) as never);
    const result = await handlers['io_pipe_accept']({
      session: 's',
      listener: 'ls.1',
      requestId: 'r1.1700000000000.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
    });
    expect(result.ok).toBe(true);
    if (!result.ok) return;
    const value = result.result as {
      streamNumber: number;
      readable: { direction: string };
      writable: { streamNumber: number };
    };
    expect(value.streamNumber).toBe(7);
    expect(value.readable.direction).toBe('out');
    expect(value.writable.streamNumber).toBe(7);
    expect(result.response.session?.owner.sessionId).toBe('s');
  });

  it('returns a bounded uncertainty carrying both identities while opening', async () => {
    const handlers = pipeToolHandlers(
      services(
        fakePipes({
          accept: async () => ({
            ok: true,
            result: connection({ state: 'opening', streams: [] }),
          }),
        }),
      ) as never,
    );
    const result = await handlers['io_pipe_accept']({
      session: 's',
      listener: 'ls.1',
      requestId: 'r1.1700000000000.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
    });
    expect(result.ok).toBe(false);
    if (result.ok) return;
    expect(result.error).toMatchObject({
      code: 'DEADLINE_EXPIRED',
      retryable: true,
    });
    expect(result.error.message).toContain('ep.1');
    expect(result.error.message).toContain('r1.1700000000000');
  });

  it('preserves a failed descriptor error instead of a deadline', async () => {
    const handlers = pipeToolHandlers(
      services(
        fakePipes({
          accept: async () => ({
            ok: true,
            result: connection({
              state: 'failed',
              error: {
                code: 'ENDPOINT_BROKEN',
                phase: 'launch',
                message: 'broken',
                retryable: false,
              },
            }),
          }),
        }),
      ) as never,
    );
    const result = await handlers['io_pipe_accept']({
      session: 's',
      listener: 'ls.1',
      requestId: 'r1.1700000000000.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
    });
    expect(result.ok).toBe(false);
    if (!result.ok) expect(result.error.code).toBe('ENDPOINT_BROKEN');
  });

  it('never simulates shutdown and validates direction/finalOffset', async () => {
    const handlers = pipeToolHandlers(services(fakePipes()) as never);
    const unsupported = await handlers['io_stream_shutdown']({
      session: 's',
      selector: { endpointId: 'ep.1', streamNumber: 7, direction: 'in' },
      finalOffset: 0,
    });
    expect(unsupported.ok).toBe(false);
    if (!unsupported.ok)
      expect(unsupported.error).toMatchObject({
        code: 'CAPABILITY_UNAVAILABLE',
        capability: 'io.pipe.half-close',
      });
    const outDirection = await handlers['io_stream_shutdown']({
      session: 's',
      selector: { endpointId: 'ep.1', streamNumber: 7, direction: 'out' },
      finalOffset: 0,
    });
    expect(outDirection).toMatchObject({
      ok: false,
      error: { code: 'ARGUMENT_INVALID' },
    });
  });

  it('registers real MCP tools that reject nonboolean closeConnections and bad finalOffset', async () => {
    const server = new McpServer({ name: 'pipe-test', version: '1' });
    registerPipeTools(server, services(fakePipes()) as never);
    const client = new Client({ name: 'client', version: '1' });
    const [a, b] = InMemoryTransport.createLinkedPair();
    await server.connect(b);
    await client.connect(a);
    try {
      const names = (await client.listTools()).tools.map((tool) => tool.name);
      expect(names).toEqual(
        expect.arrayContaining([
          'io_pipe_accept',
          'io_listener_close',
          'io_stream_shutdown',
        ]),
      );
      const badBoolean = await client.callTool({
        name: 'io_listener_close',
        arguments: { session: 's', listener: 'ls.1', closeConnections: 'yes' },
      });
      expect(badBoolean.isError).toBe(true);
      const badOffset = await client.callTool({
        name: 'io_stream_shutdown',
        arguments: {
          session: 's',
          selector: { endpointId: 'ep.1', streamNumber: 7, direction: 'in' },
          finalOffset: -1,
        },
      });
      expect(badOffset.isError).toBe(true);
      const closed = await client.callTool({
        name: 'io_listener_close',
        arguments: { session: 's', listener: 'ls.1', closeConnections: true },
      });
      const structured = closed.structuredContent as {
        ok: boolean;
        response: { session: { owner: { sessionId: string } } | null };
      };
      expect(structured.ok).toBe(true);
      expect(structured.response.session?.owner.sessionId).toBe('s');
    } finally {
      await client.close();
      await server.close();
    }
  });
});
