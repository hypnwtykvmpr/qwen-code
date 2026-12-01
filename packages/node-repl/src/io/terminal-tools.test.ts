/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { describe, expect, it, vi } from 'vitest';

import { withSessionHandle } from '../sessions/handles.js';
import { registerEndpointTools } from './endpoint-tools.js';
import { createDefaultLimits } from './limits.js';
import {
  operationToolHandlers,
  registerOperationTools,
} from './operation-tools.js';
import type {
  ManagedOperationBroker,
  OperationRegistry,
} from './operations.js';
import type { SessionDescriptor } from './types.js';

function descriptor(generation: number): SessionDescriptor {
  return withSessionHandle({
    hostId: 'host',
    brokerInstance: 'broker',
    sessionId: 'session',
    generation,
    label: null,
    cwd: process.cwd(),
    envBaselineId: 'baseline',
    configVersion: 1,
    state: 'open',
    backend: {
      broker: { kind: 'typescript', version: 'test' },
      kernel: { kind: 'node-persistent', nodeVersion: process.version },
      native: {
        kind: 'rust',
        version: 'test',
        workerIncarnation: null,
        cleanupScope: 'job',
      },
    },
    capabilities: {
      features: {} as SessionDescriptor['capabilities']['features'],
    },
    limits: createDefaultLimits(),
    activeJobs: 1,
    usage: { rssBytes: null, cpuMs: null, openHandles: null },
    protocolVersion: '1',
    createdAt: '2026-01-01T00:00:00.000Z',
    lastActivityAt: '2026-01-01T00:00:00.000Z',
    expiresAt: null,
  });
}

async function harness() {
  let generation = 1;
  const resize = vi.fn<ManagedOperationBroker['resize']>(async () => ({
    ok: true,
    value: { applied: false, cols: 80, rows: 24 },
  }));
  const closeTerminal = vi.fn<ManagedOperationBroker['closeTerminal']>(
    async () => ({
      ok: true,
      value: {
        closed: false,
        closedDirections: [],
        disposition: 'drained',
        discarded: [],
        pendingCleanup: ['terminal:operation'],
      },
    }),
  );
  const endpointStatus = vi.fn(() => ({
    ok: true,
    value: {
      kind: 'file-source',
      streams: [
        { streamNumber: 7, direction: 'in' },
        { streamNumber: 8, direction: 'out' },
      ],
    },
  }));
  const endpointClose = vi.fn(async () => ({
    ok: true,
    value: { closed: true, disposition: 'drained' },
  }));
  const broker = {
    resize,
    closeTerminal,
    endpointStatus,
    endpointClose,
  } as unknown as ManagedOperationBroker;
  const registry = {
    describe: () => descriptor(generation),
  } as unknown as OperationRegistry;
  const services = { broker, registry };
  const server = new McpServer({ name: 'terminal-tools-test', version: '1' });
  registerOperationTools(server, services);
  registerEndpointTools(server, services);
  const client = new Client({ name: 'terminal-client', version: '1' });
  const [clientTransport, serverTransport] =
    InMemoryTransport.createLinkedPair();
  await server.connect(serverTransport);
  await client.connect(clientTransport);
  return {
    client,
    resize,
    closeTerminal,
    endpointStatus,
    endpointClose,
    services,
    advanceGeneration: () => {
      generation += 1;
    },
    dispose: async () => {
      await client.close();
      await server.close();
    },
  };
}

describe('terminal MCP controls', () => {
  it('reports the observed resize geometry and rejects malformed geometry before dispatch', async () => {
    const h = await harness();
    try {
      expect(
        (await h.client.listTools()).tools.map((tool) => tool.name),
      ).toContain('io_resize');
      for (const cols of [0, 1.5, 1001]) {
        expect(
          (
            await h.client.callTool({
              name: 'io_resize',
              arguments: { session: 's', operation: 'op', cols, rows: 30 },
            })
          ).isError,
        ).toBe(true);
      }
      expect(h.resize).not.toHaveBeenCalled();
      const result = await h.client.callTool({
        name: 'io_resize',
        arguments: { session: 's', operation: 'op', cols: 100, rows: 30 },
      });
      expect(result.structuredContent).toMatchObject({
        ok: true,
        result: { applied: false, cols: 80, rows: 24 },
      });
      expect(h.resize).toHaveBeenCalledExactlyOnceWith({
        session: 's',
        operation: 'op',
        cols: 100,
        rows: 30,
      });
      expect(
        await operationToolHandlers(h.services).io_resize({
          session: 's',
          operation: 'op',
          cols: NaN,
          rows: 24,
        }),
      ).toMatchObject({ ok: false, error: { code: 'ARGUMENT_INVALID' } });
      expect(h.resize).toHaveBeenCalledTimes(1);
    } finally {
      await h.dispose();
    }
  });

  it('keeps the required selector direction while omission requests a whole terminal close', async () => {
    const h = await harness();
    const selector = { operation: 'op', streamNumber: 7, direction: 'out' };
    try {
      const result = await h.client.callTool({
        name: 'io_stream_close',
        arguments: {
          session: 's',
          target: { kind: 'stream', selector },
          drainDeadlineMs: 0,
        },
      });
      expect(h.closeTerminal).toHaveBeenCalledExactlyOnceWith({
        session: 's',
        selector,
        drainDeadlineMs: 0,
      });
      expect(result.structuredContent).toMatchObject({
        ok: true,
        result: { closed: false, pendingCleanup: ['terminal:operation'] },
      });
      const mismatch = await h.client.callTool({
        name: 'io_stream_close',
        arguments: {
          session: 's',
          target: { kind: 'stream', selector },
          direction: 'in',
        },
      });
      expect(mismatch.structuredContent).toMatchObject({
        ok: false,
        error: { code: 'ARGUMENT_INVALID' },
      });
      expect(h.closeTerminal).toHaveBeenCalledTimes(1);
      await h.client.callTool({
        name: 'io_stream_close',
        arguments: {
          session: 's',
          target: { kind: 'stream', selector },
          direction: 'out',
        },
      });
      expect(h.closeTerminal).toHaveBeenLastCalledWith({
        session: 's',
        selector,
        direction: 'out',
      });
      const ambiguous = await h.client.callTool({
        name: 'io_stream_close',
        arguments: {
          session: 's',
          target: {
            kind: 'stream',
            selector: { ...selector, endpointId: 'ep.other' },
          },
        },
      });
      expect(ambiguous.isError).toBe(true);
      expect(h.closeTerminal).toHaveBeenCalledTimes(2);
    } finally {
      await h.dispose();
    }
  });

  it('closes an endpoint and a stream through the shared StreamTarget', async () => {
    const h = await harness();
    try {
      const endpointTarget = await h.client.callTool({
        name: 'io_stream_close',
        arguments: {
          session: 's',
          target: { kind: 'endpoint', endpointId: 'ep.1' },
        },
      });
      expect(h.endpointStatus).toHaveBeenCalledWith({
        session: 's',
        endpointId: 'ep.1',
      });
      expect(h.endpointClose).toHaveBeenCalledWith({
        session: 's',
        endpointId: 'ep.1',
      });
      expect(endpointTarget.structuredContent).toMatchObject({
        ok: true,
        result: {
          closed: true,
          closedDirections: ['in', 'out'],
          disposition: 'drained',
        },
      });

      const streamTarget = await h.client.callTool({
        name: 'io_stream_close',
        arguments: {
          session: 's',
          target: {
            kind: 'stream',
            selector: { endpointId: 'ep.1', streamNumber: 7, direction: 'in' },
          },
        },
      });
      expect(streamTarget.structuredContent).toMatchObject({
        ok: true,
        result: { closed: true, disposition: 'drained' },
      });
      const mismatched = await h.client.callTool({
        name: 'io_stream_close',
        arguments: {
          session: 's',
          target: {
            kind: 'stream',
            selector: { endpointId: 'ep.1', streamNumber: 7, direction: 'in' },
          },
          direction: 'out',
        },
      });
      expect(mismatched.structuredContent).toMatchObject({
        ok: false,
        error: { code: 'ARGUMENT_INVALID' },
      });
    } finally {
      await h.dispose();
    }
  });

  it('keeps broker ownership errors and samples response metadata after the awaited control', async () => {
    const h = await harness();
    try {
      h.resize.mockImplementation(async () => {
        h.advanceGeneration();
        return {
          ok: false,
          error: {
            code: 'SESSION_GENERATION_STALE',
            phase: 'admission',
            message: 'stale',
            retryable: false,
            certainty: 'proved',
          },
        };
      });
      const resized = await h.client.callTool({
        name: 'io_resize',
        arguments: { session: 's', operation: 'op', cols: 100, rows: 30 },
      });
      expect(resized.structuredContent).toMatchObject({
        ok: false,
        error: { code: 'SESSION_GENERATION_STALE' },
        response: { session: { owner: { generation: 2 } } },
      });
      h.closeTerminal.mockImplementation(async () => {
        h.advanceGeneration();
        throw new Error('transport failed');
      });
      const closed = await h.client.callTool({
        name: 'io_stream_close',
        arguments: {
          session: 's',
          target: {
            kind: 'stream',
            selector: { operation: 'op', streamNumber: 7, direction: 'in' },
          },
        },
      });
      expect(closed.structuredContent).toMatchObject({
        ok: false,
        error: { code: 'INTERNAL', certainty: 'uncertain' },
        response: { session: { owner: { generation: 3 } } },
      });
      h.resize.mockImplementation(async () => {
        throw new Error('transport failed');
      });
      const failedResize = await h.client.callTool({
        name: 'io_resize',
        arguments: { session: 's', operation: 'op', cols: 100, rows: 30 },
      });
      expect(failedResize.structuredContent).toMatchObject({
        ok: false,
        error: { code: 'INTERNAL', certainty: 'uncertain' },
        response: { session: { owner: { generation: 3 } } },
      });
    } finally {
      await h.dispose();
    }
  });
});
