/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * managed.resultMaxBytes bounds the ENCODED managed-I/O reply: the JSON-RPC
 * envelope, the structured result, its text copy and the transport-added
 * response metadata (api.md managed limits; ACCEPTANCE TIME-01.2, TIME-01.7).
 * These cases measure exactly what a peer reads: the stamped message the
 * response-clock transport hands to the wire.
 */

import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import type { JSONRPCMessage } from '@modelcontextprotocol/sdk/types.js';
import { afterEach, describe, expect, it } from 'vitest';

import { withSessionHandle } from '../sessions/handles.js';
import { ResponseClockTransport } from './clock-transport.js';
import { createDefaultLimits } from './limits.js';
import { registerOperationTools } from './operation-tools.js';
import type {
  ManagedOperationBroker,
  OperationRegistry,
  ReadToolResult,
} from './operations.js';
import type {
  OperationRef,
  OperationStatus,
  SessionDescriptor,
  ToolResult,
} from './types.js';

const SESSION = 'session-handle';

function descriptor(): SessionDescriptor {
  return withSessionHandle({
    hostId: 'host',
    brokerInstance: 'broker',
    sessionId: 'session',
    generation: 1,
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
    expiresAt: '2026-01-01T01:00:00.000Z',
  });
}

const OPERATION_REF = {
  owner: {
    hostId: 'host',
    brokerInstance: 'broker',
    sessionId: 'session',
    generation: 1,
  },
  workerIncarnation: null,
  operationId: 'op.0123456789abcdef0123456789abcdef',
  requestId: 'r1.1700000000000.0123456789abcdef0123456789abcdef',
  lifetime: 'session',
  state: 'running',
  terminal: null,
} as OperationRef;

/** A large, escaping-heavy output preview: quotes and backslashes double. */
function bigOutput(bytes: number) {
  const text = '"\\x'.repeat(Math.ceil(bytes / 3)).slice(0, bytes);
  return {
    streams: [
      {
        name: 'stdout' as const,
        cursor: bytes,
        text,
        encoding: 'utf8' as const,
        truncated: true,
        disposition: 'partial',
        gaps: null,
        render: 'raw' as const,
        renderedText: null,
        timingCoverage: { state: 'unavailable', reason: 'disabled' },
      },
    ],
    budget: { bytes, estimatedTokens: Math.ceil(bytes / 4) },
  };
}

/** Retained bytes with JSON-escaping characters, replayed from any cursor. */
const SOURCE = Buffer.from('ab"\\\n\u0001'.repeat(20_000), 'utf8');

interface Harness {
  readonly client: Client;
  readonly wire: Array<{ readonly bytes: number; readonly message: unknown }>;
  readonly reads: number[];
  dispose(): Promise<void>;
}

const harnesses: Harness[] = [];
afterEach(async () => {
  for (const h of harnesses.splice(0)) await h.dispose();
});

async function harness(resultMaxBytes: number): Promise<Harness> {
  const reads: number[] = [];
  const status = {
    operationId: OPERATION_REF.operationId,
    state: 'running',
  } as unknown as OperationStatus;
  const broker = {
    async run() {
      return {
        ok: true,
        value: { operation: OPERATION_REF, status, output: bigOutput(60_000) },
      };
    },
    async wait() {
      return {
        ok: true,
        value: {
          status,
          output: bigOutput(60_000),
          cursor: { stdout: 60_000 },
          changed: true,
        },
      };
    },
    status() {
      return { ok: true, value: status };
    },
    async read(input: { cursor: number; maxBytes: number }) {
      reads.push(input.maxBytes);
      const end = Math.min(SOURCE.length, input.cursor + input.maxBytes);
      const value: ReadToolResult = {
        data: SOURCE.subarray(input.cursor, end).toString('utf8'),
        encoding: 'utf8',
        cursor: end,
        gaps: {
          streamNumber: 1,
          direction: 'out',
          ranges: [],
          nextCursor: null,
          truncated: false,
          retainedRanges: 0,
        },
        retained: true,
        truncated: end < SOURCE.length,
        render: 'raw',
        renderedText: null,
        timingCoverage: {
          state: 'unavailable',
          reason: 'disabled',
        } as ReadToolResult['timingCoverage'],
      };
      return { ok: true, value };
    },
  } as unknown as ManagedOperationBroker;
  const registry = {
    describe: () => descriptor(),
  } as unknown as OperationRegistry;
  const server = new McpServer({ name: 'operation-tools-test', version: '1' });
  registerOperationTools(server, { broker, registry, resultMaxBytes });
  const [clientSide, serverSide] = InMemoryTransport.createLinkedPair();
  const wire: Harness['wire'] = [];
  const send = serverSide.send.bind(serverSide);
  serverSide.send = async (message: JSONRPCMessage, options) => {
    const encoded = JSON.stringify(message);
    wire.push({
      bytes: Buffer.byteLength(encoded, 'utf8'),
      message: JSON.parse(encoded),
    });
    return send(message, options);
  };
  await server.connect(new ResponseClockTransport(serverSide));
  const client = new Client({ name: 'operation-tools-client', version: '1' });
  await client.connect(clientSide);
  const h: Harness = {
    client,
    wire,
    reads,
    dispose: async () => {
      await client.close();
      await server.close();
    },
  };
  harnesses.push(h);
  return h;
}

async function call(
  h: Harness,
  name: string,
  args: Record<string, unknown>,
): Promise<{ envelope: ToolResult<unknown>; bytes: number }> {
  const before = h.wire.length;
  const result = await h.client.callTool({ name, arguments: args });
  const replies = h.wire.slice(before);
  expect(replies).toHaveLength(1);
  return {
    envelope: result.structuredContent as unknown as ToolResult<unknown>,
    bytes: replies[0]!.bytes,
  };
}

describe('managed.resultMaxBytes bounds the encoded MCP reply', () => {
  it('pages io_read so the whole stamped reply fits, with progress on every page', async () => {
    const cap = 8_192;
    const h = await harness(cap);
    let cursor = 0;
    const pages: string[] = [];
    while (cursor < 30_000) {
      const { envelope, bytes } = await call(h, 'io_read', {
        session: SESSION,
        selector: {
          operation: OPERATION_REF.operationId,
          streamNumber: 1,
          direction: 'out',
        },
        cursor,
        maxBytes: 65_536,
        decoder: 'utf-8',
      });
      expect(bytes).toBeLessThanOrEqual(cap);
      if (!envelope.ok)
        throw new Error(`io_read refused: ${envelope.error.code}`);
      expect(envelope.response.visibleText.length).toBeGreaterThan(0);
      expect(envelope.response.session?.owner.sessionId).toBe('session');
      const page = envelope.result as ReadToolResult;
      expect(page.cursor).toBeGreaterThan(cursor);
      pages.push(page.data);
      cursor = page.cursor;
    }
    // Pages are exact source prefixes: no byte is skipped or invented.
    expect(pages.join('')).toBe(SOURCE.subarray(0, cursor).toString('utf8'));
    // A useful share of the ceiling carries data, not a degenerate page.
    expect(pages[0]!.length).toBeGreaterThan(cap / 8);
  });

  it('returns RESPONSE_TOO_LARGE for io_read when even the mandatory reply cannot fit', async () => {
    const cap = 600;
    const h = await harness(cap);
    const { envelope, bytes } = await call(h, 'io_read', {
      session: SESSION,
      selector: {
        operation: OPERATION_REF.operationId,
        streamNumber: 1,
        direction: 'out',
      },
      cursor: 0,
      maxBytes: 65_536,
      decoder: 'utf-8',
    });
    expect(envelope.ok).toBe(false);
    if (envelope.ok) return;
    expect(envelope.error).toMatchObject({
      code: 'RESPONSE_TOO_LARGE',
      dimension: 'managed.resultMaxBytes',
      certainty: 'proved',
    });
    // Bounded: never a zero-progress pagination loop.
    expect(h.reads.length).toBeLessThanOrEqual(17);
    expect(bytes).toBeGreaterThan(0);
  });

  it('refuses an io_wait reply that cannot fit, keeping the session context and visible time', async () => {
    const cap = 32_768;
    const h = await harness(cap);
    const { envelope, bytes } = await call(h, 'io_wait', {
      session: SESSION,
      operation: OPERATION_REF.operationId,
      cursor: { stdout: 0 },
      maxWaitMs: 1,
    });
    expect(bytes).toBeLessThanOrEqual(cap);
    expect(envelope.ok).toBe(false);
    if (envelope.ok) return;
    expect(envelope.error.code).toBe('RESPONSE_TOO_LARGE');
    expect(envelope.response.visibleText.length).toBeGreaterThan(0);
    expect(envelope.response.session?.owner.sessionId).toBe('session');
    expect(envelope.response.session?.expiresAt).toBe(
      '2026-01-01T01:00:00.000Z',
    );
  });

  it('refuses an oversized io_run reply as an accepted, possibly started request with its operation reference', async () => {
    const cap = 16_384;
    const h = await harness(cap);
    const { envelope, bytes } = await call(h, 'io_run', {
      session: SESSION,
      requestId: OPERATION_REF.requestId,
      spec: { kind: 'spawn' },
      waitMs: 1,
    });
    expect(bytes).toBeLessThanOrEqual(cap);
    expect(envelope.ok).toBe(false);
    if (envelope.ok) return;
    expect(envelope.error).toMatchObject({
      code: 'RESPONSE_TOO_LARGE',
      certainty: 'uncertain',
    });
    expect((envelope as { operation?: OperationRef }).operation).toEqual(
      OPERATION_REF,
    );
  });

  it('leaves a reply that fits unchanged', async () => {
    const h = await harness(createDefaultLimits().managed.resultMaxBytes);
    const { envelope, bytes } = await call(h, 'io_wait', {
      session: SESSION,
      operation: OPERATION_REF.operationId,
    });
    expect(envelope.ok).toBe(true);
    expect(bytes).toBeGreaterThan(120_000);
  });
});

it('graceful cancel waits on the published operation version while cleanup arrives', async () => {
  let cleanupComplete = false;
  let version = 1;
  const afterVersions: Array<number | undefined> = [];
  const status = () =>
    ({
      cleanupComplete,
      cleanupCertainty: 'proved',
      cleanupScope: 'job',
      terminal: 'cancelled',
      version,
    }) as OperationStatus;
  const broker = {
    async cancel() {
      return {
        ok: true,
        value: {
          requested: true,
          acknowledgedAt: '2026-01-01T00:00:00.000Z',
          cleanup: 'pending',
          scope: 'job',
          discarded: null,
        },
      };
    },
    status() {
      return { ok: true, value: status() };
    },
    async wait(input: { afterVersion?: number }) {
      afterVersions.push(input.afterVersion);
      // A real broker holds the wait until the published version moves; the
      // cleanup itself arrives on an independent timer below, never inside
      // this call, so observing it proves the version-gated wait saw it.
      for (;;) {
        if (version !== input.afterVersion) {
          return {
            ok: true,
            value: { status: status(), cursor: {}, changed: true },
          };
        }
        await new Promise((resolve) => setTimeout(resolve, 1));
      }
    },
  };
  const { operationToolHandlers } = await import('./operation-tools.js');
  const handlers = operationToolHandlers({
    broker: broker as unknown as ManagedOperationBroker,
    registry: { describe: () => null } as unknown as OperationRegistry,
  });
  const deliver = setTimeout(() => {
    cleanupComplete = true;
    version += 1;
  }, 10);
  const reply = await handlers.io_cancel({
    session: SESSION,
    operation: OPERATION_REF.operationId,
    gracefulMs: 40,
  });
  clearTimeout(deliver);
  expect(afterVersions[0]).toBe(1);
  if (!reply.ok) throw new Error(`io_cancel refused: ${reply.error.code}`);
  expect(reply.result).toMatchObject({ cleanup: 'complete', scope: 'job' });
});
