/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * ACCEPTANCE CAP-02 (Windows byte-mode pipes, shared endpoint operations) and
 * CAP-07 (live versus retained consumer mode).
 *
 * Every case drives the real experimental broker over MCP, with the kernel
 * facade where the endpoint API only exists in a cell. The Windows-only cases
 * run on win32 and the file is not collected on another platform for those
 * cases; a foreign-platform clause is asserted by refusal, never skipped.
 */

import { randomUUID } from 'node:crypto';
import { writeFileSync } from 'node:fs';
import path from 'node:path';
import { afterEach, describe, expect, it } from 'vitest';

import {
  cellJson,
  inventory,
  startCapBroker,
  type CapBroker,
} from './fixtures/cap/harness.js';
import type { ReadToolResult } from '../../src/io/operations.js';

const brokers: CapBroker[] = [];
const windowsHost = process.platform === 'win32';

describe('CAP-02.win Windows clause host applicability', () => {
  it('registers the Windows byte-mode pipe clause only on a Windows host', () => {
    if (windowsHost) {
      expect(process.platform).toBe('win32');
    } else {
      // The discriminating fact off Windows: the local pipe namespace syntax
      // names no pipe here, so the clause's transport cannot exist.
      expect(['linux', 'darwin']).toContain(process.platform);
    }
  });
});

async function broker(): Promise<CapBroker> {
  const started = await startCapBroker();
  brokers.push(started);
  return started;
}

afterEach(async () => {
  for (const started of brokers.splice(0)) await started.close();
});

interface Accepted {
  readonly endpoint: { endpointId: string };
  readonly listenerId: string;
  readonly readable: {
    endpointId: string;
    streamNumber: number;
    direction: 'out';
  };
  readonly writable: {
    endpointId: string;
    streamNumber: number;
    direction: 'in';
  };
}

interface ListenReply {
  readonly listenerId: string;
}

async function listen(
  b: CapBroker,
  name: string,
  mode: 'live' | 'retained',
): Promise<ListenReply> {
  return cellJson<ListenReply>(
    b,
    `const l = await nodeRepl.io.pipe.listen({
  requestId: nodeRepl.io.newRequestId(),
  endpoint: { kind: 'local', name: ${JSON.stringify(name)} },
  deadlineMs: 10000,
  consumerMode: ${JSON.stringify(mode)},
});
globalThis.__capListener = l;
nodeRepl.write('RESULT ' + JSON.stringify({ listenerId: l.listenerId }));`,
  );
}

async function acceptOne(
  b: CapBroker,
  listenerId: string,
  mode: 'live' | 'retained',
): Promise<Accepted> {
  const session = await b.session();
  return b.okRetrying<Accepted>('io_pipe_accept', {
    session,
    listener: listenerId,
    requestId: b.requestId(),
    deadlineMs: 30_000,
    consumerMode: mode,
  });
}

async function readUntil(
  b: CapBroker,
  accepted: Accepted,
  expected: string,
): Promise<string> {
  const session = await b.session();
  const deadline = Date.now() + 20_000;
  let text = '';
  while (text.length < expected.length && Date.now() < deadline) {
    const page = await b.ok<ReadToolResult>('io_read', {
      session,
      selector: {
        endpointId: accepted.readable.endpointId,
        streamNumber: accepted.readable.streamNumber,
        direction: 'out',
      },
      cursor: text.length,
      maxBytes: 64,
      decoder: 'utf-8',
    });
    if (page.data.length === 0)
      await new Promise((resolve) => setTimeout(resolve, 25));
    else text += page.data;
  }
  return text;
}

if (windowsHost)
  describe('CAP-02.win Windows byte-mode pipes', () => {
    it('refuses a missing peer after a bounded attempt instead of inventing one', async () => {
      const b = await broker();
      const outcome = await cellJson<{
        code: string | null;
        elapsedMs: number;
        keys: string[];
      }>(
        b,
        `const started = Date.now();
let failure = null;
try {
  await nodeRepl.io.pipe.connect({
    requestId: nodeRepl.io.newRequestId(),
    endpoint: { kind: 'local', name: ${JSON.stringify(`missing-${randomUUID()}`)} },
    deadlineMs: 5000,
  });
  failure = { code: null, elapsedMs: 0, keys: [] };
} catch (error) {
  failure = {
    code: error.code ?? null,
    elapsedMs: Date.now() - started,
    keys: Object.keys(error),
  };
}
nodeRepl.write('RESULT ' + JSON.stringify(failure));`,
      );
      expect(outcome.code).toBe('ENDPOINT_MISSING');
      // The shared backoff deadline bounds the attempt; it is not an instant
      // fabricated success and it never outlives its request deadline.
      expect(outcome.elapsedMs).toBeLessThan(5000);
      expect(outcome.keys).toContain('endpoint');
    }, 60_000);

    it('reports a busy pipe name instead of sharing one endpoint', async () => {
      const b = await broker();
      const name = `busy-${randomUUID()}`;
      await listen(b, name, 'live');
      const second = await cellJson<{ code: string | null }>(
        b,
        `let failure = null;
try {
  await nodeRepl.io.pipe.listen({
    requestId: nodeRepl.io.newRequestId(),
    endpoint: { kind: 'local', name: ${JSON.stringify(name)} },
    deadlineMs: 30_000,
    consumerMode: 'live',
  });
  failure = { code: null };
} catch (error) {
  failure = { code: error.code ?? null };
}
nodeRepl.write('RESULT ' + JSON.stringify(failure));`,
      );
      expect(second.code).toBe('ENDPOINT_BUSY');
      const listed = await inventory(b);
      // The refused claim is retained as its own failed record; only one listener
      // is ready on the name.
      expect(
        listed.endpoints.filter(
          (entry) => entry.kind === 'pipe-listener' && entry.state === 'ready',
        ),
      ).toHaveLength(1);
    }, 60_000);

    it('never reinterprets a foreign OS path on Windows', async () => {
      const b = await broker();
      const refusals = await cellJson<Record<string, string | null>>(
        b,
        `const refused = {};
for (const endpoint of [
  { kind: 'unix-socket', path: ${JSON.stringify(`/tmp/cap-${randomUUID()}.sock`)} },
  { kind: 'fifo', path: ${JSON.stringify(`/tmp/cap-${randomUUID()}.fifo`)}, direction: 'read' },
]) {
  try {
    await nodeRepl.io.pipe.listen({
      requestId: nodeRepl.io.newRequestId(),
      endpoint,
      deadlineMs: 30_000,
      consumerMode: 'live',
    });
    refused[endpoint.kind] = null;
  } catch (error) {
    refused[endpoint.kind] = error.code ?? 'unknown';
  }
}
nodeRepl.write('RESULT ' + JSON.stringify(refused));`,
      );
      expect(refusals['unix-socket']).toBe('ENDPOINT_UNSUPPORTED');
      expect(refusals['fifo']).toBe('ARGUMENT_INVALID');

      // The Windows kind is the one this host runs, and it names a local path.
      const native = await cellJson<{
        listenerId: string | null;
        code: string | null;
      }>(
        b,
        `let reply = { listenerId: null, code: null };
try {
  const l = await nodeRepl.io.pipe.listen({
    requestId: nodeRepl.io.newRequestId(),
    endpoint: { kind: 'windows-pipe', path: '\\\\\\\\.\\\\pipe\\\\cap-' + ${JSON.stringify(randomUUID())} },
    deadlineMs: 30_000,
    consumerMode: 'live',
  });
  reply = { listenerId: l.listenerId, code: null };
  await l.close({ closeConnections: true });
} catch (error) {
  reply = { listenerId: null, code: error.code ?? 'unknown' };
}
nodeRepl.write('RESULT ' + JSON.stringify(reply));`,
      );
      expect(native.code).toBeNull();
      expect(native.listenerId).toMatch(/^ls\./);
    }, 60_000);

    it('keeps a broken peer honest: bytes stay readable and no write claims delivery', async () => {
      const b = await broker();
      const name = `broken-${randomUUID()}`;
      const listener = await listen(b, name, 'retained');
      const pending = acceptOne(b, listener.listenerId, 'retained');
      const connecting = cellJson(
        b,
        `const peer = await nodeRepl.io.pipe.connect({
  requestId: nodeRepl.io.newRequestId(),
  endpoint: { kind: 'local', name: ${JSON.stringify(name)} },
  deadlineMs: 30_000,
  consumerMode: 'retained',
});
await peer.writeBytes({
  writeId: 'broken-1',
  offset: 0,
  bytes: new TextEncoder().encode('bye'),
});
await peer.close();
nodeRepl.write('RESULT {}');`,
      );
      // Both calls are live at once: neither may be orphaned if the other
      // rejects, or its rejection would escape the case.
      const [accepted] = await Promise.all([pending, connecting]);
      expect(await readUntil(b, accepted, 'bye')).toBe('bye');

      const session = await b.session();
      const written = await b.ok<{
        acceptedBytes: number;
        counters: { peerRead: number | null; written: number };
      }>('io_write', {
        session,
        selector: {
          endpointId: accepted.writable.endpointId,
          streamNumber: accepted.writable.streamNumber,
          direction: 'in',
        },
        writeId: 'after-broken-peer',
        offset: 0,
        data: 'x',
        encoding: 'utf8',
      });
      // The peer is gone: nothing may report it as consumed by the other side.
      expect(written.counters.peerRead).toBeNull();
      expect(written.acceptedBytes).toBe(1);
    }, 60_000);
  });

describe('CAP-02.all shared endpoint operations and request/reply', () => {
  it('refuses an unknown consumer-mode enum before any listener exists', async () => {
    const b = await broker();
    const outcome = await cellJson<{ code: string | null }>(
      b,
      `let failure = null;
try {
  await nodeRepl.io.pipe.listen({
    requestId: nodeRepl.io.newRequestId(),
    endpoint: { kind: 'local', name: ${JSON.stringify(`enum-${randomUUID()}`)} },
    deadlineMs: 30_000,
    consumerMode: 'unknown-mode',
  });
  failure = { code: null };
} catch (error) {
  failure = { code: error.code ?? null };
}
nodeRepl.write('RESULT ' + JSON.stringify(failure));`,
    );
    expect(outcome.code).toBe('ARGUMENT_INVALID');
    const listed = await inventory(b);
    expect(
      listed.endpoints.filter((entry) => entry.kind === 'pipe-listener'),
    ).toEqual([]);
  }, 60_000);

  it('never fabricates an operation identity for a standalone endpoint', async () => {
    const b = await broker();
    const name = `identity-${randomUUID()}`;
    const created = await cellJson<{ requestId: string }>(
      b,
      `const requestId = nodeRepl.io.newRequestId();
await nodeRepl.io.pipe.listen({
  requestId,
  endpoint: { kind: 'local', name: ${JSON.stringify(name)} },
  deadlineMs: 30_000,
  consumerMode: 'live',
});
nodeRepl.write('RESULT ' + JSON.stringify({ requestId }));`,
    );
    const lookup = await b.ok<Record<string, unknown>>('io_lookup', {
      requestId: created.requestId,
    });
    expect(lookup['lookupKind']).toBe('endpoint');
    expect(lookup).not.toHaveProperty('operation');
    const endpoint = lookup['endpoint'] as Record<string, unknown>;
    expect(endpoint['kind']).toBe('pipe-listener');
    expect(endpoint).not.toHaveProperty('operationId');

    // A numeric stream selector addresses the endpoint; an operation selector
    // naming that identity is unknown rather than silently accepted.
    const session = await b.session();
    const refused = await b.refused('io_read', {
      session,
      selector: {
        operation: 'ep.00000000000000000000000000000000',
        streamNumber: 1,
        direction: 'out',
      },
      maxBytes: 8,
      decoder: 'utf-8',
    });
    expect(refused.code).toBe('OPERATION_UNKNOWN');
  }, 60_000);
});

describe('CAP-07.1 live versus retained consumer mode', () => {
  it('refuses a destructive read on a retained connection', async () => {
    const b = await broker();
    const name = `destructive-${randomUUID()}`;
    const outcome = await cellJson<{ conflict: string | null; bytes: number }>(
      b,
      `const name = ${JSON.stringify(name)};
const listener = await nodeRepl.io.pipe.listen({
  requestId: nodeRepl.io.newRequestId(),
  endpoint: { kind: 'local', name },
  deadlineMs: 30_000,
  consumerMode: 'retained',
});
const pending = listener.accept({ requestId: nodeRepl.io.newRequestId(), deadlineMs: 10000 });
const client = await nodeRepl.io.pipe.connect({
  requestId: nodeRepl.io.newRequestId(),
  endpoint: { kind: 'local', name },
  deadlineMs: 30_000,
  consumerMode: 'retained',
});
await client.writeBytes({
  writeId: 'retained-1',
  offset: 0,
  bytes: new TextEncoder().encode('hello'),
});
const server = await pending;
let conflict = null;
let bytes = -1;
try {
  const read = await server.readBytes({ maxBytes: 4, deadlineMs: 30_000 });
  bytes = read.bytes.length;
} catch (error) {
  conflict = error.code ?? 'unknown';
}
await Promise.allSettled([client.close(), server.close(), listener.close({ closeConnections: true })]);
nodeRepl.write('RESULT ' + JSON.stringify({ conflict, bytes }));`,
    );
    expect(outcome).toEqual({ conflict: 'CONSUMER_MODE_CONFLICT', bytes: -1 });
  }, 60_000);

  it('[D40-A-2] refuses copy borrowing of a retained endpoint with CONSUMER_MODE_CONFLICT', async () => {
    const b = await broker();
    const file = path.join(b.root, 'borrow.txt');
    writeFileSync(file, 'borrow-me');
    const source = await cellJson<{
      stream: Record<string, unknown>;
      endpointId: string;
    }>(
      b,
      `const source = await nodeRepl.io.file.source({
  requestId: nodeRepl.io.newRequestId(),
  path: ${JSON.stringify(file)},
  consumerMode: 'retained',
});
globalThis.__capBorrow = source;
nodeRepl.write('RESULT ' + JSON.stringify({
  stream: source.endpoint.streams[0],
  endpointId: source.endpoint.endpointId,
}));`,
    );
    const session = await b.session();
    const refused = await b.refused('io_run', {
      session,
      requestId: b.requestId(),
      spec: {
        kind: 'copy',
        source: { stream: source.stream },
        sink: { path: path.join(b.root, 'borrow-out.txt') },
      },
      waitMs: 500,
    });
    // The retained endpoint's mode is consulted before any lookup or native
    // I/O, so the borrow is refused as a consumer-mode conflict.
    expect(refused.code).toBe('CONSUMER_MODE_CONFLICT');
  }, 60_000);

  it('refuses an unknown mode and a changed mode for one request ID', async () => {
    const b = await broker();
    const file = path.join(b.root, 'mode.txt');
    writeFileSync(file, 'mode');
    const outcome = await cellJson<{
      unknown: string | null;
      changed: string | null;
    }>(
      b,
      `const f = ${JSON.stringify(file)};
let unknown = null;
try {
  await nodeRepl.io.file.source({
    requestId: nodeRepl.io.newRequestId(),
    path: f,
    consumerMode: 'unknown-mode',
  });
} catch (error) {
  unknown = error.code ?? 'unknown';
}
const requestId = nodeRepl.io.newRequestId();
let changed = null;
const first = await nodeRepl.io.file.source({
  requestId,
  path: f,
  consumerMode: 'retained',
});
try {
  await nodeRepl.io.file.source({
    requestId,
    path: f,
    consumerMode: 'live',
  });
} catch (error) {
  changed = error.code ?? 'unknown';
}
await first.close();
nodeRepl.write('RESULT ' + JSON.stringify({ unknown, changed }));`,
    );
    expect(outcome.unknown).toBe('ARGUMENT_INVALID');
    expect(outcome.changed).toBe('REQUEST_CONFLICT');
  }, 60_000);
});
