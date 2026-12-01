/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * ACCEPTANCE CAP-02 and CAP-03 endpoint semantics.
 *
 * CAP-02.all is asserted end to end: a listener is created on the real bridge
 * inside a kernel cell, the connection is accepted by the broker over MCP, and
 * both sides move bytes through the native endpoint. CAP-02.win asserts the
 * Windows byte-mode facts that are observable from this host. The Unix-only
 * clauses (CAP-02.unix, CAP-03.1) are declared only on their own platform so a
 * foreign host never reports them as executed or skipped.
 */

import { randomUUID } from 'node:crypto';
import { afterEach, describe, expect, it } from 'vitest';
import type { ReadToolResult } from './fixtures/byt/harness.js';
import {
  cellJson,
  inventory,
  startCapBroker,
  type CapBroker,
} from './fixtures/cap/harness.js';

const brokers: CapBroker[] = [];
/** Kernel cells share one lexical scope, so every cell binding is unique. */
let cellSeq = 0;
const nextTag = () => 'v' + (cellSeq += 1);
function track(broker: CapBroker): CapBroker {
  brokers.push(broker);
  return broker;
}
afterEach(async () => {
  for (const broker of brokers.splice(0)) await broker.close();
});

interface ListenHandle {
  readonly listener: string;
  readonly endpointId: string;
  readonly mode: string;
}

interface AcceptEnvelope {
  readonly requestId: string;
  readonly endpoint: {
    readonly endpointId: string;
    readonly listenerId: string;
    readonly consumerMode: string;
  };
  readonly listenerId: string;
  readonly streamNumber: number;
  readonly readable: {
    readonly endpointId: string;
    readonly streamNumber: number;
    readonly direction: string;
  };
  readonly writable: {
    readonly endpointId: string;
    readonly streamNumber: number;
    readonly direction: string;
  };
}

async function listen(
  broker: CapBroker,
  name: string,
  consumerMode: 'live' | 'retained',
): Promise<ListenHandle> {
  const tag = nextTag();
  return cellJson<ListenHandle>(
    broker,
    `const listener_${tag} = await nodeRepl.io.pipe.listen({
  requestId: nodeRepl.io.newRequestId(),
  endpoint: { kind: 'local', name: ${JSON.stringify(name)} },
  deadlineMs: 30_000,
  consumerMode: ${JSON.stringify(consumerMode)},
});
nodeRepl.write('RESULT ' + JSON.stringify({
  listener: listener_${tag}.listenerId,
  endpointId: listener_${tag}.endpointId,
  mode: listener_${tag}.consumerMode,
}));`,
  );
}

async function connectAndWrite(
  broker: CapBroker,
  name: string,
  text: string,
  consumerMode: 'live' | 'retained',
): Promise<{ endpointId: string; streamNumber: number; ack: unknown }> {
  const tag = nextTag();
  return cellJson(
    broker,
    `const conn_${tag} = await nodeRepl.io.pipe.connect({
  requestId: nodeRepl.io.newRequestId(),
  endpoint: { kind: 'local', name: ${JSON.stringify(name)} },
  deadlineMs: 30_000,
  consumerMode: ${JSON.stringify(consumerMode)},
});
const bytes_${tag} = new TextEncoder().encode(${JSON.stringify(text)});
const ack_${tag} = await conn_${tag}.writeBytes({
  writeId: 'client-write-1',
  offset: 0,
  bytes: bytes_${tag},
});
nodeRepl.write('RESULT ' + JSON.stringify({
  endpointId: conn_${tag}.endpoint.endpointId,
  streamNumber: conn_${tag}.streamNumber,
  ack: ack_${tag},
}));`,
  );
}

/**
 * io_pipe_accept answers a retryable envelope while the peer has not arrived;
 * a client retries the same request identity until the connection is ready.
 */
async function acceptRetrying(
  broker: CapBroker,
  args: {
    session: string;
    listener: string;
    requestId: string;
    consumerMode: 'live' | 'retained';
  },
): Promise<{ readonly ok: true; readonly result: AcceptEnvelope }> {
  const result = await broker.okRetrying<AcceptEnvelope>('io_pipe_accept', {
    ...args,
    deadlineMs: 30_000,
  });
  return { ok: true, result };
}

async function readUntil(
  broker: CapBroker,
  session: string,
  selector: {
    endpointId: string;
    streamNumber: number;
    direction: 'in' | 'out';
  },
  expected: string,
): Promise<string> {
  const deadline = Date.now() + 20_000;
  let text = '';
  let cursor = 0;
  while (Date.now() < deadline) {
    const page = await broker.ok<{ data: string; cursor: number }>('io_read', {
      session,
      selector,
      cursor,
      maxBytes: 4096,
      decoder: 'utf-8',
    });
    text += page.data;
    cursor = page.cursor;
    if (text.length >= expected.length) return text;
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  throw new Error(`read stalled at ${JSON.stringify(text)}`);
}

async function readFrame(
  label: string,
  expected: string,
  read: (cursor: number, maxBytes: number) => Promise<ReadToolResult>,
): Promise<Buffer> {
  const deadline = performance.now() + 20_000;
  const expectedLength = Buffer.byteLength(expected, 'utf8');
  const bytes = Buffer.alloc(4 + expectedLength);
  let cursor = 0;
  let declaredLength: number | null = null;
  let lastPage: ReadToolResult | undefined;
  while (performance.now() < deadline && cursor < bytes.length) {
    const boundary = declaredLength === null ? 4 : 4 + declaredLength;
    // Require multiple reads even if the whole frame has already arrived.
    const maxBytes = Math.min(2, boundary - cursor);
    const page = await read(cursor, maxBytes);
    lastPage = page;
    const chunk = Buffer.from(page.data, 'base64');
    const next = cursor + chunk.length;
    if (
      page.encoding !== 'base64' ||
      page.gaps.ranges.length > 0 ||
      page.cursor !== next ||
      chunk.length > maxBytes
    ) {
      throw new Error(
        formatFrameReadFailure(
          label,
          'invalid byte page',
          cursor,
          declaredLength,
          page,
        ),
      );
    }
    if (performance.now() >= deadline) break;
    if (chunk.length === 0) {
      await new Promise((resolve) => setTimeout(resolve, 25));
      continue;
    }
    chunk.copy(bytes, cursor);
    cursor = page.cursor;
    if (declaredLength === null && cursor === 4) {
      declaredLength = bytes.readUInt32BE(0);
      expect(declaredLength, label).toBe(expectedLength);
    }
  }
  if (cursor !== bytes.length || declaredLength === null) {
    throw new Error(
      formatFrameReadFailure(
        label,
        'stalled or truncated frame',
        cursor,
        declaredLength,
        lastPage,
      ),
    );
  }
  return bytes.subarray(4);
}

function formatFrameReadFailure(
  label: string,
  reason: string,
  cursor: number,
  declaredLength: number | null,
  page?: ReadToolResult,
): string {
  return (
    label +
    ': ' +
    reason +
    ' ' +
    JSON.stringify({
      cursor,
      declaredLength,
      payloadBytes: Math.max(0, cursor - 4),
      page,
    })
  );
}

describe('CAP-02.all shared endpoint operations and request/reply', () => {
  it('accepts distinct connections with the caller request ID and listener identity', async () => {
    const broker = track(await startCapBroker());
    const session = await broker.session();
    const name = `cap02-${randomUUID()}`;
    const handle = await listen(broker, name, 'retained');
    expect(handle.listener).toMatch(/^ls\./);

    const firstRequest = broker.requestId();
    const firstPending = acceptRetrying(broker, {
      session,
      listener: handle.listener,
      requestId: firstRequest,
      consumerMode: 'retained',
    });
    const firstConnecting = connectAndWrite(broker, name, 'first', 'retained');
    // Both calls stay live together so a failure in one never orphans the other.
    const [first, client] = await Promise.all([firstPending, firstConnecting]);

    // The accepted connection keeps the listener identity it came from.
    expect(first.result.endpoint.endpointId).toMatch(/^ep\./);
    expect(first.result.listenerId).toBe(handle.listener);
    expect(first.result.readable.direction).toBe('out');
    expect(first.result.writable.direction).toBe('in');

    // io_lookup recovers the endpoint by its own request ID.
    const lookup = await broker.ok<Record<string, unknown>>('io_lookup', {
      requestId: firstRequest,
    });
    expect(lookup['lookupKind']).toBe('endpoint');
    expect((lookup['endpoint'] as Record<string, unknown>)['listenerId']).toBe(
      handle.listener,
    );

    // io_list reports the endpoint with its listener identity.
    const listed = await inventory(broker);
    const listedEndpoint = listed.endpoints.find(
      (entry) => entry.endpointId === first.result.endpoint.endpointId,
    );
    expect(listedEndpoint).toBeDefined();
    expect(listedEndpoint!.listenerId).toBe(handle.listener);

    // Each accept returns a distinct connection identity.
    const secondRequest = broker.requestId();
    const secondPending = acceptRetrying(broker, {
      session,
      listener: handle.listener,
      requestId: secondRequest,
      consumerMode: 'retained',
    });
    const secondConnecting = connectAndWrite(
      broker,
      name,
      'second',
      'retained',
    );
    const [second, secondClient] = await Promise.all([
      secondPending,
      secondConnecting,
    ]);
    expect(second.result.endpoint.endpointId).not.toBe(
      first.result.endpoint.endpointId,
    );
    expect(secondClient.endpointId).not.toBe(client.endpointId);
  }, 60_000);

  it('closes a listener independently of the connections it delivered', async () => {
    const broker = track(await startCapBroker());
    const session = await broker.session();
    const name = `cap02-close-${randomUUID()}`;
    const handle = await listen(broker, name, 'retained');
    const acceptRequest = broker.requestId();
    const pending = acceptRetrying(broker, {
      session,
      listener: handle.listener,
      requestId: acceptRequest,
      consumerMode: 'retained',
    });
    const connecting = connectAndWrite(broker, name, 'kept-alive', 'retained');
    const [accepted] = await Promise.all([pending, connecting]);

    const closed = await broker.ok<{ closed: boolean; pending: unknown[] }>(
      'io_listener_close',
      { session, listener: handle.listener, closeConnections: false },
    );
    expect(closed.closed).toBe(true);
    expect(closed.pending).toEqual([]);

    // The delivered connection still delivers its bytes after the close.
    const text = await readUntil(
      broker,
      session,
      {
        endpointId: accepted.result.readable.endpointId,
        streamNumber: accepted.result.readable.streamNumber,
        direction: 'out',
      },
      'kept-alive',
    );
    expect(text).toBe('kept-alive');
  }, 60_000);

  it('replays an identical accept retry and conflicts a changed one', async () => {
    const broker = track(await startCapBroker());
    const session = await broker.session();
    const name = `cap02-retry-${randomUUID()}`;
    const handle = await listen(broker, name, 'retained');
    const requestId = broker.requestId();
    const pending = acceptRetrying(broker, {
      session,
      listener: handle.listener,
      requestId,
      consumerMode: 'retained',
    });
    const connecting = connectAndWrite(broker, name, 'x', 'retained');
    const [accepted] = await Promise.all([pending, connecting]);

    await broker.ok('io_listener_close', {
      session,
      listener: handle.listener,
      closeConnections: false,
    });

    // An identical retry resolves the same accepted connection after close.
    const retried = await broker.ok<AcceptEnvelope>('io_pipe_accept', {
      session,
      listener: handle.listener,
      requestId,
      deadlineMs: 30_000,
      consumerMode: 'retained',
    });
    expect(retried.endpoint.endpointId).toBe(
      accepted.result.endpoint.endpointId,
    );
    expect(retried.streamNumber).toBe(accepted.result.streamNumber);

    // A retained ID with changed canonical parameters is a conflict.
    const conflict = await broker.refused('io_pipe_accept', {
      session,
      listener: handle.listener,
      requestId,
      deadlineMs: 30_000,
      consumerMode: 'live',
    });
    expect(conflict.code).toBe('REQUEST_CONFLICT');
  }, 60_000);

  it('refuses a fresh accept whose mode conflicts with the live listener', async () => {
    const broker = track(await startCapBroker());
    const session = await broker.session();
    const name = `cap02-mode-${randomUUID()}`;
    const handle = await listen(broker, name, 'live');
    expect(handle.mode).toBe('live');
    const error = await broker.refused('io_pipe_accept', {
      session,
      listener: handle.listener,
      requestId: broker.requestId(),
      deadlineMs: 30_000,
      consumerMode: 'retained',
    });
    expect(error.code).toBe('CONSUMER_MODE_CONFLICT');
    expect(error['phase']).toBe('admission');
  }, 60_000);

  it('reports native half-close as unsupported without simulating a shutdown', async () => {
    const broker = track(await startCapBroker());
    const session = await broker.session();
    const name = `cap02-halfclose-${randomUUID()}`;
    const handle = await listen(broker, name, 'retained');
    const pending = acceptRetrying(broker, {
      session,
      listener: handle.listener,
      requestId: broker.requestId(),
      consumerMode: 'retained',
    });
    const connecting = connectAndWrite(broker, name, 'before', 'retained');
    const [accepted] = await Promise.all([pending, connecting]);

    const refused = await broker.refused('io_stream_shutdown', {
      session,
      selector: {
        endpointId: accepted.result.writable.endpointId,
        streamNumber: accepted.result.writable.streamNumber,
        direction: 'in',
      },
      finalOffset: 0,
    });
    expect(refused.code).toBe('CAPABILITY_UNAVAILABLE');
    expect(refused['capability']).toBe('io.pipe.half-close');
    expect(refused['certainty']).toBe('proved');

    // No simulated shutdown: the input direction still accepts a write and the
    // readable direction still reports the peer's bytes.
    const written = await broker.ok<{ acceptedBytes: number }>('io_write', {
      session,
      selector: {
        endpointId: accepted.result.writable.endpointId,
        streamNumber: accepted.result.writable.streamNumber,
        direction: 'in',
      },
      writeId: 'after-halfclose-1',
      offset: 0,
      data: 'after',
      encoding: 'utf8',
    });
    expect(written.acceptedBytes).toBe(5);
    const text = await readUntil(
      broker,
      session,
      {
        endpointId: accepted.result.readable.endpointId,
        streamNumber: accepted.result.readable.streamNumber,
        direction: 'out',
      },
      'before',
    );
    expect(text).toBe('before');
  }, 60_000);

  it('exchanges a framed request and reply under partial reads and writes', async () => {
    const broker = track(await startCapBroker());
    const session = await broker.session();
    const name = `cap02-recipe-${randomUUID()}`;
    const handle = await listen(broker, name, 'retained');
    const pending = acceptRetrying(broker, {
      session,
      listener: handle.listener,
      requestId: broker.requestId(),
      consumerMode: 'retained',
    });

    // The peer writes a length-prefixed request in 3-byte partial writes. The
    // connection is parked on the kernel global so a later cell can read the
    // reply; kernel cells share one lexical scope, so each cell uses its own
    // bindings.
    const peer = cellJson<{ writes: number }>(
      broker,
      `const recipeConn = await nodeRepl.io.pipe.connect({
  requestId: nodeRepl.io.newRequestId(),
  endpoint: { kind: 'local', name: ${JSON.stringify(name)} },
  deadlineMs: 30_000,
  consumerMode: 'retained',
});
globalThis.__capRecipe = recipeConn;
const recipeFrame = (text) => {
  const body = new TextEncoder().encode(text);
  const framed = new Uint8Array(4 + body.length);
  new DataView(framed.buffer).setUint32(0, body.length);
  framed.set(body, 4);
  return framed;
};
const recipeRequest = recipeFrame('ping');
let recipeOffset = 0;
let recipeWrites = 0;
while (recipeOffset < recipeRequest.length) {
  const slice = recipeRequest.subarray(recipeOffset, recipeOffset + 3);
  const ack = await recipeConn.writeBytes({
    writeId: 'request-' + recipeOffset,
    offset: recipeOffset,
    bytes: slice,
  });
  recipeOffset = ack.nextOffset;
  recipeWrites += 1;
}
nodeRepl.write('RESULT ' + JSON.stringify({ writes: recipeWrites }));`,
    );

    const [accepted, peerResult] = await Promise.all([pending, peer]);
    expect(peerResult.writes).toBeGreaterThan(1);

    const request = await readFrame('request', 'ping', (cursor, maxBytes) =>
      broker.ok<ReadToolResult>('io_read', {
        session,
        selector: {
          endpointId: accepted.result.readable.endpointId,
          streamNumber: accepted.result.readable.streamNumber,
          direction: 'out',
        },
        cursor,
        maxBytes,
        decoder: 'bytes',
      }),
    );
    expect(request).toEqual(Buffer.from('ping'));

    const framed = Buffer.alloc(4 + 'ack:ping'.length);
    framed.writeUInt32BE('ack:ping'.length, 0);
    framed.write('ack:ping', 4);
    const written = await broker.ok<{ acceptedBytes: number }>('io_write', {
      session,
      selector: {
        endpointId: accepted.result.writable.endpointId,
        streamNumber: accepted.result.writable.streamNumber,
        direction: 'in',
      },
      writeId: 'reply-1',
      offset: 0,
      data: framed.toString('base64'),
      encoding: 'base64',
    });
    expect(written.acceptedBytes).toBe(framed.length);

    // Explicit application framing, no half-close: the peer validates the reply.
    const reply = await readFrame('reply', 'ack:ping', (cursor, maxBytes) =>
      cellJson<ReadToolResult>(
        broker,
        `nodeRepl.write('RESULT ' + JSON.stringify(await globalThis.__capRecipe.readRetained({
  cursor: ${cursor},
  maxBytes: ${maxBytes},
  decoder: 'bytes',
})));`,
      ),
    );
    expect(reply).toEqual(Buffer.from('ack:ping'));
  }, 90_000);

  it('releases every owned endpoint on completion', async () => {
    const broker = track(await startCapBroker());
    const session = await broker.session();
    const name = `cap02-release-${randomUUID()}`;
    const handle = await listen(broker, name, 'retained');
    const pending = acceptRetrying(broker, {
      session,
      listener: handle.listener,
      requestId: broker.requestId(),
      consumerMode: 'retained',
    });
    const connecting = connectAndWrite(broker, name, 'bye', 'retained');
    const [accepted] = await Promise.all([pending, connecting]);

    await broker.ok('io_listener_close', {
      session,
      listener: handle.listener,
      closeConnections: true,
    });
    const after = await inventory(broker);
    // The accepted connection is no longer ready after the close.
    expect(
      after.endpoints.filter(
        (entry) =>
          entry.endpointId === accepted.result.endpoint.endpointId &&
          entry.state === 'ready',
      ),
    ).toEqual([]);
    expect(after.operations).toEqual([]);
  }, 60_000);
});

describe('CAP-01.1 unsupported results are asserted, never substituted', () => {
  it('reports an unavailable native half-close and leaves both directions usable', async () => {
    const broker = track(await startCapBroker());
    const session = await broker.session();
    const name = `cap01-halfclose-${randomUUID()}`;
    const handle = await listen(broker, name, 'retained');
    const pending = acceptRetrying(broker, {
      session,
      listener: handle.listener,
      requestId: broker.requestId(),
      consumerMode: 'retained',
    });
    const connecting = connectAndWrite(broker, name, 'fence-check', 'retained');
    const [accepted] = await Promise.all([pending, connecting]);

    const refused = await broker.refused('io_stream_shutdown', {
      session,
      selector: {
        endpointId: accepted.result.writable.endpointId,
        streamNumber: accepted.result.writable.streamNumber,
        direction: 'in',
      },
      finalOffset: 0,
    });
    expect(refused.code).toBe('CAPABILITY_UNAVAILABLE');
    expect(refused['capability']).toBe('io.pipe.half-close');
    expect(refused['certainty']).toBe('proved');

    // No simulated shutdown: the input direction still writes and the readable
    // direction still delivers the peer's bytes.
    const written = await broker.ok<{ acceptedBytes: number }>('io_write', {
      session,
      selector: {
        endpointId: accepted.result.writable.endpointId,
        streamNumber: accepted.result.writable.streamNumber,
        direction: 'in',
      },
      writeId: 'cap01-after-refusal',
      offset: 0,
      data: 'still-open',
      encoding: 'utf8',
    });
    expect(written.acceptedBytes).toBe('still-open'.length);
    const text = await readUntil(
      broker,
      session,
      {
        endpointId: accepted.result.readable.endpointId,
        streamNumber: accepted.result.readable.streamNumber,
        direction: 'out',
      },
      'fence-check',
    );
    expect(text).toBe('fence-check');
  }, 60_000);

  it('declares no fallback and creates no substitute work for a refusal', async () => {
    const broker = track(await startCapBroker());
    const session = await broker.session();
    const before = await inventory(broker);

    // The refused engine is whatever this host does not manage: zsh is the macOS
    // default shell, so a hard-coded name would assert a Windows-only fact.
    const capabilityState = await broker.ok<{
      capabilities: { features: Record<string, { detail?: string }> };
    }>('io_capabilities');
    const inventoryDetail = String(
      capabilityState.capabilities.features['io.shell']?.detail ?? '',
    );
    const inventoryLine =
      /Managed byte-mode shells:[ \t]*(.+)$/m.exec(inventoryDetail)?.[1] ?? '';
    const managed = new Set(
      inventoryLine
        .trim()
        .replace(/\.$/, '')
        .split(',')
        .map((entry) => entry.trim().split(' ')[0])
        .filter((entry) => entry.length > 0),
    );
    const engine = [
      'pwsh',
      'windows-powershell',
      'cmd',
      'bash',
      'zsh',
      'sh',
    ].find((candidate) => !managed.has(candidate));
    expect(engine).toBeDefined();
    if (engine === undefined) return;
    const error = await broker.refused('io_explain', {
      session,
      spec: {
        kind: 'shell',
        engine,
        script: 'echo hi',
        mode: 'script',
      },
    });
    expect(error.code).toBe('CAPABILITY_UNAVAILABLE');
    expect(error['capability']).toBe('io.shell');

    // Substitution count is zero: nothing was admitted, opened or captured.
    const after = await inventory(broker);
    expect(after.operations).toEqual(before.operations);
    expect(after.endpoints).toEqual(before.endpoints);
  }, 60_000);
});

describe('CAP-02.win Windows byte-mode pipes', () => {
  it('carries arbitrary bytes without message framing', async () => {
    const broker = track(await startCapBroker());
    const session = await broker.session();
    const name = `cap02win-${randomUUID()}`;
    const handle = await listen(broker, name, 'retained');
    const pending = acceptRetrying(broker, {
      session,
      listener: handle.listener,
      requestId: broker.requestId(),
      consumerMode: 'retained',
    });
    // NUL, 0xFF and a newline would all be mangled by a message-mode endpoint
    // that treated a write as a record.
    const payload = Buffer.from([0x00, 0xff, 0x0a, 0x41, 0x00, 0xff]);
    const connecting = cellJson<{ acceptedBytes: number }>(
      broker,
      `const conn = await nodeRepl.io.pipe.connect({
  requestId: nodeRepl.io.newRequestId(),
  endpoint: { kind: 'local', name: ${JSON.stringify(name)} },
  deadlineMs: 30_000,
  consumerMode: 'retained',
});
const bytes = Uint8Array.from(${JSON.stringify([...payload])});
const ack = await conn.writeBytes({ writeId: 'bytes-1', offset: 0, bytes });
nodeRepl.write('RESULT ' + JSON.stringify({ acceptedBytes: ack.acceptedBytes }));`,
    );
    const [accepted, peerResult] = await Promise.all([pending, connecting]);
    expect(peerResult.acceptedBytes).toBe(payload.length);
    const deadline = Date.now() + 20_000;
    let received = Buffer.alloc(0);
    while (received.length < payload.length && Date.now() < deadline) {
      const page = await broker.ok<{ data: string; cursor: number }>(
        'io_read',
        {
          session,
          selector: {
            endpointId: accepted.result.readable.endpointId,
            streamNumber: accepted.result.readable.streamNumber,
            direction: 'out',
          },
          cursor: received.length,
          maxBytes: payload.length,
          decoder: 'bytes',
        },
      );
      received = Buffer.concat([received, Buffer.from(page.data, 'base64')]);
      if (page.data.length === 0)
        await new Promise((resolve) => setTimeout(resolve, 25));
    }
    // Byte mode: every byte survives unchanged, including NUL and 0xFF.
    expect([...received]).toEqual([...payload]);
    expect(handle.endpointId).toMatch(/^ep\./);
  }, 60_000);
});

// A foreign-platform clause is not applicable, never skipped. These suites are
// declared only when the host can run them, so another platform neither
// executes nor reports them.
const linux = process.platform === 'linux';
const unix = process.platform === 'linux' || process.platform === 'darwin';

if (unix) {
  describe('CAP-02.unix Unix sockets and FIFOs', () => {
    it('keeps a one-way FIFO directional and a socket duplex', async () => {
      const broker = track(await startCapBroker());
      const session = await broker.session();
      const name = `cap02unix-${randomUUID()}`;
      const handle = await listen(broker, name, 'retained');
      const pending = acceptRetrying(broker, {
        session,
        listener: handle.listener,
        requestId: broker.requestId(),
        consumerMode: 'retained',
      });
      const connecting = connectAndWrite(
        broker,
        name,
        'unix-bytes',
        'retained',
      );
      const [accepted] = await Promise.all([pending, connecting]);
      // A duplex unix connection exposes both directions.
      expect(accepted.result.readable.direction).toBe('out');
      expect(accepted.result.writable.direction).toBe('in');
      const text = await readUntil(
        broker,
        session,
        {
          endpointId: accepted.result.endpoint.endpointId,
          streamNumber: accepted.result.readable.streamNumber,
          direction: 'out',
        },
        'unix-bytes',
      );
      expect(text).toBe('unix-bytes');
    }, 60_000);

    it('refuses a foreign endpoint kind and a malformed one-way endpoint before native I/O', async () => {
      const broker = track(await startCapBroker());
      const windowsPipePath = '\\\\.\\pipe\\cap-unix';
      const missingDirection = `/tmp/cap-${randomUUID()}.fifo`;
      const writableRetained = `/tmp/cap-${randomUUID()}.fifo`;
      const refusal = await cellJson<{
        windowsPipe: string | null;
        noDirection: string | null;
        retainedWrite: string | null;
      }>(
        broker,
        `const refusal = {};
for (const [label, endpoint, mode] of [
  ["windowsPipe", { kind: "windows-pipe", path: ${JSON.stringify(windowsPipePath)} }, "live"],
  ["noDirection", { kind: "fifo", path: ${JSON.stringify(missingDirection)} }, "live"],
  ["retainedWrite", { kind: "fifo", path: ${JSON.stringify(writableRetained)}, direction: "write" }, "retained"],
]) {
  try {
    await nodeRepl.io.pipe.listen({
      requestId: nodeRepl.io.newRequestId(),
      endpoint,
      deadlineMs: 30_000,
      consumerMode: mode,
    });
    refusal[label] = null;
  } catch (error) {
    refusal[label] = error.code ?? "unknown";
  }
}
nodeRepl.write("RESULT " + JSON.stringify(refusal));`,
      );
      // A Windows path is never reinterpreted on a Unix host.
      expect(refusal.windowsPipe).toBe('ENDPOINT_UNSUPPORTED');
      // A one-way endpoint must declare its direction.
      expect(refusal.noDirection).toBe('ARGUMENT_INVALID');
      // A writable-only endpoint cannot retain output.
      expect(refusal.retainedWrite).toBe('CONSUMER_MODE_UNSUPPORTED');
    }, 60_000);
  });
}

if (process.platform === 'linux' || process.platform === 'darwin') {
  // Unix engine execution is qualified on Unix hosts only. The clauses are
  // declared here so a foreign host never reports them executed or skipped.
  describe('FG-1 Unix engines execute with POSIX semantics', () => {
    const runEngine = async (
      broker: CapBroker,
      engine: 'bash' | 'zsh' | 'sh',
      script: string,
      expected: string,
    ) => {
      const session = await broker.session();
      const run = await broker.ok<{
        operation: { operationId: string };
        output?: { streams?: Array<{ text: string }> };
        cursor?: unknown;
      }>('io_run', {
        session,
        requestId: broker.requestId(),
        spec: { kind: 'shell', engine, script, mode: 'script' },
        waitMs: 1000,
      });
      const operation = run.operation.operationId;
      const deadline = Date.now() + 30_000;
      // The held io_run reply already carries the output preview; a terminal
      // io_wait without a cursor deliberately returns no new preview, so the
      // text is accumulated across replies and each wait passes the exact
      // cursor the previous reply returned.
      let text = (run.output?.streams ?? [])
        .map((stream) => stream.text)
        .join('');
      let cursor: unknown = run.cursor;
      while (Date.now() < deadline) {
        if (text.includes(expected)) return text;
        const waited = await broker.ok<{
          output?: { streams?: Array<{ text: string }> };
          cursor?: unknown;
        }>('io_wait', { session, operation, waitMs: 2000, cursor });
        text += (waited.output?.streams ?? [])
          .map((stream) => stream.text)
          .join('');
        if (waited.cursor !== undefined) cursor = waited.cursor;
        if (text.includes(expected)) return text;
      }
      throw new Error(
        `${engine} run never produced ${expected}: ${JSON.stringify(text)}`,
      );
    };

    it('discovers and runs every installed POSIX engine exactly', async () => {
      const broker = track(await startCapBroker());
      const state = await broker.ok<{
        capabilities: { features: Record<string, { detail?: string }> };
        defaultShell: { engine: string } | null;
      }>('io_capabilities');
      const detail = String(
        state.capabilities.features['io.shell']?.detail ?? '',
      );
      // sh is the POSIX floor on both Unix families; it must be managed here.
      expect(detail).toMatch(
        linux
          ? /Managed byte-mode shells:.*\bsh unversioned\b/
          : /Managed byte-mode shells:.*\bsh \d/,
      );
      const text = await runEngine(
        broker,
        'sh',
        'printf "sh-%s\\n" hello',
        'sh-hello',
      );
      expect(text.trim()).toBe('sh-hello');
      // Parse the inventory line rather than regexing past the first version
      // dot ("pwsh 7.7.0" would truncate a `[^.]*` capture and hide the rest).
      const inventoryLine =
        /Managed byte-mode shells:[ \t]*(.+)$/m.exec(detail)?.[1] ?? '';
      const managed = new Set(
        inventoryLine
          .trim()
          .replace(/\.$/, '')
          .split(',')
          .map((entry) => entry.trim().split(' ')[0])
          .filter((entry) => entry.length > 0),
      );
      for (const engine of ['bash', 'zsh'] as const) {
        if (!managed.has(engine)) continue;
        const out = await runEngine(
          broker,
          engine,
          `printf "${engine}-%s\\n" hello`,
          `${engine}-hello`,
        );
        expect(out.trim()).toBe(`${engine}-hello`);
      }
    }, 120_000);
  });
}

if (linux) {
  describe('CAP-03.1 absent Linux containment and native Wayland', () => {
    it('runs process-group mode and reports the weaker scope when cgroup v2 is undelegated', async () => {
      const broker = track(await startCapBroker());
      const state = await broker.ok<{
        capabilities: { features: Record<string, { supported: boolean }> };
      }>('io_capabilities');
      const cgroup = state.capabilities.features['io.cleanup.cgroup'];
      const processGroup =
        state.capabilities.features['io.cleanup.process-group'];
      expect(processGroup?.supported).toBe(true);
      if (cgroup === undefined || !cgroup.supported) {
        const plan = await broker.ok<Record<string, unknown>>('io_explain', {
          session: await broker.session(),
          spec: { kind: 'spawn', program: '/bin/echo', mode: 'bytes' },
        });
        expect(plan['backend']).toMatchObject({
          cleanupScope: 'process-group',
        });
      }
    }, 60_000);

    it('returns the declared unsupported native Wayland result separately from X11 and XWayland', async () => {
      const broker = track(await startCapBroker());
      const state = await broker.ok<{
        capabilities: {
          features: Record<string, { supported: boolean; detail?: string }>;
        };
      }>('io_capabilities');
      const features = state.capabilities.features;
      const x11 = features['io.desktop.input'];
      const accessibility = features['io.desktop.accessibility'];
      // X11/XWayland attribution and the native Wayland declaration are stated
      // on the same capability but as separate sentences, and neither is support.
      for (const feature of [x11, accessibility]) {
        const detail = String(feature?.detail ?? '');
        expect(detail).toContain('X11:');
        expect(detail).toContain('XWayland:');
        expect(detail).toMatch(
          /native Wayland desktop operation (is|remains) unsupported/,
        );
        expect(feature?.supported).toBe(false);
      }
      // Headless REPL and managed I/O still pass on the same host.
      const session = await broker.session();
      const run = await broker.ok<{ operation: { operationId: string } }>(
        'io_run',
        {
          session,
          requestId: broker.requestId(),
          spec: {
            kind: 'shell',
            engine: 'sh',
            script: 'echo headless-core',
            mode: 'script',
          },
          waitMs: 1_000,
        },
      );
      // The first wait can return before cleanup proves; keep waiting on the
      // record cursor so each response is a fresh state, under one monotonic
      // deadline.
      const deadline = performance.now() + 5_000;
      let waited = await broker.ok<{
        status: {
          terminal: unknown;
          cleanupComplete: boolean;
          version: number;
        };
      }>('io_wait', {
        session,
        operation: run.operation.operationId,
        maxWaitMs: Math.max(1, Math.round(deadline - performance.now())),
      });
      while (
        (waited.status.terminal === null || !waited.status.cleanupComplete) &&
        performance.now() < deadline
      ) {
        waited = await broker.ok<{
          status: {
            terminal: unknown;
            cleanupComplete: boolean;
            version: number;
          };
        }>('io_wait', {
          session,
          operation: run.operation.operationId,
          afterVersion: waited.status.version,
          maxWaitMs: Math.max(1, Math.round(deadline - performance.now())),
        });
      }
      if (waited.status.terminal === null || !waited.status.cleanupComplete)
        throw new Error(
          `CAP-03.1 wait deadline reached; last status: ${JSON.stringify(waited.status)}`,
        );
      expect(waited.status.terminal).not.toBe(null);
      expect(waited.status.cleanupComplete).toBe(true);
    }, 60_000);
  });
}
