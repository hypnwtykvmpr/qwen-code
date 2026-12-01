/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Materialized from api.md section 9.2, Local IPC request/reply.
 *
 * This is a development compile fixture. It uses only declared bridge methods
 * and proves no native or hub behavior; the development stub never runs it.
 */

import type {
  FileEndpoint,
  NodeReplBridge,
  PipeConnection,
  PipeListener,
} from '../../../src/io/types.js';
import type { RecipeFixtures } from './fixtures.js';

async function readExact(conn: PipeConnection, n: number): Promise<Uint8Array> {
  if (!Number.isInteger(n) || n < 0 || n > 65536) {
    throw new Error('invalid frame size');
  }
  const result = new Uint8Array(n);
  let got = 0;
  while (got < n) {
    const { bytes, eof } = await conn.readBytes({
      maxBytes: n - got,
      deadlineMs: 5000,
    });
    if (bytes.length === 0) {
      throw new Error(eof ? 'unexpected eof' : 'no read progress');
    }
    result.set(bytes, got);
    got += bytes.length;
  }
  return result;
}

function frame(text: string): Uint8Array {
  const body = new TextEncoder().encode(text);
  const result = new Uint8Array(4 + body.length);
  new DataView(result.buffer).setUint32(0, body.length);
  result.set(body, 4);
  return result;
}

function frameLength(bytes: Uint8Array): number {
  return new DataView(
    bytes.buffer,
    bytes.byteOffset,
    bytes.byteLength,
  ).getUint32(0);
}

export async function requestReplyRecipe(
  nodeRepl: NodeReplBridge,
  fixtures: RecipeFixtures,
): Promise<void> {
  const endpoint: FileEndpoint = Object.freeze({
    kind: 'local',
    name: '<fixture-endpoint>',
  });
  let listener: PipeListener | undefined;
  let client: PipeConnection | undefined;
  let server: PipeConnection | undefined;
  try {
    listener = await nodeRepl.io.pipe.listen({
      requestId: nodeRepl.io.newRequestId(),
      endpoint,
      deadlineMs: 5000,
    });
    const pending = listener.accept({
      requestId: nodeRepl.io.newRequestId(),
      deadlineMs: 5000,
    });
    client = await nodeRepl.io.pipe.connect({
      requestId: nodeRepl.io.newRequestId(),
      endpoint,
      deadlineMs: 5000,
    });

    await client.writeBytes({
      writeId: 'request-1',
      offset: 0,
      bytes: frame('ping'),
    });

    server = await pending;
    const requestHead = await readExact(server, 4);
    const requestBody = await readExact(server, frameLength(requestHead));
    await server.writeBytes({
      writeId: 'reply-1',
      offset: 0,
      bytes: frame(`ack:${new TextDecoder().decode(requestBody)}`),
    });

    const replyHead = await readExact(client, 4);
    const replyBody = await readExact(client, frameLength(replyHead));
    const reply = new TextDecoder().decode(replyBody);
    if (reply !== 'ack:ping') {
      throw new Error('unexpected reply');
    }
  } finally {
    const cleanup = await Promise.allSettled([
      client?.close({ drainDeadlineMs: 5000 }),
      server?.close({ drainDeadlineMs: 5000 }),
      listener?.close({ closeConnections: true, drainDeadlineMs: 5000 }),
    ]);
    // Inspect rejected/pending cleanup; tool status remains available.
    void cleanup;
  }

  const retained = await nodeRepl.io.file.source({
    requestId: nodeRepl.io.newRequestId(),
    path: fixtures.fixture('retained.bin'),
    consumerMode: 'retained',
  });
  try {
    const head = await retained.readRetained({
      cursor: 0,
      maxBytes: 8192,
      decoder: 'bytes',
    });
    const next = await retained.readRetained({
      cursor: head.cursor,
      maxBytes: 8192,
      decoder: 'bytes',
    });
    if (next.retainedEnd < head.cursor) {
      throw new Error('retained range regressed');
    }
    if (head.gaps.truncated && !head.gaps.nextCursor) {
      throw new Error('gap page has no cursor');
    }
  } finally {
    await retained.close();
  }
}
