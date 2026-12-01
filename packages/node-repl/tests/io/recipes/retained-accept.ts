/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Materialized from api.md section 9.8, Retained IPC accept, replay, and
 * cleanup.
 *
 * This is a development compile fixture. It uses only declared bridge methods
 * and proves no native or hub behavior; the development stub never runs it.
 */

import type {
  ConsumerMode,
  FileEndpoint,
  NodeReplBridge,
  PipeConnection,
  PipeListener,
  RequestId,
} from '../../../src/io/types.js';
import type { RecipeFixtures } from './fixtures.js';
import type { RecipeToolClient } from './tools.js';

async function readThrough(
  conn: PipeConnection,
  expectedBytes: number,
): Promise<string> {
  const deadline = performance.now() + 5000;
  let cursor = 0;
  let text = '';
  while (cursor < expectedBytes) {
    const page = await conn.readRetained({
      cursor,
      maxBytes: expectedBytes - cursor,
      decoder: 'utf-8',
    });
    if (page.data.length === 0 && page.retainedEnd < expectedBytes) {
      if (performance.now() >= deadline) {
        throw new Error('capture did not reach the expected prefix');
      }
      await new Promise((resolve) => setTimeout(resolve, 25));
      continue;
    }
    if (
      page.cursor <= cursor ||
      page.cursor > expectedBytes ||
      page.gaps.ranges.length ||
      page.gaps.truncated
    ) {
      throw new Error('retained read lost bytes or made invalid progress');
    }
    text += page.data;
    cursor = page.cursor;
  }
  return text;
}

export async function retainedAcceptRecipe(
  nodeRepl: NodeReplBridge,
  fixtures: RecipeFixtures,
  tools: RecipeToolClient,
): Promise<void> {
  const endpoint: FileEndpoint = Object.freeze({
    kind: 'local',
    name: `retained-${fixtures.session}-${crypto.randomUUID()}`,
  });
  const acceptSpec = Object.freeze({
    requestId: nodeRepl.io.newRequestId(),
    deadlineMs: 5000,
    consumerMode: 'retained',
  } satisfies {
    requestId: RequestId;
    deadlineMs: number;
    consumerMode: ConsumerMode;
  });
  const acceptRequestId = acceptSpec.requestId;
  let listener: PipeListener | undefined;
  let client: PipeConnection | undefined;
  let server: PipeConnection | undefined;
  let pending:
    | Promise<{ conn: PipeConnection } | { error: unknown }>
    | undefined;
  let primaryError: unknown;
  let bodyFailed = false;
  try {
    listener = await nodeRepl.io.pipe.listen({
      requestId: nodeRepl.io.newRequestId(),
      endpoint,
      deadlineMs: 5000,
      consumerMode: 'retained',
    });
    pending = listener.accept(acceptSpec).then(
      (conn) => ({ conn }),
      (error): { error: unknown } => ({ error }),
    ); // Observe rejection immediately, even while connect is pending.
    client = await nodeRepl.io.pipe.connect({
      requestId: nodeRepl.io.newRequestId(),
      endpoint,
      deadlineMs: 5000,
    });
    const accepted = await pending;
    if ('error' in accepted) {
      throw accepted.error;
    }
    server = accepted.conn;
    if (server.endpoint.consumerMode !== 'retained') {
      throw new Error('retained mode was not fixed at accept');
    }

    const payload = 'retained-ipc-payload';
    const bytes = new TextEncoder().encode(payload);
    let offset = 0;
    while (offset < bytes.length) {
      const ack = await client.writeBytes({
        writeId: `retained-write-${offset}`,
        offset,
        bytes: bytes.subarray(offset),
      });
      if (ack.acceptedBytes === 0) {
        throw new Error('no write progress');
      }
      offset = ack.nextOffset;
    }

    const text = await readThrough(server, bytes.length);
    if (text !== payload) {
      throw new Error('retained payload mismatch');
    }
    const again = await server.readRetained({
      cursor: 0,
      maxBytes: bytes.length,
      decoder: 'utf-8',
    });
    if (
      again.data !== payload ||
      again.cursor !== bytes.length ||
      again.gaps.ranges.length ||
      again.gaps.truncated
    ) {
      throw new Error('replay diverged');
    }

    const replayAccept = await listener.accept(acceptSpec);
    if (replayAccept.endpoint.endpointId !== server.endpoint.endpointId) {
      throw new Error('accept retry created a second connection');
    }
    if (replayAccept.streamNumber !== server.streamNumber) {
      throw new Error('accept retry changed the stream');
    }
  } catch (error) {
    bodyFailed = true;
    primaryError = error;
    throw error;
  } finally {
    const pendingAccept = pending && !server ? pending : null;
    const problems: Array<Record<string, unknown>> = [];
    const connections = [client, server].filter(
      (conn): conn is PipeConnection => conn !== undefined,
    );
    const connectionCloses = await Promise.allSettled(
      connections.map((conn) => conn.close({ drainDeadlineMs: 5000 })),
    );
    connectionCloses.forEach((result, index) => {
      if (result.status === 'rejected') {
        problems.push({
          step: 'connection-close',
          index,
          reason: result.reason,
        });
      } else if (!result.value || result.value.closed !== true) {
        problems.push({
          step: 'connection-close',
          index,
          closed: result.value?.closed ?? null,
        });
      }
    });
    if (listener) {
      try {
        const closed = await listener.close({
          closeConnections: true,
          drainDeadlineMs: 5000,
        });
        if (!closed.closed || closed.pending.length > 0) {
          problems.push({
            step: 'listener-close',
            closed: closed.closed,
            pending: closed.pending,
          });
        }
      } catch (error) {
        problems.push({ step: 'listener-close', reason: error });
      }
    }
    const acceptOutcome = pendingAccept ? await pendingAccept : null;
    if (acceptOutcome && 'error' in acceptOutcome) {
      problems.push({
        step: 'accept',
        requestId: acceptRequestId,
        reason: acceptOutcome.error,
      });
    }
    if (problems.length > 0) {
      // Cleanup failures must supersede a body failure only after inspection.
      // eslint-disable-next-line no-unsafe-finally
      throw new AggregateError(
        bodyFailed ? [primaryError, ...problems] : problems,
        'cleanup incomplete; any original body failure is the first error',
      );
    }
  }

  if (server === undefined) {
    throw new Error('the accepted connection was never established');
  }

  // After finalization the capture receipt is read through the declared lookup.
  const record = await tools.io_lookup({ requestId: acceptRequestId });
  if (!record.ok) throw record.error;
  if (record.result.lookupKind !== 'endpoint') {
    throw new Error(
      'the accepted request did not resolve to an endpoint record',
    );
  }
  const acceptedEndpoint = record.result.endpoint;
  if (acceptedEndpoint.endpointId !== server.endpoint.endpointId) {
    throw new Error('lookup returned another accepted endpoint');
  }
  const capture = acceptedEndpoint.capture;
  if (capture === null) {
    throw new Error('the finalized connection has no capture receipt');
  }
  if (capture.origin.kind !== 'endpoint') {
    throw new Error('the connection capture used the wrong origin branch');
  }
  if (capture.origin.endpointId !== acceptedEndpoint.endpointId) {
    throw new Error('the capture origin names another endpoint');
  }
  if ('operationId' in capture.origin) {
    throw new Error(
      'an endpoint-origin receipt must not invent an operationId',
    );
  }
}
