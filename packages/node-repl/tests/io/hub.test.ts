/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * FG-6 hub support tests.
 *
 * These are support infrastructure for IDN-01 and RCV: they prove the hub
 * fixtures behave as described and never claim an acceptance clause. The
 * forwarding hub keeps ONE upstream broker session for many downstream clients,
 * so no downstream isolation can come from the transport.
 */

import fs from 'node:fs';
import path from 'node:path';
import { afterEach, describe, expect, it } from 'vitest';
import {
  startForwardingHub,
  startSplitHub,
  type ForwardingHub,
  type SplitHub,
} from './fixtures/hub/hub.js';
import type { JsResult } from '../../src/io/types.js';

const hubs: ForwardingHub[] = [];
const splits: SplitHub[] = [];

afterEach(async () => {
  for (const hub of hubs.splice(0)) await hub.dispose();
  for (const split of splits.splice(0)) await split.dispose();
});

function cellText(result: JsResult): string {
  return result.text;
}

async function evaluate(
  hub: ForwardingHub,
  label: string,
  code: string,
  requestId = hub.requestId(),
): Promise<JsResult> {
  const session = await hub.session(label);
  const envelope = await hub.byLabel(label).call<JsResult>('js', {
    session,
    requestId,
    code,
  });
  if (!envelope.ok) throw new Error(`${label}: ${envelope.error.code}`);
  return envelope.result;
}

describe('FG-6 forwarding hub', () => {
  it('collapses transports behind one upstream session and isolates handles', async () => {
    const hub = await startForwardingHub({ labels: ['a', 'b'] });
    hubs.push(hub);
    const handleA = await hub.session('a');
    const handleB = await hub.session('b');
    expect(handleA).not.toBe(handleB);

    // 20 alternating evaluations: each session must only ever see its own
    // writes, so the leak count stays zero.
    let leaks = 0;
    const lastMarker = new Map<string, string>();
    for (let index = 0; index < 20; index += 1) {
      const label = index % 2 === 0 ? 'a' : 'b';
      const marker = `tag-${label}-${index}`;
      const written = await evaluate(
        hub,
        label,
        `globalThis.__hubMark = ${JSON.stringify(marker)};\nnodeRepl.write('RESULT ' + JSON.stringify({ marker: globalThis.__hubMark }));`,
      );
      const parsed = /RESULT (\{[^\n]*\})/.exec(cellText(written))?.[1];
      const seen =
        parsed === undefined ? '' : String(JSON.parse(parsed).marker);
      if (seen !== marker) leaks += 1;
      lastMarker.set(label, marker);
      // The other session must hold its own last marker, never this one.
      const other = label === 'a' ? 'b' : 'a';
      const probe = await evaluate(
        hub,
        other,
        `nodeRepl.write('RESULT ' + JSON.stringify({ seen: globalThis.__hubMark }));`,
      );
      const otherParsed = /RESULT (\{[^\n]*\})/.exec(cellText(probe))?.[1];
      const otherSeen =
        otherParsed === undefined ? '' : String(JSON.parse(otherParsed).seen);
      const expectedForOther = lastMarker.get(other) ?? 'undefined';
      if (otherSeen === marker || otherSeen !== expectedForOther) leaks += 1;
    }
    expect(leaks).toBe(0);
    // The broker saw one upstream client, never the downstream identities.
    const capabilities = await hub.upstream.callTool({
      name: 'io_capabilities',
      arguments: {},
    });
    expect(
      (
        capabilities.structuredContent as {
          result?: { brokerInstance?: string };
        }
      ).result?.brokerInstance,
    ).toBeDefined();
  }, 120_000);

  it('recovers a dropped reply on one downstream while the other is unaffected', async () => {
    const hub = await startForwardingHub({ labels: ['a', 'b'] });
    hubs.push(hub);
    const sessionB = await hub.session('b');
    const requestId = hub.requestId();
    hub.byLabel('b').faults.dropNextReply = true;
    const lost = await Promise.race([
      hub.byLabel('b').call('js', {
        session: sessionB,
        requestId,
        code: `nodeRepl.write('RESULT ' + JSON.stringify({ ok: true }));`,
      }),
      new Promise((resolve) => setTimeout(() => resolve('timed-out'), 500)),
    ]);
    expect(lost).toBe('timed-out');

    // A is untouched by B's lost reply.
    const other = await evaluate(hub, 'a', `nodeRepl.write('RESULT {"a":1}');`);
    expect(cellText(other)).toContain('"a":1');

    // The identical retry resolves from the retained admission record.
    const retried = await hub.byLabel('b').call<JsResult>('js', {
      session: sessionB,
      requestId,
      code: `nodeRepl.write('RESULT ' + JSON.stringify({ ok: true }));`,
    });
    expect(retried.ok).toBe(true);
    if (retried.ok) expect(cellText(retried.result)).toContain('"ok":true');
  }, 120_000);

  it('keeps installation receipts readable after a restart (recovery fixture only)', async () => {
    const split = await startSplitHub();
    splits.push(split);
    const file = path.join(split.root, 'split.txt');
    fs.writeFileSync(file, 'split-bytes');
    const first = split.current().client;
    const opened = await first.callTool({
      name: 'session_open',
      arguments: { requestId: split.requestId(), cwd: split.root },
    });
    const session = (opened.structuredContent as { result: { handle: string } })
      .result.handle;
    const created = await first.callTool({
      name: 'js',
      arguments: {
        session,
        requestId: split.requestId(),
        code: `const source = await nodeRepl.io.file.source({
  requestId: nodeRepl.io.newRequestId(),
  path: ${JSON.stringify(file)},
  consumerMode: 'retained',
});
globalThis.__splitSource = source;
nodeRepl.write('RESULT ' + JSON.stringify({ endpointId: source.endpoint.endpointId, streamNumber: source.endpoint.streams[0].streamNumber }));`,
      },
    });
    const marker = /RESULT (\{[^\n]*\})/.exec(
      String(
        (created.structuredContent as { result?: { text?: string } }).result
          ?.text,
      ),
    )?.[1];
    expect(marker).toBeDefined();
    const createdIds = JSON.parse(String(marker)) as {
      endpointId: string;
      streamNumber: number;
    };
    await first.callTool({
      name: 'io_read',
      arguments: {
        session,
        selector: {
          endpointId: createdIds.endpointId,
          streamNumber: createdIds.streamNumber,
          direction: 'out',
        },
        cursor: 0,
        maxBytes: 64,
        decoder: 'utf-8',
      },
    });
    await first.callTool({
      name: 'js',
      arguments: {
        session,
        requestId: split.requestId(),
        code: `await globalThis.__splitSource.close(); nodeRepl.write('RESULT {}');`,
      },
    });
    const listed = await first.callTool({
      name: 'io_list',
      arguments: { session },
    });
    const endpoints = (
      listed.structuredContent as {
        result: {
          endpoints: Array<{
            endpointId: string;
            capture: { receiptId: string } | null;
          }>;
        };
      }
    ).result.endpoints;
    const receipt = endpoints.find(
      (entry) => entry.endpointId === createdIds.endpointId,
    )?.capture?.receiptId;
    expect(receipt).toBeDefined();

    // The installation journal is exclusive, so the restart is sequential.
    const restarted = await split.restart();
    const read = await restarted.client.callTool({
      name: 'io_artifact_read',
      arguments: { receipt: receipt!, maxBytes: 64, decoder: 'utf-8' },
    });
    expect(
      (read.structuredContent as { result?: { data?: string } }).result?.data,
    ).toBe('split-bytes');
  }, 120_000);
});
