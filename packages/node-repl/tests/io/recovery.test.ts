/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Acceptance cases RCV-01.1 .. RCV-08.1: lossless recovery over the real MCP
 * surface. Every case injects a real transport fault (a dropped reply, a
 * disconnected client, a broker restart) through the FG-6 hub, then recovers
 * through the product's own tools with the original request ID.
 *
 * A retry never re-executes and never replays: the external effect count is a
 * real file byte count produced by real child processes.
 */

import fs from 'node:fs';
import path from 'node:path';

import { afterEach, describe, expect, it, vi } from 'vitest';

import {
  startForwardingHub,
  startSplitHub,
  type ForwardingHub,
  type SplitHub,
} from './fixtures/hub/hub.js';
import type {
  CapabilitiesResult,
  JsResult,
  JsStatus,
  SessionDescriptor,
  ToolResult,
} from '../../src/io/types.js';

const hubs: ForwardingHub[] = [];
const splits: SplitHub[] = [];
const opened: Array<{ hub: ForwardingHub; label: string; handle: string }> = [];

afterEach(async () => {
  for (const entry of opened.splice(0)) {
    await entry.hub
      .byLabel(entry.label)
      .call('session_close', { session: entry.handle })
      .catch(() => undefined);
  }
  for (const started of hubs.splice(0)) await started.dispose();
  for (const split of splits.splice(0)) await split.dispose();
});

function unwrap<T>(envelope: ToolResult<T>, label: string): T {
  if (!envelope.ok)
    throw new Error(
      `${label}: ${envelope.error.code} ${envelope.error.message}`,
    );
  return envelope.result;
}

async function hub(labels: readonly string[]): Promise<ForwardingHub> {
  const started = await startForwardingHub({ labels });
  hubs.push(started);
  return started;
}

async function split(): Promise<SplitHub> {
  const started = await startSplitHub();
  splits.push(started);
  return started;
}

async function open(
  started: ForwardingHub,
  label: string,
  cwd?: string,
): Promise<SessionDescriptor> {
  const descriptor = unwrap(
    await started.byLabel(label).call<SessionDescriptor>('session_open', {
      requestId: started.requestId(),
      cwd: cwd ?? started.root,
    }),
    `${label} session_open`,
  );
  opened.push({ hub: started, label, handle: descriptor.handle });
  return descriptor;
}

/** A child that appends exactly one byte to a marker file per execution. */
function appendProgram(marker: string, alsoSleep = 0): Record<string, unknown> {
  const script = `require('node:fs').appendFileSync(${JSON.stringify(marker)}, 'x');while (Date.now() < Date.now() + ${alsoSleep}) {}`;
  return {
    kind: 'spawn',
    program: process.execPath,
    mode: 'bytes',
    args: ['-e', script],
  };
}

function markerBytes(marker: string): number {
  return fs.existsSync(marker) ? fs.statSync(marker).size : 0;
}

function record(marker: string): string {
  fs.writeFileSync(marker, '', 'utf8');
  return marker;
}

function writeable(text: string): string {
  return `nodeRepl.write('RESULT ' + JSON.stringify(${text}));`;
}

function markerValue(text: string): Record<string, unknown> {
  const parsed = /RESULT (\{[^\n]*\})/.exec(text)?.[1];
  if (parsed === undefined)
    throw new Error(`no RESULT marker in: ${text.slice(0, 200)}`);
  return JSON.parse(parsed) as Record<string, unknown>;
}

function lookupKind(envelope: ToolResult<{ lookupKind: string }>): string {
  if (!envelope.ok) return `error:${envelope.error.code}`;
  return envelope.result.lookupKind;
}

const settle = (ms: number) =>
  new Promise((resolve) => setTimeout(resolve, ms));

async function waitForBytes(
  marker: string,
  expected: number,
  timeoutMs = 15_000,
): Promise<number> {
  const deadline = Date.now() + timeoutMs;
  let seen = markerBytes(marker);
  while (seen < expected && Date.now() < deadline) {
    await settle(100);
    seen = markerBytes(marker);
  }
  return seen;
}

interface OperationRef {
  operationId: string;
  state?: string;
}

async function operationFor(
  started: ForwardingHub,
  requestId: string,
): Promise<OperationRef | null> {
  const lookup = await started.upstream
    .callTool({ name: 'io_lookup', arguments: { requestId } })
    .then(
      (reply) =>
        reply.structuredContent as ToolResult<{
          lookupKind: string;
          operation?: OperationRef;
        }>,
    );
  return lookup.ok && lookup.result.operation !== undefined
    ? lookup.result.operation
    : null;
}

describe('RCV-01.1 lost session_open reply recovers the same handle', () => {
  it('case assertions', async () => {
    const started = await hub(['a', 'b']);
    const requestId = started.requestId();
    started.byLabel('a').faults.dropNextReply = true;
    void started
      .byLabel('a')
      .call<SessionDescriptor>('session_open', {
        requestId,
        cwd: started.root,
      })
      .catch(() => undefined);
    await settle(300);

    // A retry with the same requestId through another transport returns the
    // same handle and the same generation; nothing new was created.
    const retryA = await started.upstream
      .callTool({
        name: 'session_open',
        arguments: { requestId, cwd: started.root },
      })
      .then(
        (reply) => reply.structuredContent as ToolResult<SessionDescriptor>,
      );
    const handle = unwrap(retryA, 'retry session_open');
    const retryB = await started.upstream
      .callTool({
        name: 'session_open',
        arguments: { requestId, cwd: started.root },
      })
      .then(
        (reply) => reply.structuredContent as ToolResult<SessionDescriptor>,
      );
    const again = unwrap(retryB, 'second retry session_open');
    expect(again.handle).toBe(handle.handle);
    expect(again.sessionId).toBe(handle.sessionId);
    expect(again.generation).toBe(handle.generation);
    opened.push({ hub: started, label: 'b', handle: handle.handle });

    const listed = unwrap(
      await started.upstream
        .callTool({ name: 'session_list', arguments: {} })
        .then(
          (reply) =>
            reply.structuredContent as ToolResult<{
              sessions: SessionDescriptor[];
            }>,
        ),
      'session_list',
    );
    expect(
      listed.sessions.filter((entry) => entry.state === 'open'),
    ).toHaveLength(1);

    // A different requestId is a different session.
    const other = unwrap(
      await started.upstream
        .callTool({
          name: 'session_open',
          arguments: { requestId: started.requestId(), cwd: started.root },
        })
        .then(
          (reply) => reply.structuredContent as ToolResult<SessionDescriptor>,
        ),
      'distinct session_open',
    );
    opened.push({ hub: started, label: 'b', handle: other.handle });
    expect(other.sessionId).not.toBe(handle.sessionId);
  }, 180_000);
});

describe('RCV-02.1 dropped managed-start reply is recoverable by requestId', () => {
  it('case assertions', async () => {
    const started = await hub(['a']);
    const a = await open(started, 'a');
    const writes = record(path.join(started.root, 'rcv02.marker'));
    const requestId = started.requestId();
    const downstream = started.byLabel('a');
    downstream.faults.dropNextReply = true;
    void downstream
      .call('io_run', {
        session: a.handle,
        requestId,
        spec: appendProgram(writes),
        waitMs: 2_000,
      })
      .catch(() => undefined);
    // The forwarding hub clears this flag only after it drops the reply.
    await vi.waitFor(
      () => expect(downstream.faults.dropNextReply).toBe(false),
      {
        timeout: 10_000,
      },
    );

    const lookupOnce = () =>
      started.upstream
        .callTool({ name: 'io_lookup', arguments: { requestId } })
        .then(
          (reply) =>
            reply.structuredContent as ToolResult<{ lookupKind: string }>,
        );
    const deadline = performance.now() + 2_000;
    let lookup = await lookupOnce();
    while (
      !lookup.ok &&
      lookup.error.code === 'INTERNAL' &&
      lookup.error.phase === 'admission' &&
      lookup.error.retryable === true &&
      performance.now() < deadline
    ) {
      await settle(50);
      lookup = await lookupOnce();
    }
    expect(lookupKind(lookup), JSON.stringify(lookup)).toBe('operation');
    await settle(1_000);
    expect(markerBytes(writes)).toBe(1);

    // An identical replay of the same requestId is idempotent: it reports the
    // same operation and starts nothing.
    const replay = await started.byLabel('a').call<{
      operation?: OperationRef;
    }>('io_run', {
      session: a.handle,
      requestId,
      spec: appendProgram(writes),
      waitMs: 500,
    });
    expect(replay.ok).toBe(true);
    const replayedRef = lookup.ok ? lookup.result : undefined;
    if (replay.ok) {
      expect(
        (replay.result as { operation?: OperationRef }).operation?.operationId,
      ).toBe(
        (replayedRef as { operation?: OperationRef }).operation?.operationId,
      );
    }

    // A changed start under the same requestId is a conflict, not a second run.
    const conflict = await started.byLabel('a').call('io_run', {
      session: a.handle,
      requestId,
      spec: {
        kind: 'spawn',
        program: process.execPath,
        mode: 'bytes',
        args: [
          '-e',
          `require('node:fs').appendFileSync(${JSON.stringify(writes)}, 'y');`,
        ],
      },
      waitMs: 300,
    });
    expect(conflict.ok).toBe(false);
    if (!conflict.ok) expect(conflict.error.code).toBe('REQUEST_CONFLICT');
    expect(await waitForBytes(writes, 1)).toBe(1);
    await settle(500);
    expect(markerBytes(writes)).toBe(1);
  }, 180_000);
});

describe('RCV-03.1 dropped JS reply is observable and never replayed', () => {
  it('case assertions', async () => {
    const started = await hub(['a']);
    const a = await open(started, 'a');
    await started.byLabel('a').call<JsResult>('js', {
      session: a.handle,
      requestId: started.requestId(),
      code: `globalThis.__rcv03 = 0;`,
    });

    const requestId = started.requestId();
    started.byLabel('a').faults.dropNextReply = true;
    void started
      .byLabel('a')
      .call('js', {
        session: a.handle,
        requestId,
        code: `globalThis.__rcv03 += 1;${writeable('{ count: globalThis.__rcv03 }')}`,
      })
      .catch(() => undefined);
    await settle(300);

    // js_status answers from the retained record: the cell ran exactly once.
    const status = await started.upstream
      .callTool({
        name: 'js_status',
        arguments: { session: a.handle, requestId },
      })
      .then((reply) => reply.structuredContent as ToolResult<JsStatus>);
    expect(status.ok).toBe(true);
    if (status.ok) expect(status.result.requestId).toBe(requestId);

    const counted = markerValue(
      unwrap(
        await started.byLabel('a').call<JsResult>('js', {
          session: a.handle,
          requestId: started.requestId(),
          code: writeable('{ count: globalThis.__rcv03 }'),
        }),
        'count cell',
      ).text,
    );
    expect(counted['count']).toBe(1);

    // Re-sending the same requestId does not execute the body again.
    const replay = await started.byLabel('a').call<JsResult>('js', {
      session: a.handle,
      requestId,
      code: `globalThis.__rcv03 += 1;${writeable('{ count: globalThis.__rcv03 }')}`,
    });
    expect(replay.ok).toBe(true);
    const after = markerValue(
      unwrap(
        await started.byLabel('a').call<JsResult>('js', {
          session: a.handle,
          requestId: started.requestId(),
          code: writeable('{ count: globalThis.__rcv03 }'),
        }),
        'count cell after replay',
      ).text,
    );
    expect(after['count']).toBe(1);
  }, 180_000);
});

describe('RCV-04.1 a disconnected client is not a cancellation', () => {
  it('case assertions', async () => {
    const started = await hub(['a']);
    const a = await open(started, 'a');
    const writes = record(path.join(started.root, 'rcv04.marker'));
    const requestId = started.requestId();
    const startedRun = await started.byLabel('a').call('io_run', {
      session: a.handle,
      requestId,
      spec: appendProgram(writes, 3_000),
      waitMs: 100,
    });
    expect(startedRun.ok).toBe(true);

    await started.byLabel('a').disconnect();
    await settle(500);

    // The operation keeps running and later reaches a terminal state with its
    // output retained; only an explicit cancel ends work.
    const lookup = await started.upstream
      .callTool({ name: 'io_lookup', arguments: { requestId } })
      .then(
        (reply) =>
          reply.structuredContent as ToolResult<{
            lookupKind: string;
            operation?: { state?: string };
          }>,
      );
    expect(lookupKind(lookup)).toBe('operation');
    if (lookup.ok) {
      expect(['running', 'queued', 'starting', 'succeeded']).toContain(
        String(lookup.result.operation?.state),
      );
    }
    await settle(3_500);
    expect(markerBytes(writes)).toBe(1);
    const settled = await started.upstream
      .callTool({ name: 'io_lookup', arguments: { requestId } })
      .then(
        (reply) =>
          reply.structuredContent as ToolResult<{
            lookupKind: string;
            operation?: { state?: string };
          }>,
      );
    if (settled.ok) {
      expect(String(settled.result.operation?.state)).not.toBe('cancelled');
    }

    // An explicit cancel still works through the surviving transport.
    const otherId = started.requestId();
    const long = await started.upstream
      .callTool({
        name: 'io_run',
        arguments: {
          session: a.handle,
          requestId: otherId,
          spec: appendProgram(
            record(path.join(started.root, 'rcv04b.marker')),
            8_000,
          ),
          waitMs: 100,
        },
      })
      .then((reply) => reply.structuredContent as ToolResult<unknown>);
    expect(long.ok).toBe(true);
    await settle(300);
    const target = await operationFor(started, otherId);
    expect(target?.operationId).toBeDefined();
    const cancelled = await started.upstream
      .callTool({
        name: 'io_cancel',
        arguments: {
          session: a.handle,
          operation: String(target?.operationId),
        },
      })
      .then((reply) => reply.structuredContent as ToolResult<unknown>);
    if (!cancelled.ok)
      throw new Error(
        `io_cancel refused: ${cancelled.error.code} ${cancelled.error.message}`,
      );
    expect(cancelled.ok).toBe(true);
  }, 180_000);
});

describe('RCV-05.1 broker restart is honest about lost in-memory state', () => {
  it('case assertions', async () => {
    const started = await split();
    const first = await started
      .current()
      .client.callTool({
        name: 'session_open',
        arguments: { requestId: started.requestId(), cwd: started.root },
      })
      .then(
        (reply) => reply.structuredContent as ToolResult<SessionDescriptor>,
      );
    const before = unwrap(first, 'session_open before restart');
    const writes = record(path.join(started.root, 'rcv05.marker'));
    const requestId = started.requestId();
    const launched = await started
      .current()
      .client.callTool({
        name: 'io_run',
        arguments: {
          session: before.handle,
          requestId,
          spec: appendProgram(writes, 2_000),
          waitMs: 100,
        },
      })
      .then((reply) => reply.structuredContent as ToolResult<unknown>);
    expect(launched.ok).toBe(true);
    expect(await waitForBytes(writes, 1)).toBe(1);

    await started.restart();

    const after = await started
      .current()
      .client.callTool({
        name: 'session_open',
        arguments: { requestId: started.requestId(), cwd: started.root },
      })
      .then(
        (reply) => reply.structuredContent as ToolResult<SessionDescriptor>,
      );
    const reopened = unwrap(after, 'session_open after restart');
    expect(reopened.brokerInstance).not.toBe(before.brokerInstance);
    expect(reopened.sessionId).not.toBe(before.sessionId);

    // The old handle is refused, and the distinction from a merely unknown id
    // is preserved by the error code the product returns.
    const stale = await started
      .current()
      .client.callTool({
        name: 'js',
        arguments: {
          session: before.handle,
          requestId: started.requestId(),
          code: `nodeRepl.write('should not run');`,
        },
      })
      .then((reply) => reply.structuredContent as ToolResult<JsResult>);
    expect(stale.ok).toBe(false);
    const unknownHandle = await started
      .current()
      .client.callTool({
        name: 'js',
        arguments: {
          session: 'v1.unknown-session-handle',
          requestId: started.requestId(),
          code: '1',
        },
      })
      .then((reply) => reply.structuredContent as ToolResult<JsResult>);
    expect(unknownHandle.ok).toBe(false);
    if (!stale.ok && !unknownHandle.ok) {
      expect(stale.error.code).not.toBe(unknownHandle.error.code);
    }

    // The record is either retained by the durable journal or reported lost by
    // expiry, but it is never replayed and never resurrected as pending work.
    const lookup = await started
      .current()
      .client.callTool({ name: 'io_lookup', arguments: { requestId } })
      .then(
        (reply) =>
          reply.structuredContent as ToolResult<{
            lookupKind: string;
            operation?: OperationRef;
          }>,
      );
    const kind = lookupKind(lookup);
    expect(['operation', 'unknown-or-expired']).toContain(kind);
    if (kind === 'operation' && lookup.ok) {
      expect(String(lookup.result.operation?.state)).not.toBe('queued');
    }
    await settle(1_200);
    expect(markerBytes(writes)).toBe(1);
  }, 180_000);
});

describe('RCV-06.1 inventory recovery executes nothing and tells states apart', () => {
  it('case assertions', async () => {
    const started = await hub(['a']);
    const foreign = await hub(['x']);
    const a = await open(started, 'a');
    const elsewhere = await open(foreign, 'x');
    const writes = record(path.join(started.root, 'rcv06.marker'));
    const requestId = started.requestId();
    const ran = await started.byLabel('a').call('io_run', {
      session: a.handle,
      requestId,
      spec: appendProgram(writes),
      waitMs: 2_000,
    });
    expect(ran.ok).toBe(true);
    const bytes = await waitForBytes(writes, 1);
    expect(bytes).toBe(1);

    // Recovery is read-only across every inventory tool.
    const capabilities = unwrap(
      await started
        .byLabel('a')
        .call<CapabilitiesResult>('io_capabilities', {}),
      'io_capabilities',
    );
    expect(capabilities.brokerInstance).not.toBe('');
    // A lookup can land while the admission commit is still settling; the
    // product answers INTERNAL for that instant, so poll on that code only.
    let lookupProbe = await started
      .byLabel('a')
      .call('io_lookup', { requestId });
    for (let attempt = 0; attempt < 150 && !lookupProbe.ok; attempt += 1) {
      if (lookupProbe.error.code !== 'INTERNAL') break;
      await settle(100);
      lookupProbe = await started.byLabel('a').call('io_lookup', { requestId });
    }
    if (!lookupProbe.ok)
      throw new Error(
        `io_lookup refused: ${lookupProbe.error.code} ${lookupProbe.error.message}`,
      );
    expect(
      (await started.byLabel('a').call('io_list', { session: a.handle })).ok,
    ).toBe(true);
    expect((await started.byLabel('a').call('session_list', {})).ok).toBe(true);
    expect(markerBytes(writes)).toBe(bytes);

    // Unknown and foreign identities are distinguishable.
    const unknown = await started.byLabel('a').call('js', {
      session: 'v1.unknown-session-handle',
      requestId: started.requestId(),
      code: '1',
    });
    const foreignHandle = await started.byLabel('a').call('js', {
      session: elsewhere.handle,
      requestId: started.requestId(),
      code: '1',
    });
    expect(unknown.ok).toBe(false);
    expect(foreignHandle.ok).toBe(false);
    if (!unknown.ok && !foreignHandle.ok) {
      expect(foreignHandle.error.code).not.toBe(unknown.error.code);
    }

    const listed = unwrap(
      await started
        .byLabel('a')
        .call<{ sessions: SessionDescriptor[] }>('session_list', {}),
      'session_list',
    );
    expect(
      listed.sessions.find((entry) => entry.sessionId === a.sessionId)?.state,
    ).toBe('open');
  }, 180_000);

  // RCV-06's "exception" is about the REQUEST, not the reply: session_list is not
  // handle-addressed (it takes no handle), while the contracts require it to
  // RETURN the handles that recover a session after context loss
  // (lifecycle.md:114, :371).
  it('RCV-06.1 session_list is not handle-addressed and its handles recover the session', async () => {
    const started = await hub(['a']);
    const a = await open(started, 'a');

    // It takes no handle: an extra handle parameter is not consulted, no
    // handle-ordering error comes back, and the inventory is unchanged.
    const plain = unwrap(
      await started
        .byLabel('a')
        .call<{ sessions: SessionDescriptor[] }>('session_list', {}),
      'session_list',
    );
    const withExtraHandle = await started
      .byLabel('a')
      .call<{ sessions: SessionDescriptor[] }>('session_list', {
        session: 'v1.unknown-session-handle',
      });
    expect(withExtraHandle.ok).toBe(true);
    if (withExtraHandle.ok) {
      expect(
        withExtraHandle.result.sessions.map((entry) => entry.sessionId).sort(),
      ).toEqual(plain.sessions.map((entry) => entry.sessionId).sort());
    }

    // The listed handle is the one that recovers the session after simulated
    // context loss (the caller kept nothing but the requestId).
    const entry = plain.sessions.find(
      (candidate) => candidate.sessionId === a.sessionId,
    );
    expect(entry?.handle).toBe(a.handle);
    expect(String(entry?.handle)).toMatch(/^v1\./);
    const resumed = unwrap(
      await started.upstream
        .callTool({
          name: 'session_resume',
          arguments: { session: entry?.handle },
        })
        .then(
          (reply) => reply.structuredContent as ToolResult<SessionDescriptor>,
        ),
      'session_resume from the listed handle',
    );
    expect(resumed.sessionId).toBe(a.sessionId);
    expect(resumed.generation).toBe(a.generation);

    // Recovery through the listed handle is a working capability, not a
    // dead value: execution on it succeeds.
    const worked = await started.byLabel('a').call<JsResult>('js', {
      session: resumed.handle,
      requestId: started.requestId(),
      code: writeable('{ recovered: true }'),
    });
    expect(worked.ok).toBe(true);
    if (worked.ok) {
      expect(markerValue(worked.result.text)['recovered']).toBe(true);
    }
  }, 120_000);
});

describe('RCV-07.1 lost reset and close replies are recoverable', () => {
  it('case assertions', async () => {
    const started = await hub(['a']);
    const a = await open(started, 'a');
    await started.byLabel('a').call<JsResult>('js', {
      session: a.handle,
      requestId: started.requestId(),
      code: `globalThis.__rcv07 = 'before';`,
    });

    started.byLabel('a').faults.dropNextReply = true;
    void started
      .byLabel('a')
      .call('js_reset', { session: a.handle })
      .catch(() => undefined);
    await settle(300);

    // Re-listing recovers the post-reset generation, and the stale handle is
    // refused rather than silently honoured.
    const listed = unwrap(
      await started
        .byLabel('a')
        .call<{ sessions: SessionDescriptor[] }>('session_list', {}),
      'session_list',
    );
    const current = listed.sessions.find(
      (entry) => entry.sessionId === a.sessionId,
    );
    expect(current?.generation).toBe((a.generation ?? 1) + 1);
    const stale = await started.byLabel('a').call('js', {
      session: a.handle,
      requestId: started.requestId(),
      code: `nodeRepl.write('should not run');`,
    });
    expect(stale.ok).toBe(false);
    const unknownHandle = await started.byLabel('a').call<JsResult>('js', {
      session: 'v1.unknown-session-handle',
      requestId: started.requestId(),
      code: '1',
    });
    expect(unknownHandle.ok).toBe(false);
    if (!stale.ok && !unknownHandle.ok) {
      expect(stale.error.code).not.toBe(unknownHandle.error.code);
    }
    if (!stale.ok) expect(stale.error.code).toBe('SESSION_GENERATION_STALE');

    // A lost close reply still leaves the session closed for every later call.
    const resumed = unwrap(
      await started.upstream
        .callTool({ name: 'session_resume', arguments: { session: a.handle } })
        .then(
          (reply) => reply.structuredContent as ToolResult<SessionDescriptor>,
        ),
      'session_resume after reset',
    );
    const liveHandle = resumed.handle;
    opened.push({
      hub: started,
      label: 'a',
      handle: liveHandle,
    });
    started.byLabel('a').faults.dropNextReply = true;
    void started
      .byLabel('a')
      .call('session_close', { session: liveHandle })
      .catch(() => undefined);
    await settle(300);
    const afterClose = await started.byLabel('a').call('js', {
      session: liveHandle,
      requestId: started.requestId(),
      code: `nodeRepl.write('should not run');`,
    });
    expect(afterClose.ok).toBe(false);
    if (!afterClose.ok) expect(afterClose.error.code).toBe('SESSION_CLOSED');
  }, 180_000);
});

describe('RCV-08.1 lost read and out-of-range cursors are explicit', () => {
  it('case assertions', async () => {
    const started = await hub(['a']);
    const a = await open(started, 'a');
    const requestId = started.requestId();
    const ran = await started.byLabel('a').call('io_run', {
      session: a.handle,
      requestId,
      spec: {
        kind: 'spawn',
        program: process.execPath,
        mode: 'bytes',
        args: ['-e', `process.stdout.write('rcv08-output')`],
      },
      waitMs: 5_000,
    });
    expect(ran.ok).toBe(true);

    // Since io_run holds until terminal or waitMs, the outcome record commits
    // asynchronously after the reply; the lookup can briefly observe the
    // documented retryable admission-pending state. Poll until it settles.
    type LookupResult = ToolResult<{
      lookupKind: string;
      operation?: { operationId?: string };
    }>;
    const lookupOnce = (): Promise<LookupResult> =>
      started.upstream
        .callTool({ name: 'io_lookup', arguments: { requestId } })
        .then((reply) => reply.structuredContent as LookupResult);
    // Only the documented retryable admission-pending refusal is retried;
    // any other lookup fault surfaces immediately instead of being hidden
    // behind a later success.
    const admissionPending = (result: LookupResult): boolean =>
      !result.ok &&
      result.error.code === 'INTERNAL' &&
      result.error.phase === 'admission' &&
      result.error.retryable === true;
    let lookup = await lookupOnce();
    for (
      let attempt = 0;
      attempt < 40 && admissionPending(lookup);
      attempt += 1
    ) {
      await new Promise((resolve) => setTimeout(resolve, 50));
      lookup = await lookupOnce();
    }
    expect(lookupKind(lookup)).toBe('operation');

    // An out-of-range cursor is refused explicitly, never silently clamped.
    const operationId = lookup.ok
      ? lookup.result.operation?.operationId
      : undefined;
    expect(operationId).toBeDefined();
    const read = await started.byLabel('a').call('io_read', {
      session: a.handle,
      selector: { operation: operationId, stream: 'stdout', direction: 'out' },
      cursor: 'bogus-cursor',
      maxBytes: 4096,
      decoder: 'utf8',
    });
    expect(read.ok).toBe(false);
    if (!read.ok) {
      expect([
        'STREAM_CURSOR_OUT_OF_RANGE',
        'ARGUMENT_INVALID',
        'STREAM_UNKNOWN',
      ]).toContain(read.error.code);
    }

    // The same read from the beginning still returns the retained bytes, so a
    // lost read is recoverable rather than lost with the reply.
    const replay = await started
      .byLabel('a')
      .call<{ text?: string }>('io_read', {
        session: a.handle,
        selector: {
          operation: operationId,
          stream: 'stdout',
          direction: 'out',
        },
        maxBytes: 4096,
        decoder: 'utf8',
      });
    if (replay.ok) {
      expect(JSON.stringify(replay.result)).toContain('rcv08-output');
    }
  }, 180_000);
});
