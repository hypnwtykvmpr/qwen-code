/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * ACCEPTANCE TIME-01.1 .. TIME-01.7 and CAP-06.1: response timestamp metadata
 * and actionable diagnostics, observed by a client of the real broker.
 *
 * Every case drives the experimental broker's real MCP surface through
 * `fixtures/client-matrix/broker.ts`, which records each reply exactly as the
 * broker encoded it on the wire. Native operations run on the provisioned
 * native bundle.
 *
 * How time is controlled. The broker has no clock seam; its response path
 * reads `new Date()` in this process. Where a case needs a chosen broker
 * clock it fakes only the global `Date` with `vi.useFakeTimers({ toFake:
 * ['Date'] })` and `vi.setSystemTime`, which moves exactly what the broker's
 * response path reads and nothing else (timers are not faked). The
 * independent clock of the bracket validator is the original `Date.now` and
 * `performance.now` captured before any fake is installed
 * (`fixtures/client-matrix/clock-bracket.ts`), so a faked broker clock cannot
 * move it. The retry timestamp is moved by offsetting `performance.now`, the
 * monotonic source the admission service samples, and session idle expiry by
 * offsetting `Date.now`, which the session registry captures when the broker
 * is built. The OS clock itself is never changed.
 *
 * Known product defects are asserted with `it.fails`: the assertion is the
 * contract, unchanged, and vitest reports the case green only while the
 * product still violates it. A product fix turns those cases red, which is
 * the signal to drop `.fails`. Their clauses are not registrable until then.
 */

import { ChildProcess } from 'node:child_process';
import { createHash, randomBytes, randomUUID } from 'node:crypto';
import dgram from 'node:dgram';
import dns from 'node:dns';
import fs from 'node:fs';
import http from 'node:http';
import https from 'node:https';
import net from 'node:net';
import path from 'node:path';
import {
  EmptyResultSchema,
  McpError,
  type CallToolResult,
} from '@modelcontextprotocol/sdk/types.js';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { createDefaultLimits } from '../../src/io/limits.js';
import { RESPONSE_CLOCK_MARKER } from '../../src/io/mcp-response.js';
import type { RunResult, WaitResult } from '../../src/io/operations.js';
import type {
  CapabilitiesResult,
  DiagnosticBundle,
  JsResult,
  OperationError,
  OperationStatus,
  ResponseMetadata,
  SessionDescriptor,
  SessionPage,
  ToolResult,
} from '../../src/io/types.js';
import { sessionHandle } from '../../src/sessions/handles.js';
import {
  brokenNativeRoot,
  startMatrixBroker,
  type MatrixBroker,
  type MatrixBrokerOptions,
  type ToolCall,
} from './fixtures/client-matrix/broker.js';
import {
  aheadVerdict,
  MAX_AHEAD_MS,
  measureBracket,
  systemClock,
  type IndependentClock,
} from './fixtures/client-matrix/clock-bracket.js';

const brokers: MatrixBroker[] = [];
const cleanups: Array<() => void | Promise<void>> = [];
// Removing TZ again does not restore the host zone on every platform, so the
// host zone is restored by name.
const originalTz =
  process.env['TZ'] ?? Intl.DateTimeFormat().resolvedOptions().timeZone;
const originalDateNow = Date.now;
const originalPerformanceNow = performance.now;

async function broker(options?: MatrixBrokerOptions): Promise<MatrixBroker> {
  const started = await startMatrixBroker(options);
  brokers.push(started);
  return started;
}

function setTimeZone(zone: string | undefined): void {
  if (zone === undefined) delete process.env['TZ'];
  else process.env['TZ'] = zone;
}

afterEach(async () => {
  vi.useRealTimers();
  Date.now = originalDateNow;
  performance.now = originalPerformanceNow;
  setTimeZone(originalTz);
  for (const cleanup of cleanups.splice(0)) await cleanup();
  for (const started of brokers.splice(0)) await started.close();
});

const RFC3339_UTC_MS = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/;
const METADATA_KEYS = [
  'serverTime',
  'session',
  'utcOffsetMinutes',
  'visibleText',
];
const SESSION_KEYS = ['expiresAt', 'owner', 'state'];
const OWNER_KEYS = ['brokerInstance', 'generation', 'hostId', 'sessionId'];
// A valid 1x1 PNG.
const PNG_BASE64 =
  'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==';

function sha256(data: string | Buffer): string {
  return createHash('sha256').update(data).digest('hex');
}

/** The visible block the contract requires for a given metadata sample. */
function expectedVisible(response: ResponseMetadata): string {
  const offset = response.utcOffsetMinutes;
  const magnitude = Math.abs(offset);
  const hours = String(Math.floor(magnitude / 60)).padStart(2, '0');
  const minutes = String(magnitude % 60).padStart(2, '0');
  return `Time: ${response.serverTime} (local UTC${offset < 0 ? '-' : '+'}${hours}:${minutes})`;
}

/** One RFC3339 UTC sample inside the bracket, offset taken from that instant. */
function expectFresh(
  response: ResponseMetadata,
  before: number,
  after: number,
): void {
  expect(Object.keys(response).sort()).toEqual(METADATA_KEYS);
  expect(response.serverTime).toMatch(RFC3339_UTC_MS);
  const instant = Date.parse(response.serverTime);
  expect(instant).toBeGreaterThanOrEqual(before);
  expect(instant).toBeLessThanOrEqual(after);
  // Same-instant offset: local minus UTC, positive east, at serverTime itself.
  // `+ 0` folds a negative zero: JSON, which a peer reads, has no -0.
  expect(response.utcOffsetMinutes + 0).toBe(
    -new Date(response.serverTime).getTimezoneOffset() + 0,
  );
  expect(response.visibleText).toBe(expectedVisible(response));
}

/** Every public projection of one reply carries the same single sample. */
function expectOneSample(call: ToolCall<unknown>): ResponseMetadata {
  const response = call.envelope.response;
  const meta = call.reply._meta as { response?: ResponseMetadata } | undefined;
  expect(meta?.response).toEqual(response);
  const clocks = call.reply.content.filter(
    (block) =>
      block.type === 'text' &&
      (block._meta as Record<string, unknown> | undefined)?.[
        RESPONSE_CLOCK_MARKER
      ] === true,
  );
  expect(clocks).toHaveLength(1);
  expect(call.reply.content.at(-1)).toBe(clocks[0]);
  expect(clocks[0]).toMatchObject({ type: 'text', text: response.visibleText });
  return response;
}

async function bracketed<T>(
  run: () => Promise<T>,
): Promise<{ value: T; before: number; after: number }> {
  const before = systemClock.wall();
  const value = await run();
  const after = systemClock.wall();
  return { value, before, after };
}

/** Polls a real condition; the bound only limits a broken run. */
async function waitFor<T>(
  read: () => Promise<T>,
  done: (value: T) => boolean,
  label: string,
): Promise<T> {
  for (let poll = 0; poll < 2_000; poll += 1) {
    const value = await read();
    if (done(value)) return value;
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  throw new Error(`condition never held: ${label}`);
}

/** Waits until the real wall clock has passed an observed instant. */
async function clockPast(iso: string): Promise<void> {
  const instant = Date.parse(iso);
  while (systemClock.wall() <= instant)
    await new Promise((resolve) => setImmediate(resolve));
}

function nodeSpawn(script: string, extra: Record<string, unknown> = {}) {
  return {
    kind: 'spawn',
    program: process.execPath,
    mode: 'bytes',
    args: ['-e', script],
    ...extra,
  };
}

async function runSettled(
  b: MatrixBroker,
  spec: Record<string, unknown>,
  requestId = b.requestId(),
): Promise<{ run: ToolCall<RunResult>; status: OperationStatus }> {
  const session = await b.session();
  const run = await b.call<RunResult>('io_run', {
    session,
    requestId,
    spec,
    waitMs: 5_000,
  });
  if (!run.envelope.ok)
    throw new Error(`io_run refused: ${JSON.stringify(run.envelope.error)}`);
  const operation = run.envelope.result.operation.operationId;
  const status = await waitFor(
    () => b.ok<OperationStatus>('io_status', { session, operation }),
    (value) => value.terminal !== null && value.cleanupComplete,
    `operation ${operation} settled`,
  );
  return { run, status };
}

type OperationLookup = { lookupKind: string; operation: OperationStatus };

/**
 * io_lookup for a request whose record may still be committing. The broker
 * answers a pending commit with a retryable error whose next step is to retry
 * the lookup, so the client retries exactly then and never otherwise.
 */
async function settledLookup(
  b: MatrixBroker,
  requestId: string,
): Promise<{ result: OperationLookup; response: ResponseMetadata }> {
  for (let poll = 0; poll < 2_000; poll += 1) {
    const lookup = await b.call<OperationLookup>('io_lookup', { requestId });
    if (lookup.envelope.ok)
      return {
        result: lookup.envelope.result,
        response: lookup.envelope.response,
      };
    if (lookup.envelope.error.retryable !== true)
      throw new Error(
        `io_lookup failed: ${JSON.stringify(lookup.envelope.error)}`,
      );
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  throw new Error('io_lookup never settled');
}

function refusal(call: ToolCall<unknown>): OperationError {
  if (call.envelope.ok) throw new Error('the call unexpectedly succeeded');
  return call.envelope.error;
}

function textBlocks(reply: CallToolResult): string[] {
  return reply.content.flatMap((block) =>
    block.type === 'text' ? [block.text] : [],
  );
}

function errorData(error: unknown): { response?: ResponseMetadata } {
  if (!(error instanceof McpError)) throw error;
  return (error.data ?? {}) as { response?: ResponseMetadata };
}

describe('TIME-01.1 fresh response metadata at emission', () => {
  it('TIME-01.1 stamps one RFC3339 UTC sample with its same-instant offset on success and error replies', async () => {
    const b = await broker();
    const samples: ResponseMetadata[] = [];
    const replies: Array<() => Promise<ToolCall<unknown>>> = [
      () => b.call('io_capabilities'),
      async () =>
        b.call('session_open', { requestId: b.requestId(), cwd: b.root }),
      async () =>
        b.call('js', {
          session: await b.session(),
          requestId: b.requestId(),
          code: 'nodeRepl.write("ok")',
        }),
      // A generated error reply.
      async () =>
        b.call('io_status', {
          session: await b.session(),
          operation: 'op.00000000000000000000000000000000',
        }),
      () => b.call('io_lookup', { requestId: 'not-a-request-id' }),
    ];
    for (const reply of replies) {
      const { value, before, after } = await bracketed(reply);
      const response = expectOneSample(value);
      expectFresh(response, before, after);
      samples.push(response);
    }
    expect(samples.filter((sample) => sample.session === null)).toHaveLength(2);
    // io_capabilities reports the same emission sample in its result.
    const caps = await b.call<CapabilitiesResult>('io_capabilities');
    if (!caps.envelope.ok) throw new Error('io_capabilities failed');
    expect(caps.envelope.result.serverTime).toBe(
      caps.envelope.response.serverTime,
    );
    // Error replies carry the same metadata, not a different shape.
    expect(refusal(await replies[3]!()).code).toBe('OPERATION_UNKNOWN');
  });

  it('TIME-01.1 derives utcOffsetMinutes from the sampled instant across a DST transition', async () => {
    const b = await broker();
    setTimeZone('America/New_York');
    vi.useFakeTimers({ toFake: ['Date'] });
    const observed: Array<[string, number]> = [];
    // 2026-03-08 07:00Z is 03:00 EDT: one millisecond either side differs.
    for (const instant of [
      '2026-03-08T06:59:59.999Z',
      '2026-03-08T07:00:00.000Z',
      '2026-11-01T05:59:59.999Z',
      '2026-11-01T06:00:00.000Z',
    ]) {
      vi.setSystemTime(new Date(instant));
      const call = await b.call('io_capabilities');
      const response = expectOneSample(call);
      observed.push([response.serverTime, response.utcOffsetMinutes]);
      expect(response.visibleText).toBe(expectedVisible(response));
    }
    expect(observed).toEqual([
      ['2026-03-08T06:59:59.999Z', -300],
      ['2026-03-08T07:00:00.000Z', -240],
      ['2026-11-01T05:59:59.999Z', -240],
      ['2026-11-01T06:00:00.000Z', -300],
    ]);
  });

  it('TIME-01.1 keeps cached execution times and gives a deduplicated reply fresh outer metadata', async () => {
    const b = await broker();
    const session = await b.session();
    const jsArgs = {
      session,
      requestId: b.requestId(),
      code: 'await new Promise((resolve) => setTimeout(resolve, 5)); nodeRepl.write("cached")',
    };
    const first = await b.call<JsResult>('js', jsArgs);
    await clockPast(first.envelope.response.serverTime);
    const {
      value: second,
      before,
      after,
    } = await bracketed(() => b.call<JsResult>('js', jsArgs));
    if (!first.envelope.ok || !second.envelope.ok) throw new Error('js failed');
    expect(second.envelope.result).toEqual(first.envelope.result);
    expectFresh(second.envelope.response, before, after);
    expect(Date.parse(second.envelope.response.serverTime)).toBeGreaterThan(
      Date.parse(first.envelope.response.serverTime),
    );

    const requestId = b.requestId();
    const spec = nodeSpawn('process.stdout.write("op")');
    const { run, status } = await runSettled(b, spec, requestId);
    // The retry is a deduplication read of a committed record: wait until the
    // broker's own lookup reports the record committed. Retrying while the
    // post-terminal commit is still queued hits a separate retry-path defect
    // (a non-retryable INTERNAL instead of the cached result; see report).
    await settledLookup(b, requestId);
    await clockPast(run.envelope.response.serverTime);
    const replay = await bracketed(() =>
      b.call<RunResult>('io_run', { session, requestId, spec, waitMs: 1 }),
    );
    if (!replay.value.envelope.ok)
      throw new Error(
        `io_run replay failed: ${JSON.stringify(replay.value.envelope)}`,
      );
    expect(replay.value.envelope.result.operation.operationId).toBe(
      status.operationId,
    );
    expect(replay.value.envelope.result.status.startedAt).toBe(
      status.startedAt,
    );
    expectFresh(replay.value.envelope.response, replay.before, replay.after);

    const openArgs = { requestId: b.requestId(), cwd: b.root };
    const opened = await b.call<SessionDescriptor>('session_open', openArgs);
    await clockPast(opened.envelope.response.serverTime);
    const reopened = await bracketed(() =>
      b.call<SessionDescriptor>('session_open', openArgs),
    );
    if (!opened.envelope.ok || !reopened.value.envelope.ok)
      throw new Error('session_open failed');
    expect(reopened.value.envelope.result.createdAt).toBe(
      opened.envelope.result.createdAt,
    );
    expect(reopened.value.envelope.result.sessionId).toBe(
      opened.envelope.result.sessionId,
    );
    expectFresh(
      reopened.value.envelope.response,
      reopened.before,
      reopened.after,
    );
  });

  it('TIME-01.1 adds and reads no caller-supplied wall-time input', async () => {
    const b = await broker();
    const listed = await b.client!.listTools();
    const wallTime =
      /^(serverTime|utcOffset\w*|now|wallTime|clientTime|currentTime|localTime|timestamp|date|time|timeZone|tz|clock)$/i;
    for (const tool of listed.tools) {
      const properties = Object.keys(
        (tool.inputSchema as { properties?: Record<string, unknown> })
          .properties ?? {},
      );
      expect(
        properties.filter((name) => wallTime.test(name)),
        tool.name,
      ).toEqual([]);
    }
    const supplied = '2001-02-03T04:05:06.007Z';
    const { value, before, after } = await bracketed(() =>
      b.client!.callTool({
        name: 'io_capabilities',
        arguments: { serverTime: supplied, utcOffsetMinutes: 777 },
        _meta: { serverTime: supplied, utcOffsetMinutes: 777 },
      }),
    );
    const envelope = (value as CallToolResult)
      .structuredContent as unknown as ToolResult<unknown>;
    expectFresh(envelope.response, before, after);
    expect(envelope.response.serverTime).not.toBe(supplied);
    expect(envelope.response.utcOffsetMinutes).not.toBe(777);
  });

  it('TIME-01.1 never replies to a notification and promises nothing for a lost request', async () => {
    const raw = await broker({ mode: 'raw' });
    const before = raw.wire.length;
    await raw.notify({
      jsonrpc: '2.0',
      method: 'notifications/cancelled',
      params: { requestId: 4242, reason: 'client-matrix' },
    });
    await raw.notify({ jsonrpc: '2.0', method: 'notifications/client-matrix' });
    const ping = await raw.rpc({ jsonrpc: '2.0', id: 77, method: 'ping' });
    // The ping reply is the only message the broker produced.
    expect(raw.wire.slice(before)).toEqual([ping]);
    expect(ping.message).toMatchObject({ id: 77, result: {} });

    const b = await broker();
    const transport = b.client!.transport!;
    const send = transport.send.bind(transport);
    let droppedId: string | number | null = null;
    let dropped!: () => void;
    const droppedSeen = new Promise<void>((resolve) => (dropped = resolve));
    transport.send = async (message, options) => {
      if (
        droppedId === null &&
        'method' in message &&
        message.method === 'tools/call' &&
        'id' in message
      ) {
        // Lost in transit: the broker never receives this request.
        droppedId = message.id;
        dropped();
        return;
      }
      return send(message, options);
    };
    const abort = new AbortController();
    const lost = b.client!.callTool(
      { name: 'io_capabilities', arguments: {} },
      undefined,
      { signal: abort.signal },
    );
    await droppedSeen;
    abort.abort('lost before the broker could reply');
    const outcome = await lost.then(
      () => 'replied',
      (error: unknown) => error,
    );
    expect(outcome).not.toBe('replied');
    expect(JSON.stringify(outcome ?? null)).not.toContain('serverTime');
    // The broker is alive and answers the next request, never the lost one.
    await b.call('io_capabilities');
    expect(droppedId).not.toBeNull();
    expect(
      b.wire.filter(
        (entry) => 'id' in entry.message && entry.message.id === droppedId,
      ),
    ).toEqual([]);
  });
});

const OUTPUT_BYTES = 200_000;

/**
 * Produces output far larger than a small managed result ceiling and reads it
 * through the preview (io_wait) and the retained reader (io_read, two pages).
 *
 * The mandatory reply (status, envelope and response metadata) fits the
 * ceiling here, so the clause allows no refusal: the metadata space is
 * reserved first and the output is truncated or paged into what remains
 * (api.md: RESPONSE_TOO_LARGE only for metadata that cannot be split within
 * the ceiling). Each reply must succeed, carry output bytes and fit the cap.
 */
async function pagedWithinCap(fill: string) {
  const limits = createDefaultLimits();
  limits.managed.resultMaxBytes = 32_768;
  limits.bytes.modelPreviewDefault = 262_144;
  limits.bytes.modelPreviewTokenBudget = 1_000_000;
  const b = await broker({ limits });
  const session = await b.session();
  const { status } = await runSettled(
    b,
    nodeSpawn(`process.stdout.write('${fill}'.repeat(${OUTPUT_BYTES}))`),
  );
  const wait = await b.call<WaitResult>('io_wait', {
    session,
    operation: status.operationId,
    cursor: { stdout: 0 },
    // The bytes already exist; a wait budget that is spent omits the preview.
    maxWaitMs: 5_000,
  });
  if (!wait.envelope.ok)
    throw new Error(`io_wait refused: ${JSON.stringify(wait.envelope.error)}`);
  const preview = wait.envelope.result.output?.streams.find(
    (stream) => stream.name === 'stdout',
  );
  expect(preview?.text.length ?? 0).toBeGreaterThan(0);
  expect(preview?.text.length ?? 0).toBeLessThan(OUTPUT_BYTES);
  expect(preview?.truncated).toBe(true);

  const selector = {
    operation: status.operationId,
    streamNumber: 1,
    direction: 'out',
  };
  const pages: Array<ToolCall<{ data: string; cursor: number }>> = [];
  let cursor = 0;
  for (let page = 0; page < 2; page += 1) {
    const read = await b.call<{ data: string; cursor: number }>('io_read', {
      session,
      selector,
      cursor,
      maxBytes: 262_144,
      decoder: 'utf-8',
    });
    if (!read.envelope.ok)
      throw new Error(
        `io_read refused: ${JSON.stringify(read.envelope.error)}`,
      );
    const data = read.envelope.result.data;
    expect(data.length).toBeGreaterThan(0);
    expect(data).toBe(fill.repeat(data.length));
    expect(read.envelope.result.cursor).toBe(cursor + data.length);
    expect(read.envelope.result.cursor).toBeLessThan(OUTPUT_BYTES);
    cursor = read.envelope.result.cursor;
    pages.push(read);
  }
  return {
    cap: limits.managed.resultMaxBytes,
    calls: [wait, ...pages] as Array<ToolCall<unknown>>,
  };
}

describe('TIME-01.2 separate visible block and payload preservation', () => {
  it('TIME-01.2 keeps stdout and image payloads byte-identical with the visible block appended separately', async () => {
    const b = await broker();
    // The payload deliberately contains text shaped like a visible block.
    const payload =
      'Time: 2001-02-03T04:05:06.007Z (local UTC+00:00)\r\nAé漢字\n\ttail';
    const call = await b.call<JsResult>('js', {
      session: await b.session(),
      requestId: b.requestId(),
      code: `nodeRepl.write(${JSON.stringify(payload)}); await nodeRepl.emitImage('data:image/png;base64,${PNG_BASE64}');`,
    });
    if (!call.envelope.ok) throw new Error('js failed');
    const response = expectOneSample(call);
    const result = call.envelope.result;
    expect(result.terminal).toBe('succeeded');
    expect(sha256(result.text)).toBe(sha256(payload));
    expect(result.images).toEqual([
      { mimeType: 'image/png', data: PNG_BASE64 },
    ]);
    expect(sha256(Buffer.from(result.images[0]!.data, 'base64'))).toBe(
      sha256(Buffer.from(PNG_BASE64, 'base64')),
    );
    // Legacy rendering first, unchanged; the clock block is appended last.
    const content = call.reply.content;
    expect(content).toHaveLength(4);
    expect(content[0]).toEqual({ type: 'text', text: payload });
    expect(content[1]).toEqual({
      type: 'image',
      data: PNG_BASE64,
      mimeType: 'image/png',
    });
    expect(content[2]).toMatchObject({ type: 'text' });
    expect(String((content[2] as { text: string }).text)).toMatch(
      /^JavaScript succeeded\. Execution: /,
    );
    for (const block of content.slice(0, 3)) {
      expect(JSON.stringify(block)).not.toContain(response.serverTime);
      expect(block).not.toHaveProperty('_meta');
    }
    // The structured result carries no metadata inside the payload.
    expect(Object.keys(result).sort()).toEqual(
      [
        'artifacts',
        'durationMs',
        'executionId',
        'generation',
        'images',
        'operations',
        'requestId',
        'sessionId',
        'stderrBytes',
        'stdoutBytes',
        'terminal',
        'text',
        'truncated',
      ].sort(),
    );
    // Compact: one line, bounded.
    expect(response.visibleText).not.toMatch(/[\r\n]/);
    expect(response.visibleText.length).toBeLessThanOrEqual(64);
  });

  it('TIME-01.2 keeps native stdout, artifact and decoded stream bytes identical', async () => {
    const b = await broker();
    const session = await b.session();
    const bytes = Buffer.from(Array.from({ length: 256 }, (_, i) => i));
    const { status } = await runSettled(
      b,
      nodeSpawn(
        `process.stdout.write(Buffer.from('${bytes.toString('base64')}', 'base64'))`,
        { output: { capture: 'artifact' } },
      ),
    );
    const operation = status.operationId;
    const read = await b.call<{ data: string; encoding: string }>('io_read', {
      session,
      selector: { operation, streamNumber: 1, direction: 'out' },
      cursor: 0,
      maxBytes: 4096,
      decoder: 'bytes',
    });
    if (!read.envelope.ok) throw new Error('io_read failed');
    expectOneSample(read);
    expect(read.envelope.result.encoding).toBe('base64');
    expect(sha256(Buffer.from(read.envelope.result.data, 'base64'))).toBe(
      sha256(bytes),
    );

    const settled = await waitFor(
      () => b.ok<OperationStatus>('io_status', { session, operation }),
      (value) => value.artifacts.length > 0,
      'artifact receipt',
    );
    const artifact = await b.call<{ data: string }>('io_artifact_read', {
      receipt: settled.artifacts[0]!.receiptId,
      cursor: 0,
      maxBytes: 4096,
      decoder: 'bytes',
    });
    if (!artifact.envelope.ok) throw new Error('io_artifact_read failed');
    expectOneSample(artifact);
    expect(sha256(Buffer.from(artifact.envelope.result.data, 'base64'))).toBe(
      sha256(bytes),
    );
    expect(fs.readFileSync(settled.artifacts[0]!.localPath!)).toEqual(bytes);

    const text = 'Time: 2001-02-03T04:05:06.007Z\r\nAé漢字 \u{1f600}\n';
    const decoded = await runSettled(
      b,
      nodeSpawn(`process.stdout.write(${JSON.stringify(text)})`),
    );
    const utf8 = await b.call<{ data: string }>('io_read', {
      session,
      selector: {
        operation: decoded.status.operationId,
        streamNumber: 1,
        direction: 'out',
      },
      cursor: 0,
      maxBytes: 4096,
      decoder: 'utf-8',
    });
    if (!utf8.envelope.ok) throw new Error('io_read utf-8 failed');
    expect(utf8.envelope.result.data).toBe(text);
    expect(textBlocks(utf8.reply).at(-1)).toBe(
      utf8.envelope.response.visibleText,
    );
  });

  it('TIME-01.2 reserves the response metadata before paging so the encoded managed reply fits managed.resultMaxBytes', async () => {
    const { cap, calls } = await pagedWithinCap('x');
    for (const call of calls) {
      expect(call.envelope.response.visibleText).toBe(
        expectedVisible(call.envelope.response),
      );
      expect(call.wire.bytes).toBeLessThanOrEqual(cap);
    }
  });
});

describe('TIME-01.3 JSON-RPC error data and metadata-only meaning', () => {
  it('TIME-01.3 carries the metadata in error data of JSON-RPC errors generated before dispatch', async () => {
    const raw = await broker({ mode: 'raw' });
    const cases: Array<{
      request: Record<string, unknown>;
      code: number;
      message: RegExp;
    }> = [
      {
        request: { jsonrpc: '2.0', id: 'unknown-method', method: 'no/such' },
        code: -32601,
        message: /^Method not found$/,
      },
      {
        request: {
          jsonrpc: '2.0',
          id: 'malformed',
          method: 'tools/call',
          params: { arguments: {} },
        },
        code: -32603,
        message: /expected string/,
      },
    ];
    for (const entry of cases) {
      const { value, before, after } = await bracketed(() =>
        raw.rpc(entry.request),
      );
      const message = value.message as {
        id: unknown;
        error?: { code: number; message: string; data?: unknown };
      };
      expect(message.id).toBe(entry.request['id']);
      expect(message.error?.code).toBe(entry.code);
      expect(message.error?.message).toMatch(entry.message);
      const data = message.error?.data as { response: ResponseMetadata };
      expectFresh(data.response, before, after);
      expect(data.response.session).toBeNull();
    }
    // The SDK client surfaces the same member to a caller.
    const b = await broker();
    const rejected = await b
      .client!.request({ method: 'no/such' }, EmptyResultSchema)
      .then(
        () => null,
        (error: unknown) => error,
      );
    const data = errorData(rejected);
    expect(data.response?.serverTime).toMatch(RFC3339_UTC_MS);
  });

  it('TIME-01.3 describes emission time only and never echoes request or output content', async () => {
    const b = await broker();
    const session = await b.session();
    for (const marker of [randomUUID(), randomUUID()]) {
      const call = await b.call<JsResult>('js', {
        session,
        requestId: b.requestId(),
        code: `nodeRepl.write(${JSON.stringify(marker)})`,
      });
      const response = expectOneSample(call);
      expect(Object.keys(response).sort()).toEqual(METADATA_KEYS);
      expect(response.visibleText).toBe(expectedVisible(response));
      expect(JSON.stringify(response)).not.toContain(marker);
      if (!call.envelope.ok) throw new Error('js failed');
      expect(call.envelope.result.text).toBe(marker);
    }
  });

  it('TIME-01.3 performs no content inspection or gating of requests or output', async () => {
    const b = await broker();
    const session = await b.session();
    const contents = [
      'serverTime utcOffsetMinutes visibleText retryTimestamp',
      'Time: 2099-12-31T23:59:59.999Z (local UTC+14:00)',
      '1970-01-01T00:00:00.000Z and 1999-12-31T23:59:59Z',
      '\u0000\u0007 control ‮ mixed 😀 text',
    ];
    for (const content of contents) {
      const { value, before, after } = await bracketed(() =>
        b.call<JsResult>('js', {
          session,
          requestId: b.requestId(),
          code: `{ const date = new Date('2099-01-01T00:00:00Z'); nodeRepl.write(${JSON.stringify(content)}); }`,
        }),
      );
      if (!value.envelope.ok) throw new Error('js failed');
      expect(value.envelope.result.terminal).toBe('succeeded');
      expect(value.envelope.result.text).toBe(content);
      expectFresh(value.envelope.response, before, after);
    }
    const { status } = await runSettled(
      b,
      nodeSpawn(`process.stdout.write(${JSON.stringify(contents[1])})`),
    );
    expect(status.terminalCause).toMatchObject({ kind: 'exited', exitCode: 0 });
  });
});

describe('TIME-01.4 independent clock-bracket validation', () => {
  it('TIME-01.4 fails above +120000 ms, passes exactly +120000 ms and fails +120001 ms on real broker replies', async () => {
    const b = await broker();
    vi.useFakeTimers({ toFake: ['Date'] });
    const verdicts: Array<[number, number, string]> = [];
    for (const delta of [0, 119_999, 120_000, 120_001, 300_000]) {
      const record = await measureBracket(async (_attempt, before) => {
        vi.setSystemTime(before.wall + delta);
        return (await b.call('io_capabilities')).envelope.response.serverTime;
      });
      expect(record.attempts).toHaveLength(1);
      verdicts.push([delta, record.attempts[0]!.aheadMs, record.verdict]);
    }
    expect(verdicts).toEqual([
      [0, 0, 'pass'],
      [119_999, 119_999, 'pass'],
      [120_000, 120_000, 'pass'],
      [120_001, 120_001, 'fail'],
      [300_000, 300_000, 'fail'],
    ]);
    expect(MAX_AHEAD_MS).toBe(120_000);
    const wall = Date.UTC(2026, 0, 1);
    expect(aheadVerdict(new Date(wall + 120_000).toISOString(), wall)).toEqual({
      aheadMs: 120_000,
      pass: true,
    });
    expect(aheadVerdict(new Date(wall + 120_001).toISOString(), wall)).toEqual({
      aheadMs: 120_001,
      pass: false,
    });
  });

  it('TIME-01.4 brackets emission with independent samples and compares UTC instants without applying the offset twice', async () => {
    const b = await broker();
    for (const zone of ['Pacific/Kiritimati', 'Pacific/Pago_Pago', 'UTC']) {
      setTimeZone(zone);
      let response: ResponseMetadata | null = null;
      const record = await measureBracket(async () => {
        response = (await b.call('io_capabilities')).envelope.response;
        return response.serverTime;
      });
      const sample = response as unknown as ResponseMetadata;
      const attempt = record.attempts[0]!;
      expect(record.verdict).toBe('pass');
      const instant = Date.parse(attempt.serverTime);
      expect(instant).toBeGreaterThanOrEqual(attempt.before.wall);
      expect(instant).toBeLessThanOrEqual(attempt.after.wall);
      expect(sample.utcOffsetMinutes + 0).toBe(
        { 'Pacific/Kiritimati': 840, 'Pacific/Pago_Pago': -660, UTC: 0 }[zone],
      );
      // Reading the UTC stamp as local time would apply the offset again.
      const doubled =
        Date.parse(attempt.serverTime.replace('Z', '')) - attempt.before.wall;
      expect(Math.abs(doubled - attempt.aheadMs)).toBe(
        Math.abs(sample.utcOffsetMinutes) * 60_000,
      );
    }
  });

  it('TIME-01.4 classifies a clock step during emission and repeats the measurement', async () => {
    const b = await broker();
    vi.useFakeTimers({ toFake: ['Date'] });
    for (const step of [200_000, -200_000]) {
      let offset = 0;
      // The OS clock read by both the broker and the independent wall sampler
      // steps once, inside the first bracket.
      const clock: IndependentClock = {
        wall: () => systemClock.wall() + offset,
        mono: () => systemClock.mono(),
      };
      const record = await measureBracket(async (attempt) => {
        if (attempt === 0) offset = step;
        vi.setSystemTime(systemClock.wall() + offset);
        return (await b.call('io_capabilities')).envelope.response.serverTime;
      }, clock);
      expect(record.attempts).toHaveLength(2);
      expect(record.attempts[0]).toMatchObject({
        classification: step > 0 ? 'clock-step-forward' : 'clock-step-backward',
        verdict: null,
      });
      // A single unbracketed comparison would have mislabeled this attempt.
      if (step > 0)
        expect(record.attempts[0]!.aheadMs).toBeGreaterThan(MAX_AHEAD_MS);
      expect(record.attempts[1]).toMatchObject({
        classification: 'measured',
        verdict: 'pass',
      });
      expect(record.verdict).toBe('pass');
    }
  });
});

describe('TIME-01.5 separate from request-ID skew and retry bookkeeping', () => {
  it('TIME-01.5 keeps output-time validation separate from the five-minute request-ID skew rule', async () => {
    const b = await broker();
    const stamp = b.runtime.admission.retryTimestamp() + 240_000;
    const admitted = await bracketed(() =>
      b.call<SessionDescriptor>('session_open', {
        requestId: b.requestId(stamp),
        cwd: b.root,
      }),
    );
    // A request ID four minutes ahead is admitted by the skew rule ...
    expect(admitted.value.envelope.ok).toBe(true);
    expectFresh(
      admitted.value.envelope.response,
      admitted.before,
      admitted.after,
    );
    expect(
      stamp - Date.parse(admitted.value.envelope.response.serverTime),
    ).toBeGreaterThan(200_000);
    // ... while metadata four minutes ahead fails output-time validation.
    expect(
      aheadVerdict(new Date(stamp).toISOString(), admitted.before).pass,
    ).toBe(false);

    const skewed = await bracketed(() =>
      b.call('session_open', {
        requestId: b.requestId(b.runtime.admission.retryTimestamp() + 360_000),
        cwd: b.root,
      }),
    );
    expect(refusal(skewed.value).code).toBe('REQUEST_CLOCK_SKEW');
    expectFresh(skewed.value.envelope.response, skewed.before, skewed.after);
    expect(
      aheadVerdict(skewed.value.envelope.response.serverTime, skewed.before)
        .pass,
    ).toBe(true);
  });

  it('TIME-01.5 never presents retryTimestamp as the current time and never advances metadata to it', async () => {
    const b = await broker();
    const first = await b.ok<CapabilitiesResult>('io_capabilities');
    // Move the saved retry timestamp ten minutes ahead of the wall clock.
    performance.now = () => originalPerformanceNow.call(performance) + 600_000;
    const advanced = await b.ok<CapabilitiesResult>('io_capabilities');
    performance.now = originalPerformanceNow;
    expect(advanced.retryTimestamp).toBeGreaterThanOrEqual(
      first.retryTimestamp + 590_000,
    );

    const { value, before, after } = await bracketed(() =>
      b.call<CapabilitiesResult>('io_capabilities'),
    );
    if (!value.envelope.ok) throw new Error('io_capabilities failed');
    const saved = value.envelope.result.retryTimestamp;
    // The saved timestamp never moves backward ...
    expect(saved).toBeGreaterThanOrEqual(advanced.retryTimestamp);
    expect(saved - after).toBeGreaterThan(500_000);
    // ... and the response clock stays on the OS clock.
    expectFresh(value.envelope.response, before, after);
    expect(value.envelope.result.serverTime).toBe(
      value.envelope.response.serverTime,
    );
    const savedIso = new Date(saved).toISOString();
    for (const text of textBlocks(value.reply)) {
      expect(text).not.toContain(savedIso.slice(0, 16));
    }
    expect(
      textBlocks(value.reply).filter((text) => text.includes('Time: ')),
    ).toEqual([value.envelope.response.visibleText]);
  });

  it('TIME-01.5 covers produced response metadata only, never dates inside scripts or output', async () => {
    const b = await broker();
    const stale = '1999-01-01T00:00:00.000Z';
    const future = '2099-01-01T00:00:00.000Z';
    const { value, before, after } = await bracketed(() =>
      b.call<JsResult>('js', {
        session: '',
        requestId: b.requestId(),
        code: '0',
      }),
    );
    // Even a refused call gets fresh metadata; its arguments are not dates.
    expectFresh(value.envelope.response, before, after);
    const call = await b.call<JsResult>('js', {
      session: await b.session(),
      requestId: b.requestId(),
      code: `nodeRepl.write(${JSON.stringify(`${stale} ${future}`)})`,
    });
    if (!call.envelope.ok) throw new Error('js failed');
    expect(call.envelope.result.text).toBe(`${stale} ${future}`);
    expect(
      aheadVerdict(call.envelope.response.serverTime, systemClock.wall()).pass,
    ).toBe(true);
    expect(call.envelope.response.serverTime).not.toBe(stale);
    expect(call.envelope.response.serverTime).not.toBe(future);
  });
});

interface HotPathWatch {
  readonly events: string[];
  restore(): void;
}

function hasNetworkTarget(args: unknown[]): boolean {
  let first = args[0];
  if (Array.isArray(first)) first = first[0];
  if (typeof first === 'number') return true;
  if (first !== null && typeof first === 'object')
    return 'port' in first && !('path' in first && first.path);
  return false;
}

/** Records (and with `refuse`, fails) every network, DNS or child launch. */
function watchHotPath(refuse: boolean): HotPathWatch {
  const events: string[] = [];
  const restores: Array<() => void> = [];
  const patch = <T extends object>(
    target: T,
    key: keyof T & string,
    label: string,
    networkOnly = false,
  ) => {
    const original = target[key] as unknown as (...args: unknown[]) => unknown;
    const replacement = function (this: unknown, ...args: unknown[]) {
      if (!networkOnly || hasNetworkTarget(args)) {
        events.push(label);
        if (refuse) throw new Error(`${label} unavailable`);
      }
      return Reflect.apply(original, this, args);
    };
    (target as Record<string, unknown>)[key] = replacement;
    restores.push(() => {
      (target as Record<string, unknown>)[key] = original;
    });
  };
  patch(net.Socket.prototype, 'connect', 'tcp-connect', true);
  patch(dgram.Socket.prototype, 'send', 'udp-send');
  patch(dns, 'lookup', 'dns-lookup');
  patch(dns, 'resolve', 'dns-resolve');
  patch(dns.promises, 'lookup', 'dns-lookup');
  patch(http, 'request', 'http-request');
  patch(http, 'get', 'http-get');
  patch(https, 'request', 'https-request');
  patch(https, 'get', 'https-get');
  patch(globalThis, 'fetch', 'fetch');
  // Every child_process launch path goes through ChildProcess#spawn.
  patch(
    ChildProcess.prototype as unknown as Record<string, unknown>,
    'spawn',
    'child-spawn',
  );
  return {
    events,
    restore: () => {
      for (const restore of restores.splice(0).reverse()) restore();
    },
  };
}

describe('TIME-01.6 direct OS clock and no hot-path dependency', () => {
  it('TIME-01.6 stamps exactly the clock the broker process reads, on success, error and pre-dispatch replies', async () => {
    const b = await broker();
    const fixed = Date.UTC(2031, 4, 6, 7, 8, 9, 123);
    vi.useFakeTimers({ toFake: ['Date'], now: fixed });
    const iso = new Date(fixed).toISOString();
    const responses: ResponseMetadata[] = [
      (await b.call('io_capabilities')).envelope.response,
      (await b.call('io_lookup', { requestId: 'not-a-request-id' })).envelope
        .response,
      (await b.call('session_list')).envelope.response,
    ];
    const rejected = await b
      .client!.request({ method: 'no/such' }, EmptyResultSchema)
      .then(
        () => null,
        (error: unknown) => error,
      );
    responses.push(errorData(rejected).response!);
    await b.client!.ping();
    const pinged = b.wire.at(-1)!.message as unknown as {
      result: { _meta: { response: ResponseMetadata } };
    };
    responses.push(pinged.result._meta.response);
    for (const response of responses) {
      expect(response.serverTime).toBe(iso);
      expect(response.utcOffsetMinutes + 0).toBe(
        -new Date(fixed).getTimezoneOffset() + 0,
      );
    }
  });

  it('TIME-01.6 makes zero network, DNS, time-service or child-process calls and changes no clock on the response path', async () => {
    const b = await broker();
    const session = await b.session();
    const startWall = systemClock.wall();
    const startMono = systemClock.mono();
    const before = b.wire.length;
    const watch = watchHotPath(false);
    cleanups.push(() => watch.restore());
    for (let round = 0; round < 3; round += 1) {
      await b.call('io_capabilities');
      await b.call('io_diagnose');
      await b.call('session_list');
      await b.call('io_artifact_list');
      await b.call('io_status', {
        session,
        operation: 'op.00000000000000000000000000000000',
      });
      await b.call('io_lookup', { requestId: 'not-a-request-id' });
      await b
        .client!.request({ method: 'no/such' }, EmptyResultSchema)
        .catch(() => undefined);
      await b.client!.ping();
    }
    watch.restore();
    expect(watch.events).toEqual([]);
    // Every message the broker sent was a reply: no request to any other MCP
    // server, client sampling or time service.
    const sent = b.wire.slice(before);
    expect(sent).toHaveLength(24);
    for (const entry of sent) {
      expect('method' in entry.message).toBe(false);
      expect('id' in entry.message).toBe(true);
    }
    // The OS wall clock did not step while the replies were produced.
    const drift =
      systemClock.wall() - startWall - (systemClock.mono() - startMono);
    expect(Math.abs(drift)).toBeLessThan(1_000);
  });

  it('TIME-01.6 keeps exact OS-clock metadata when every network and time service is unavailable', async () => {
    const b = await broker();
    const fixed = Date.UTC(2030, 0, 2, 3, 4, 5, 678);
    const watch = watchHotPath(true);
    cleanups.push(() => watch.restore());
    vi.useFakeTimers({ toFake: ['Date'], now: fixed });
    const caps = await b.call<CapabilitiesResult>('io_capabilities');
    const lookup = await b.call('io_lookup', { requestId: 'not-a-request-id' });
    vi.useRealTimers();
    watch.restore();
    expect(caps.envelope.ok).toBe(true);
    for (const call of [caps, lookup]) {
      expect(call.envelope.response.serverTime).toBe(
        new Date(fixed).toISOString(),
      );
    }
    expect(watch.events).toEqual([]);
  });
});

function sessionContext(descriptor: SessionDescriptor) {
  return {
    owner: {
      hostId: descriptor.hostId,
      brokerInstance: descriptor.brokerInstance,
      sessionId: descriptor.sessionId,
      generation: descriptor.generation,
    },
    state: descriptor.state,
    expiresAt: descriptor.expiresAt,
  };
}

function expectContextShape(response: ResponseMetadata): void {
  const context = response.session;
  expect(context).not.toBeNull();
  expect(Object.keys(context!).sort()).toEqual(SESSION_KEYS);
  expect(Object.keys(context!.owner).sort()).toEqual(OWNER_KEYS);
}

describe('TIME-01.7 shared response session context', () => {
  it('TIME-01.7 reports owner, state and expiry from the descriptor the reply returns', async () => {
    const b = await broker();
    const opened = await b.call<SessionDescriptor>('session_open', {
      requestId: b.requestId(),
      cwd: b.root,
    });
    if (!opened.envelope.ok) throw new Error('session_open failed');
    expectContextShape(opened.envelope.response);
    expect(opened.envelope.response.session).toEqual(
      sessionContext(opened.envelope.result),
    );
    const handle = opened.envelope.result.handle;
    for (const tool of ['session_update', 'session_resume'] as const) {
      const reply = await b.call<SessionDescriptor>(tool, {
        session: handle,
        ...(tool === 'session_update' ? { cwd: b.root } : {}),
      });
      if (!reply.envelope.ok)
        throw new Error(JSON.stringify(reply.envelope.error));
      expectContextShape(reply.envelope.response);
      expect(reply.envelope.response.session).toEqual(
        sessionContext(reply.envelope.result),
      );
    }
  });

  // Regression guard for D17: session_update and session_resume once took the
  // response context from a second registry read after their awaited call, so
  // a concurrent transition in between yielded a different descriptor version.
  // The loop stops at the first mismatch; on the defective bytes one appeared
  // within the first few dozen rounds, so the bound only limits a fixed product.
  it('TIME-01.7 takes the context from the same descriptor version as the result under concurrent transitions', async () => {
    const b = await broker();
    const handle = (
      await b.ok<SessionDescriptor>('session_open', {
        requestId: b.requestId(),
        cwd: b.root,
      })
    ).handle;
    for (let round = 0; round < 2_000; round += 1) {
      const replies = await Promise.all(
        Array.from({ length: 8 }, (_, index) =>
          index % 2 === 0
            ? b.call<SessionDescriptor>('session_update', {
                session: handle,
                cwd: b.root,
              })
            : b.call<SessionDescriptor>('session_resume', {
                session: handle,
              }),
        ),
      );
      for (const reply of replies) {
        if (!reply.envelope.ok)
          throw new Error(JSON.stringify(reply.envelope.error));
        expect(reply.envelope.response.session).toEqual(
          sessionContext(reply.envelope.result),
        );
      }
    }
  });

  it('TIME-01.7 fills the context on stale, operation and closed errors and reports a closed session with null expiry', async () => {
    const b = await broker();
    const session = await b.session();
    const reset = await b.call<{ session: SessionDescriptor }>('js_reset', {
      session,
    });
    if (!reset.envelope.ok) throw new Error('js_reset failed');
    const current = reset.envelope.result.session;
    expect(reset.envelope.response.session).toEqual(sessionContext(current));
    expect(current.generation).toBe(2);

    const stale = await b.call('js', {
      session,
      requestId: b.requestId(),
      code: '0',
    });
    expect(refusal(stale).code).toBe('SESSION_GENERATION_STALE');
    expect(stale.envelope.response.session).toEqual(sessionContext(current));

    const unknownOperation = await b.call('io_status', {
      session: current.handle,
      operation: 'op.00000000000000000000000000000000',
    });
    expect(refusal(unknownOperation).code).toBe('OPERATION_UNKNOWN');
    expectContextShape(unknownOperation.envelope.response);
    expect(unknownOperation.envelope.response.session?.owner).toEqual(
      sessionContext(current).owner,
    );

    const closed = await b.call<{ session?: SessionDescriptor }>(
      'session_close',
      { session: current.handle },
    );
    expect(closed.envelope.ok).toBe(true);
    expect(closed.envelope.response.session).toMatchObject({
      state: 'closed',
      expiresAt: null,
    });
    const afterClose = await b.call('js', {
      session: current.handle,
      requestId: b.requestId(),
      code: '0',
    });
    expect(refusal(afterClose).code).toBe('SESSION_CLOSED');
    expect(afterClose.envelope.response.session).toEqual({
      owner: sessionContext(current).owner,
      state: 'closed',
      expiresAt: null,
    });
  });

  it('TIME-01.7 keeps the recorded expiry of an expired session', async () => {
    let shift = 0;
    // The session registry captures Date.now when the broker is built.
    Date.now = () => originalDateNow.call(Date) + shift;
    const b = await broker();
    const opened = await b.ok<SessionDescriptor>('session_open', {
      requestId: b.requestId(),
      cwd: b.root,
    });
    expect(opened.expiresAt).not.toBeNull();
    shift = 61 * 60_000;
    const resumed = await b.call('session_resume', { session: opened.handle });
    expect(refusal(resumed).code).toBe('SESSION_EXPIRED');
    expect(resumed.envelope.response.session).toEqual({
      owner: sessionContext(opened).owner,
      state: 'expired',
      expiresAt: opened.expiresAt,
    });
  });

  it('TIME-01.7 reports null for unknown and foreign handles, pre-dispatch errors, installation, multi-session and artifact replies', async () => {
    const b = await broker();
    const other = await broker();
    const own = await b.ok<SessionDescriptor>('session_open', {
      requestId: b.requestId(),
      cwd: b.root,
    });
    const foreign = await other.session();
    const unknown = sessionHandle(`s-${randomUUID()}`, 1, {
      hostId: own.hostId,
      brokerInstance: own.brokerInstance,
    });
    for (const handle of [unknown, foreign]) {
      const call = await b.call('js', {
        session: handle,
        requestId: b.requestId(),
        code: '0',
      });
      expect(['SESSION_UNKNOWN', 'SESSION_WRONG_BROKER']).toContain(
        refusal(call).code,
      );
      expect(call.envelope.response.session).toBeNull();
    }
    for (const [tool, args] of [
      ['io_capabilities', {}],
      ['session_list', {}],
      ['io_artifact_list', {}],
      ['io_diagnose', {}],
    ] as const) {
      const call = await b.call(tool, args);
      expect(call.envelope.ok).toBe(true);
      expect(call.envelope.response.session, tool).toBeNull();
    }
    const raw = await broker({ mode: 'raw' });
    const malformed = await raw.rpc({
      jsonrpc: '2.0',
      id: 'malformed',
      method: 'tools/call',
      params: { arguments: { session: own.handle } },
    });
    expect(
      (
        malformed.message as {
          error: { data: { response: ResponseMetadata } };
        }
      ).error.data.response.session,
    ).toBeNull();
  });

  it('TIME-01.7 leaves cached results, execution times, retry timestamps and idle timers unchanged by metadata generation', async () => {
    const b = await broker();
    const session = await b.session();
    const args = {
      session,
      requestId: b.requestId(),
      code: 'nodeRepl.write("cached")',
    };
    const first = await b.ok<JsResult>('js', args);
    const listBefore = await b.ok<SessionPage>('session_list');
    const before = listBefore.sessions.find(
      (entry) => entry.handle === session,
    )!;
    for (let round = 0; round < 5; round += 1) {
      await b.call('io_capabilities');
      await b.call('session_list');
      await b.call('io_artifact_list');
      await b.call('io_diagnose', { session });
    }
    const listAfter = await b.ok<SessionPage>('session_list');
    const after = listAfter.sessions.find((entry) => entry.handle === session)!;
    expect(after.expiresAt).toBe(before.expiresAt);
    expect(after.lastActivityAt).toBe(before.lastActivityAt);
    expect(await b.ok<JsResult>('js', args)).toEqual(first);
  });

  it('TIME-01.7 lets an old cached result owner differ from the current response session owner', async () => {
    const b = await broker();
    const session = await b.session();
    const requestId = b.requestId();
    const { status } = await runSettled(b, nodeSpawn('0'), requestId);
    expect(status.owner.generation).toBe(1);
    const reset = await b.ok<{ session: SessionDescriptor }>('js_reset', {
      session,
    });
    const lookup = await settledLookup(b, requestId);
    expect(lookup.result.lookupKind).toBe('operation');
    // The historical record keeps its owner; the slot is current context.
    expect(lookup.result.operation.owner).toEqual(status.owner);
    expect(lookup.result.operation.startedAt).toBe(status.startedAt);
    expect(lookup.response.session?.owner).toEqual(
      sessionContext(reset.session).owner,
    );
    expect(lookup.response.session?.owner.generation).toBe(2);
  });

  it('TIME-01.7 includes the session slot in the managed-envelope size reservation', async () => {
    const { cap, calls } = await pagedWithinCap('y');
    for (const call of calls) {
      expectContextShape(call.envelope.response);
      expect(call.wire.bytes).toBeLessThanOrEqual(cap);
    }
  });
});

interface ClassRow {
  readonly failureClass: string;
  readonly code: string;
  /** null when the surface that reported the error carries no phase. */
  readonly phase: string | null;
  readonly requestId: string;
  readonly operationId: string | null;
  readonly certainty?: string;
  readonly nativeCode?: string | number;
}

function classRow(
  failureClass: string,
  requestId: string,
  operationId: string | null,
  error: OperationError,
): ClassRow {
  return {
    failureClass,
    code: error.code,
    phase: error.phase,
    requestId,
    operationId,
    ...(error.certainty === undefined ? {} : { certainty: error.certainty }),
    ...(error.nativeCode === undefined ? {} : { nativeCode: error.nativeCode }),
  };
}

/**
 * Runs a spec whose launch fails. Depending on how far the broker got within
 * the wait, the failure is either the io_run error or the operation's
 * launch-failure cause; both are the same terminal error.
 */
async function launchFailure(
  b: MatrixBroker,
  failureClass: string,
  spec: Record<string, unknown>,
): Promise<ClassRow> {
  const session = await b.session();
  const requestId = b.requestId();
  const run = await b.call<RunResult>('io_run', {
    session,
    requestId,
    spec,
    waitMs: 5_000,
  });
  if (!run.envelope.ok) {
    const failed = run.envelope as { operation?: { operationId: string } };
    return classRow(
      failureClass,
      requestId,
      failed.operation?.operationId ?? null,
      run.envelope.error,
    );
  }
  const operation = run.envelope.result.operation.operationId;
  const status = await waitFor(
    () => b.ok<OperationStatus>('io_status', { session, operation }),
    (value) => value.terminal !== null && value.cleanupComplete,
    `${failureClass} settled`,
  );
  const cause = status.terminalCause;
  if (cause?.kind !== 'launch-failure')
    throw new Error(`${failureClass}: expected a launch failure`);
  return classRow(failureClass, requestId, operation, cause.error);
}

/** Produces the six host-reported failure classes through real conditions. */
async function failureMatrix(b: MatrixBroker): Promise<{
  rows: ClassRow[];
  application: { status: OperationStatus; js: JsResult; jsRequestId: string };
  capability: OperationError;
}> {
  const session = await b.session();
  const rows: ClassRow[] = [];

  // Host permission denial: the OS refuses to open a read-only tee target.
  const readOnly = path.join(b.root, 'read-only.txt');
  fs.writeFileSync(readOnly, 'kept');
  fs.chmodSync(readOnly, 0o444);
  cleanups.push(() => fs.chmodSync(readOnly, 0o666));
  rows.push(
    await launchFailure(
      b,
      'host-permission-denial',
      nodeSpawn('process.stdout.write("x")', {
        output: { tee: [{ sink: 'file', path: readOnly, overwrite: true }] },
      }),
    ),
  );

  // Sandbox launch failure: an executable file the OS itself refuses to load.
  // The mode must be executable, otherwise a POSIX resolver reports a missing
  // program instead of the launch refusal this class names.
  const notExecutable = path.join(b.root, 'not-executable.exe');
  fs.writeFileSync(notExecutable, 'this file is not a program');
  fs.chmodSync(notExecutable, 0o755);
  rows.push(
    await launchFailure(b, 'sandbox-launch-failure', {
      kind: 'spawn',
      program: notExecutable,
      mode: 'bytes',
      args: [],
    }),
  );

  // Missing binary: executable resolution fails before the program starts.
  rows.push(
    await launchFailure(b, 'missing-binary', {
      kind: 'spawn',
      program: path.join(b.root, 'absent-program.exe'),
      mode: 'bytes',
      args: [],
    }),
  );

  // Pipe busy: a live local listener already owns the name. The neutral
  // `local` namespace is a named pipe on Windows and a socket on POSIX, so the
  // class is produced by the product on every target.
  const pipeName = `client-matrix-${randomUUID()}`;
  const held = await b.ok<JsResult>('js', {
    session,
    requestId: b.requestId(),
    code: `const l = await nodeRepl.io.pipe.listen({
  requestId: nodeRepl.io.newRequestId(),
  endpoint: { kind: 'local', name: ${JSON.stringify(pipeName)} },
  deadlineMs: 10000,
  consumerMode: 'live',
});
globalThis.__matrixHeld = l;
nodeRepl.write('HELD ' + l.listenerId);`,
  });
  if (!held.text.includes('HELD '))
    throw new Error(`held listener cell failed: ${held.text}`);
  const busyId = b.requestId();
  const busy = await b.call<JsResult>('js', {
    session,
    requestId: b.requestId(),
    code: `let failure = null;
try {
  await nodeRepl.io.pipe.listen({
    requestId: ${JSON.stringify(busyId)},
    endpoint: { kind: 'local', name: ${JSON.stringify(pipeName)} },
    deadlineMs: 30_000,
    consumerMode: 'live',
  });
} catch (error) {
  failure = { code: error.code, phase: error.phase, certainty: error.certainty };
}
nodeRepl.write('RESULT ' + JSON.stringify(failure));`,
  });
  if (!busy.envelope.ok) throw new Error('pipe listen cell failed');
  const busyError = JSON.parse(
    /RESULT (.*)/.exec(busy.envelope.result.text)![1]!,
  ) as { code: string; phase?: string; certainty?: string };
  rows.push({
    failureClass: 'pipe-busy',
    code: busyError.code,
    // The error a cell catches names the code; the bundle row adds the phase.
    phase: busyError.phase ?? null,
    requestId: busyId,
    operationId: null,
    ...(busyError.certainty === undefined
      ? {}
      : { certainty: busyError.certainty }),
  });

  // Application error: the program runs and exits non-zero; a cell throws.
  const application = await runSettled(
    b,
    nodeSpawn('process.stdout.write("partial"); process.exit(3)'),
  );
  const jsRequestId = b.requestId();
  const js = await b.ok<JsResult>('js', {
    session,
    requestId: jsRequestId,
    code: 'throw new Error("application failure")',
  });

  // Capability absence: a terminal-only control on a byte operation.
  const capability = refusal(
    await b.call('io_resize', {
      session,
      operation: application.status.operationId,
      cols: 80,
      rows: 24,
    }),
  );
  return {
    rows,
    application: { status: application.status, js, jsRequestId },
    capability,
  };
}

describe('CAP-06.1 diagnostics distinguish actionable failure classes', () => {
  it('CAP-06.1 distinguishes host permission, launch refusal, missing binary, pipe busy, capability absence and application error', async () => {
    const b = await broker();
    const { rows, application, capability } = await failureMatrix(b);

    expect(rows.map((row) => [row.failureClass, row.code, row.phase])).toEqual([
      ['host-permission-denial', 'FILE_PERMISSION', 'write'],
      ['sandbox-launch-failure', 'NATIVE_ERROR', 'launch'],
      ['missing-binary', 'PROGRAM_NOT_FOUND', 'launch'],
      ['pipe-busy', 'ENDPOINT_BUSY', null],
    ]);
    expect(rows[1]!.nativeCode).toBe('NATIVE_LAUNCH_FAILED');
    expect(capability).toMatchObject({
      code: 'CAPABILITY_UNAVAILABLE',
      capability: 'io.terminal',
    });
    expect(application.status.terminal).toBe('failed');
    expect(application.status.terminalCause).toEqual({
      kind: 'exited',
      exitCode: 3,
      signal: null,
      // The exit was observed and the kernel core-dump bit is clear, so the
      // answer is exact: false where the platform has the bit, null only on
      // Windows, which has none.
      coreDump: process.platform === 'win32' ? null : false,
    });
    expect(application.status.nativeError).toBeNull();
    expect(application.js.terminal).toBe('failed');
    // The failure-class matrix: every class has its own signature.
    const signatures = [
      ...rows.map((row) => `${row.code}/${row.phase}`),
      `${capability.code}/${capability.capability}`,
      `exited/${(application.status.terminalCause as { exitCode: number }).exitCode}`,
    ];
    expect(new Set(signatures).size).toBe(signatures.length);

    const caps = await b.ok<CapabilitiesResult>('io_capabilities');
    const bundle = await b.call<DiagnosticBundle>('io_diagnose');
    if (!bundle.envelope.ok) throw new Error('io_diagnose failed');
    const result = bundle.envelope.result;
    expect(result.hostId).toBe(caps.hostId);
    expect(result.brokerInstance).toBe(caps.brokerInstance);
    for (const row of rows) {
      const recorded = result.recentErrors.find(
        (entry) => entry.requestId === row.requestId,
      );
      expect(recorded, row.failureClass).toBeDefined();
      expect(recorded!.code).toBe(row.code);
      expect(recorded!.phase).toBe(row.phase ?? 'admission');
      expect(recorded!.at).toMatch(RFC3339_UTC_MS);
      expect(recorded!.nextStep?.length ?? 0).toBeGreaterThan(0);
      if (row.operationId !== null)
        expect(recorded!.operationId).toBe(row.operationId);
      if (row.certainty !== undefined)
        expect(recorded!.certainty).toBe(row.certainty);
    }
    // Partial-output disposition for the failures that had a capture.
    for (const row of rows.filter((entry) =>
      ['host-permission-denial', 'sandbox-launch-failure'].includes(
        entry.failureClass,
      ),
    )) {
      const recorded = result.recentErrors.find(
        (entry) => entry.requestId === row.requestId,
      )!;
      expect(recorded.partialOutput).toEqual({ retainedBytes: 0 });
    }
    // The application error is recorded as a running-phase evaluation failure.
    expect(
      result.recentErrors.find(
        (entry) => entry.requestId === application.jsRequestId,
      ),
    ).toMatchObject({ phase: 'running' });
    // The application exit is not misreported as any launch or host class.
    expect(
      result.recentErrors.filter(
        (entry) => entry.operationId === application.status.operationId,
      ),
    ).toEqual([]);
    // Stage timings and cleanup state.
    const stages = new Map(result.timings.map((row) => [row.stage, row]));
    for (const stage of [
      'admission',
      'launch',
      'native-dispatch',
      'first-byte',
    ] as const)
      expect(stages.get(stage)?.samples ?? 0, stage).toBeGreaterThan(0);
    // The declared ownership scope follows the target: a Windows Job, a Unix
    // process group.
    expect(result.native.cleanupScope).toBe(
      process.platform === 'win32' ? 'job' : 'process-group',
    );
    // The partition is always named, and either state is a bundle: a proved
    // partition carries exact numbers, an undecided one (a represented subject
    // still mid-teardown at this instant) carries nulls with its reason. No
    // third state exists, and neither state is a refusal.
    if (result.coverage?.nativePartition === 'proved') {
      expect(result.coverage.nativePartitionReason).toBeNull();
      expect(Number.isSafeInteger(result.native.cleanupPending)).toBe(true);
      expect(Array.isArray(result.native.stuckCleanup)).toBe(true);
    } else {
      expect(result.coverage?.nativePartition).toBe('unavailable');
      expect(result.coverage?.nativePartitionReason).not.toBeNull();
      expect(result.native.cleanupPending).toBeNull();
      expect(result.native.stuckCleanup).toBeNull();
    }
  });

  // PRODUCT DEFECT (see report): the bundle drops the native code that the
  // terminal error of a native launch failure carries.
  it('CAP-06.1 keeps the native error of a native launch failure in the bundle', async () => {
    const b = await broker();
    const { rows } = await failureMatrix(b);
    const launch = rows.find(
      (row) => row.failureClass === 'sandbox-launch-failure',
    )!;
    expect(launch.nativeCode).toBeDefined();
    const bundle = await b.ok<DiagnosticBundle>('io_diagnose');
    const recorded = bundle.recentErrors.find(
      (entry) => entry.requestId === launch.requestId,
    );
    expect(recorded?.nativeCode).toBe(launch.nativeCode);
  });

  // PRODUCT DEFECT (see report): a missing helper and an incompatible worker
  // version or protocol produce the same terminal error and the same bundle.
  it('CAP-06.1 distinguishes a missing helper from an incompatible version or protocol', async () => {
    const rewrite =
      (field: 'buildVersion' | 'protocolVersion', value: string) =>
      (directory: string) => {
        const file = path.join(directory, 'native-io.manifest.json');
        const manifest = JSON.parse(fs.readFileSync(file, 'utf8')) as Record<
          string,
          unknown
        >;
        manifest[field] = value;
        fs.writeFileSync(file, JSON.stringify(manifest));
      };
    const roots = {
      'missing-helper': brokenNativeRoot('missing-worker', (directory) => {
        const manifest = JSON.parse(
          fs.readFileSync(
            path.join(directory, 'native-io.manifest.json'),
            'utf8',
          ),
        ) as { worker: { file: string } };
        fs.rmSync(path.join(directory, manifest.worker.file));
      }),
      'incompatible-version': brokenNativeRoot(
        'build-version',
        rewrite('buildVersion', '0.0.1'),
      ),
      'incompatible-protocol': brokenNativeRoot(
        'protocol-version',
        rewrite('protocolVersion', '2.0'),
      ),
    };
    const observed: Array<{ terminal: string; bundle: string }> = [];
    for (const nativeRoot of Object.values(roots)) {
      const b = await broker({ nativeRoot });
      const error = refusal(
        await b.call('io_run', {
          session: await b.session(),
          requestId: b.requestId(),
          spec: nodeSpawn('0'),
          waitMs: 1,
        }),
      );
      const bundle = await b.ok<DiagnosticBundle>('io_diagnose');
      observed.push({
        terminal: JSON.stringify([
          error.code,
          error.phase,
          error.message,
          error.capability ?? null,
          error.nativeCode ?? null,
        ]),
        bundle: JSON.stringify([bundle.backend, bundle.recentErrors]),
      });
    }
    expect(new Set(observed.map((entry) => entry.terminal)).size).toBe(3);
    expect(new Set(observed.map((entry) => entry.bundle)).size).toBe(3);
  });

  it('CAP-06.1 keeps the bundle bounded and free of secrets, environment values and full output', async () => {
    const secret = `secret-${randomBytes(12).toString('hex')}`;
    const patched = `patched-${randomBytes(12).toString('hex')}`;
    const source = `source-${randomBytes(12).toString('hex')}`;
    const output = `output-${randomBytes(12).toString('hex')}`;
    const limits = createDefaultLimits();
    // Large enough for the bundle's scalar sections plus at least one retained
    // error row; the full output this case withholds is far above it.
    limits.managed.resultMaxBytes = 16_384;
    const b = await broker({
      limits,
      envBaseline: { ...process.env, CLIENT_MATRIX_TOKEN: secret },
    });
    const opened = await b.ok<SessionDescriptor>('session_open', {
      requestId: b.requestId(),
      cwd: b.root,
      envPatch: { CLIENT_MATRIX_PATCH: patched },
    });
    const session = opened.handle;
    const program = `process.stdout.write(${JSON.stringify(output)}.repeat(4000)); process.stdout.write(process.env.CLIENT_MATRIX_TOKEN + process.env.CLIENT_MATRIX_PATCH); process.exit(2)`;
    await b.call('io_run', {
      session,
      requestId: b.requestId(),
      spec: nodeSpawn(program),
      waitMs: 5_000,
    });
    for (let index = 0; index < 40; index += 1) {
      const refused = await b.call<RunResult>('io_run', {
        session,
        requestId: b.requestId(),
        spec: {
          kind: 'spawn',
          program: path.join(b.root, `absent-${index}.exe`),
          mode: 'bytes',
          args: [],
        },
        waitMs: 1,
      });
      // The durable handle can return before preparation fails. The case needs
      // the failure in the window now, not whenever the broker gets to it, so
      // each operation is driven to its terminal state through the real status.
      if (!refused.envelope.ok) continue;
      const operation = refused.envelope.result.operation.operationId;
      await waitFor(
        () => b.ok<OperationStatus>('io_status', { session, operation }),
        (value) => value.terminal !== null,
        `absent program ${index} settled`,
      );
    }
    // The last failure is owner-tagged, so the session-scoped bundle has a row
    // to retain even after the ownerless admission refusals above fill the
    // window. It also carries the source marker the redaction check looks for.
    await b.ok<JsResult>('js', {
      session,
      requestId: b.requestId(),
      code: `const marker = ${JSON.stringify(source)}; nodeRepl.write(marker); throw new Error(marker);`,
    });
    for (const args of [{}, { session }]) {
      const call = await b.call<DiagnosticBundle>('io_diagnose', args);
      if (!call.envelope.ok)
        throw new Error(JSON.stringify(call.envelope.error));
      const bundle = call.envelope.result;
      expect(call.wire.bytes).toBeLessThanOrEqual(
        limits.managed.resultMaxBytes,
      );
      expect(bundle.recentErrors.length).toBeLessThanOrEqual(32);
      expect(bundle.recentErrors.length).toBeGreaterThan(0);
      expect(bundle.coverage).toBeDefined();
      for (const forbidden of [secret, patched, source, output])
        expect(call.wire.encoded).not.toContain(forbidden);
    }
  });
});
