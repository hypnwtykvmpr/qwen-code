/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Shared helpers for the BYT (byte streams) and PRC (process ownership)
 * acceptance clauses.
 *
 * Every helper drives the real MCP tool surface of the experimental broker
 * started by the CAP harness, with the provisioned native bundle. Nothing here
 * substitutes a product fact: waits poll the real status with a bound on real
 * time, and payloads are generated deterministically so a moved, dropped or
 * translated byte changes a digest.
 */

import { createHash } from 'node:crypto';

import { expect } from 'vitest';

import {
  startCapBroker,
  type CapBroker,
  type CapBrokerOptions,
} from '../cap/harness.js';
import type {
  CancelToolResult,
  ReadToolResult,
  RunResult,
  WaitResult,
  WriteToolResult,
} from '../../../../src/io/operations.js';
import type {
  IoSpec,
  OperationStatus,
  StreamKind,
  StreamStatus,
  ToolResult,
} from '../../../../src/io/types.js';

export type {
  CancelToolResult,
  ReadToolResult,
  RunResult,
  WaitResult,
  WriteToolResult,
};

export interface Selector {
  readonly operation: string;
  readonly streamNumber: number;
  readonly direction: 'in' | 'out';
}

const realDateNow = Date.now.bind(Date);

export function realNow(): number {
  return realDateNow();
}

export function pause(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export function sha256(bytes: Uint8Array | string): string {
  return createHash('sha256').update(bytes).digest('hex');
}

/** Tracks every broker a case starts so `closeAll` releases each one. */
export class BrokerPool {
  private readonly started: CapBroker[] = [];

  async start(options: CapBrokerOptions = {}): Promise<CapBroker> {
    const broker = await startCapBroker(options);
    this.started.push(broker);
    return broker;
  }

  /** Forgets a broker the case already closed or disposed itself. */
  forget(broker: CapBroker): void {
    const index = this.started.indexOf(broker);
    if (index >= 0) this.started.splice(index, 1);
  }

  async closeAll(): Promise<void> {
    for (const broker of this.started.splice(0)) await broker.close();
  }
}

/** A Node child running `script` in bytes mode. */
export function nodeSpec(
  script: string,
  extra: Record<string, unknown> = {},
): IoSpec {
  return {
    kind: 'spawn',
    program: process.execPath,
    mode: 'bytes',
    args: ['-e', script],
    ...extra,
  } as IoSpec;
}

/**
 * io_run, retried only on the documented retryable session-capacity refusal a
 * just-settled operation leaves for a moment.
 */
export async function run(
  broker: CapBroker,
  spec: IoSpec,
  extra: Record<string, unknown> = {},
): Promise<RunResult & { requestId: string }> {
  const session = await broker.session();
  const requestId = broker.requestId();
  const deadline = realNow() + 30_000;
  for (;;) {
    const reply = await broker.call<RunResult>('io_run', {
      session,
      requestId,
      spec,
      waitMs: 200,
      ...extra,
    });
    if (reply.ok) return { ...reply.result, requestId };
    const retryable =
      reply.error.code === 'CAPACITY_EXCEEDED' &&
      reply.error.retryable === true &&
      realNow() < deadline;
    if (!retryable)
      throw new Error(
        `io_run failed: ${reply.error.code} ${reply.error.message}`,
      );
    await pause(50);
  }
}

export async function status(
  broker: CapBroker,
  operation: string,
  session?: string,
): Promise<OperationStatus> {
  return broker.ok<OperationStatus>('io_status', {
    session: session ?? (await broker.session()),
    operation,
  });
}

/** Polls the real status until `predicate` holds, bounded by real time. */
export async function waitFor(
  broker: CapBroker,
  operation: string,
  predicate: (value: OperationStatus) => boolean,
  label: string,
  timeoutMs = 60_000,
  session?: string,
): Promise<OperationStatus> {
  const deadline = realNow() + timeoutMs;
  let last: OperationStatus | null = null;
  while (realNow() < deadline) {
    last = await status(broker, operation, session);
    if (predicate(last)) return last;
    await pause(20);
  }
  throw new Error(
    `${label} not reached; last state ${String(last?.state)} terminal ${String(
      last?.terminal,
    )} cleanup ${String(last?.cleanupComplete)} output ${String(
      last?.outputComplete,
    )}`,
  );
}

export const settled = (value: OperationStatus): boolean =>
  value.terminal !== null && value.cleanupComplete;

export const finished = (value: OperationStatus): boolean =>
  settled(value) && value.outputComplete;

export function streamOf(
  value: OperationStatus,
  kind: StreamKind,
): StreamStatus | undefined {
  return value.streams.find((entry) => entry.stream.kind === kind);
}

export function selectorOf(
  operation: string,
  entry: StreamStatus | undefined,
): Selector {
  if (entry === undefined) throw new Error('the stream is not published');
  return {
    operation,
    streamNumber: entry.stream.streamNumber,
    direction: entry.stream.direction,
  };
}

/** Waits until the operation runs with its pipe stdin published. */
export async function waitWritable(
  broker: CapBroker,
  operation: string,
): Promise<{ status: OperationStatus; stdin: Selector }> {
  const live = await waitFor(
    broker,
    operation,
    (value) =>
      (value.state === 'running' && value.terminal === null
        ? streamOf(value, 'process-stdin')
        : undefined) !== undefined || value.terminal !== null,
    'running with a pipe stdin',
    30_000,
  );
  if (live.terminal !== null)
    throw new Error(`the operation ended before a write: ${live.terminal}`);
  return {
    status: live,
    stdin: selectorOf(operation, streamOf(live, 'process-stdin')),
  };
}

export async function write(
  broker: CapBroker,
  selector: Selector,
  writeId: string,
  offset: number | string,
  bytes: Uint8Array,
): Promise<ToolResult<WriteToolResult>> {
  return broker.call<WriteToolResult>('io_write', {
    session: await broker.session(),
    selector,
    writeId,
    offset,
    data: Buffer.from(bytes).toString('base64'),
    encoding: 'base64',
  });
}

/** Writes `bytes` in contiguous chunks no larger than `chunk`. */
export async function writeAll(
  broker: CapBroker,
  selector: Selector,
  bytes: Uint8Array,
  prefix: string,
  chunk = 262_144,
): Promise<number> {
  let offset = 0;
  let index = 0;
  while (offset < bytes.byteLength) {
    const slice = bytes.subarray(offset, offset + chunk);
    const reply = await write(
      broker,
      selector,
      `${prefix}-${index}`,
      offset,
      slice,
    );
    if (!reply.ok)
      throw new Error(
        `io_write failed at ${offset}: ${reply.error.code} ${reply.error.message}`,
      );
    expect(reply.result.acceptedBytes).toBeGreaterThan(0);
    offset = reply.result.nextOffset;
    index += 1;
  }
  return offset;
}

export async function closeStdin(
  broker: CapBroker,
  selector: Selector,
  finalOffset: number | string,
): Promise<ToolResult<{ fence: 'queued' | 'applied'; counters: unknown }>> {
  return broker.call('io_close_stdin', {
    session: await broker.session(),
    selector,
    finalOffset,
  });
}

/** Reads every retained byte of one operation stream through io_read. */
export async function readAll(
  broker: CapBroker,
  selector: Selector,
  pageBytes = 262_144,
): Promise<{ bytes: Buffer; pages: number }> {
  const chunks: Buffer[] = [];
  let cursor = 0;
  let pages = 0;
  for (;;) {
    const page = await broker.ok<ReadToolResult>('io_read', {
      session: await broker.session(),
      selector,
      cursor,
      maxBytes: pageBytes,
      decoder: 'bytes',
    });
    pages += 1;
    const chunk = Buffer.from(page.data, 'base64');
    chunks.push(chunk);
    if (page.cursor === cursor || !page.truncated) break;
    cursor = page.cursor;
  }
  return { bytes: Buffer.concat(chunks), pages };
}

/** One io_cancel call and its real elapsed time. */
export async function cancel(
  broker: CapBroker,
  operation: string,
  session?: string,
): Promise<{ result: CancelToolResult; elapsedMs: number }> {
  const owner = session ?? (await broker.session());
  const started = performance.now();
  const result = await broker.ok<CancelToolResult>('io_cancel', {
    session: owner,
    operation,
  });
  return { result, elapsedMs: performance.now() - started };
}

/**
 * The 64-bit linear congruential generator the native worker fixture's
 * `pattern` mode uses (`state = state * 6364136223846793005 +
 * 1442695040888963407`, byte = state >> 33), reproduced exactly.
 */
export function fixturePattern(bytes: number, seed: bigint): Buffer {
  const out = Buffer.alloc(bytes);
  const mask = (1n << 64n) - 1n;
  let state = seed & mask;
  for (let index = 0; index < bytes; index += 1) {
    state =
      (state * 6_364_136_223_846_793_005n + 1_442_695_040_888_963_407n) & mask;
    out[index] = Number((state >> 33n) & 0xffn);
  }
  return out;
}

/**
 * A seeded binary payload: xorshift32 bytes with NUL runs and UTF-8 multi-byte
 * sequences placed so that 64 KiB and 256 KiB boundaries split them.
 */
export function seededPayload(bytes: number, seed: number): Buffer {
  const out = Buffer.alloc(bytes);
  let state = seed >>> 0 || 0x9e3779b9;
  for (let index = 0; index < bytes; index += 1) {
    state ^= state << 13;
    state >>>= 0;
    state ^= state >>> 17;
    state ^= state << 5;
    state >>>= 0;
    out[index] = state & 0xff;
  }
  // A four-byte UTF-8 sequence (U+1F600) and a NUL straddling every 64 KiB
  // boundary, and a CRLF pair so a newline translation would be visible.
  const smile = Buffer.from('\u{1F600}', 'utf8');
  for (let boundary = 65_536; boundary < bytes; boundary += 65_536) {
    smile.copy(out, boundary - 2, 0, Math.min(4, bytes - boundary + 2));
    if (boundary - 3 >= 0) out[boundary - 3] = 0;
  }
  if (bytes >= 4) {
    out[0] = 0;
    out[1] = 0x0d;
    out[2] = 0x0a;
    out[3] = 0x0a;
  }
  return out;
}

/**
 * The same generator as a child-side script fragment, so a producer can emit
 * the payload without the bytes crossing the command line.
 */
export function seededPayloadScript(bytes: number, seed: number): string {
  return [
    `const n=${bytes};const out=Buffer.alloc(n);let s=${seed >>> 0 || 0x9e3779b9};`,
    `for(let i=0;i<n;i++){s^=s<<13;s>>>=0;s^=s>>>17;s^=s<<5;s>>>=0;out[i]=s&255;}`,
    `const sm=Buffer.from('\\u{1F600}','utf8');`,
    `for(let b=65536;b<n;b+=65536){sm.copy(out,b-2,0,Math.min(4,n-b+2));if(b-3>=0)out[b-3]=0;}`,
    `if(n>=4){out[0]=0;out[1]=13;out[2]=10;out[3]=10;}`,
  ].join('');
}
