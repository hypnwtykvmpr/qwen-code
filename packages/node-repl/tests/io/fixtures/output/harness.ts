/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Shared fixture for the ART and TIME-02 acceptance clauses.
 *
 * Every case drives the real MCP tool surface of the experimental broker with
 * the provisioned native bundle, through the CAP harness. This module adds only
 * what those clauses need and the broker does not expose as a seam:
 *
 * - a controllable clock. Artifact retention is computed on the broker retry
 *   timestamp, which the durable admission service derives from `Date.now` and
 *   `performance.now`; both are offset together, and a call can be held at one
 *   exact retry timestamp so boundary assertions are exact.
 * - a same-installation restart that keeps the state directory.
 * - small helpers that read the on-disk manifest the broker itself wrote.
 */

import { createHash } from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';

import {
  startCapBroker,
  type CapBroker,
  type CapBrokerOptions,
} from '../cap/harness.js';
import type {
  ArtifactReceipt,
  CapabilitiesResult,
  IoSpec,
  OperationStatus,
  OutputSpec,
  SessionDescriptor,
} from '../../../../src/io/types.js';

export const DAY = 86_400_000;

const realDateNow = Date.now.bind(Date);
const realPerfNow = performance.now.bind(performance);
let shift = 0;
let held: { date: number; perf: number } | null = null;
let patched = false;

function installClock(): void {
  if (patched) return;
  patched = true;
  Date.now = () => (held === null ? realDateNow() + shift : held.date);
  performance.now = () => (held === null ? realPerfNow() + shift : held.perf);
}

/** Restores the real clock; every case calls it in `afterEach`. */
export function restoreClock(): void {
  held = null;
  shift = 0;
  if (!patched) return;
  Date.now = realDateNow;
  performance.now = realPerfNow;
  patched = false;
}

/** Waits on real time, unaffected by the patched clock. */
export function pause(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export function realNow(): number {
  return realDateNow();
}

export function sha256(bytes: Uint8Array | string): string {
  return createHash('sha256').update(bytes).digest('hex');
}

export interface OutputBroker extends CapBroker {
  retryTimestamp(): Promise<number>;
  capabilitiesResult(): Promise<CapabilitiesResult>;
  /** Walks the retry clock to `target`, touching the session at every step. */
  advanceTo(target: number): Promise<void>;
  /** Moves the clock without touching any session. */
  jumpTo(target: number): Promise<void>;
  /** Freezes the retry clock at exactly `target`. */
  holdAt(target: number): Promise<void>;
  release(): void;
  artifactsDirectory(): string;
  manifest(artifactId: string): Record<string, unknown>;
}

const STEP_MS = 20 * 60 * 1000;

function wrap(broker: CapBroker): OutputBroker {
  const retryTimestamp = async (): Promise<number> =>
    (await broker.ok<CapabilitiesResult>('io_capabilities')).retryTimestamp;
  const touch = async (): Promise<void> => {
    const touched = await broker.call<SessionDescriptor>('session_resume', {
      session: await broker.session(),
    });
    if (!touched.ok)
      throw new Error(`session touch refused: ${touched.error.code}`);
  };
  const extra = {
    retryTimestamp,
    capabilitiesResult: () => broker.ok<CapabilitiesResult>('io_capabilities'),
    async advanceTo(target: number): Promise<void> {
      installClock();
      held = null;
      for (;;) {
        const now = await retryTimestamp();
        if (now + STEP_MS >= target) {
          shift += target - now;
          break;
        }
        shift += STEP_MS;
        await touch();
      }
      await touch();
    },
    async jumpTo(target: number): Promise<void> {
      installClock();
      held = null;
      shift += target - (await retryTimestamp());
    },
    async holdAt(target: number): Promise<void> {
      installClock();
      if (held === null) held = { date: Date.now(), perf: performance.now() };
      const delta = target - (await retryTimestamp());
      held = { date: held.date + delta, perf: held.perf + delta };
      const achieved = await retryTimestamp();
      if (achieved !== target)
        throw new Error(`clock hold missed ${target} by ${achieved - target}`);
    },
    release(): void {
      if (held === null) return;
      shift += held.date - (realDateNow() + shift);
      held = null;
    },
    artifactsDirectory: () => path.join(broker.stateDirectory, 'artifacts'),
    manifest(artifactId: string): Record<string, unknown> {
      return JSON.parse(
        fs.readFileSync(
          path.join(
            broker.stateDirectory,
            'artifacts',
            `${artifactId}.manifest.json`,
          ),
          'utf8',
        ),
      ) as Record<string, unknown>;
    },
  };
  return Object.assign(Object.create(broker) as CapBroker, broker, extra);
}

export async function startOutputBroker(
  options: CapBrokerOptions = {},
): Promise<OutputBroker> {
  return wrap(await startCapBroker(options));
}

/** Closes the runtime and reopens a broker on the same installation state. */
export async function restartBroker(
  broker: OutputBroker,
  options: CapBrokerOptions = {},
): Promise<OutputBroker> {
  held = null;
  await broker.client.close().catch(() => undefined);
  await broker.runtime.dispose().catch(() => undefined);
  await broker.runtime.server.close().catch(() => undefined);
  return startOutputBroker({
    ...options,
    root: broker.root,
    stateDirectory: broker.stateDirectory,
  });
}

/** A Node child running `script`; the program path is the test runtime's. */
export function nodeSpec(
  script: string,
  output?: OutputSpec,
  extra: Record<string, unknown> = {},
): IoSpec {
  return {
    kind: 'spawn',
    program: process.execPath,
    mode: 'bytes',
    args: ['-e', script],
    ...(output === undefined ? {} : { output }),
    ...extra,
  } as IoSpec;
}

export async function status(
  broker: CapBroker,
  operation: string,
): Promise<OperationStatus> {
  return broker.ok<OperationStatus>('io_status', {
    session: await broker.session(),
    operation,
  });
}

/** Polls the real status until `predicate` holds, bounded by real time. */
export async function waitStatus(
  broker: CapBroker,
  operation: string,
  predicate: (value: OperationStatus) => boolean,
  label: string,
  timeoutMs = 60_000,
): Promise<OperationStatus> {
  const deadline = realDateNow() + timeoutMs;
  let last: OperationStatus | null = null;
  while (realDateNow() < deadline) {
    last = await status(broker, operation);
    if (predicate(last)) return last;
    await pause(20);
  }
  throw new Error(
    `${label} not reached; last state ${String(last?.state)} terminal ${String(last?.terminal)}`,
  );
}

export const settled = (value: OperationStatus): boolean =>
  value.terminal !== null && value.cleanupComplete;

/** Settled, and every captured stream's retention anchor has resolved. */
export const anchored = (value: OperationStatus): boolean =>
  settled(value) &&
  value.streams.every(
    (entry) =>
      entry.artifact === null || entry.artifact.retentionDeadline !== null,
  );

export async function start(
  broker: CapBroker,
  spec: IoSpec,
  extra: Record<string, unknown> = {},
): Promise<{ operationId: string; requestId: string; reply: unknown }> {
  const requestId = broker.requestId();
  const session = await broker.session();
  const deadline = realDateNow() + 30_000;
  for (;;) {
    const reply = await broker.call<{ operation: { operationId: string } }>(
      'io_run',
      { session, requestId, spec, waitMs: 200, ...extra },
    );
    if (reply.ok)
      return {
        operationId: reply.result.operation.operationId,
        requestId,
        reply: reply.result,
      };
    // The session slot of a just-settled operation is released shortly after
    // its terminal state; the refusal says so by being retryable.
    const retryable =
      reply.error.code === 'CAPACITY_EXCEEDED' &&
      reply.error.retryable === true &&
      realDateNow() < deadline;
    if (!retryable)
      throw new Error(
        `io_run failed: ${reply.error.code} ${reply.error.message}`,
      );
    await pause(50);
  }
}

/** Runs to a settled terminal state and returns the final status. */
export async function runToEnd(
  broker: CapBroker,
  spec: IoSpec,
): Promise<{
  operationId: string;
  requestId: string;
  status: OperationStatus;
}> {
  const started = await start(broker, spec);
  let final = await waitStatus(
    broker,
    started.operationId,
    anchored,
    'settled terminal with resolved artifact anchors',
  );
  // A receipt can be published shortly after the settled terminal state. Give
  // a stdout stream that outgrew the default preview a bounded wait for it;
  // anything else (preview-only, discard, refused capture) returns as is.
  const deadline = realDateNow() + 10_000;
  for (;;) {
    const out = stdoutOf(final);
    if (
      out === undefined ||
      out.artifact !== null ||
      out.counters.retained <= PREVIEW_DEFAULT ||
      realDateNow() >= deadline
    )
      break;
    await pause(20);
    final = await status(broker, started.operationId);
  }
  return { ...started, status: final };
}

const PREVIEW_DEFAULT = 8_192;

/** The stdout stream, or undefined before the broker publishes it. */
export function stdoutOf(
  value: OperationStatus,
): OperationStatus['streams'][number] | undefined {
  return value.streams.find((entry) => entry.stream.kind === 'process-stdout');
}

export function stdoutReceipt(value: OperationStatus): ArtifactReceipt {
  const receipt = value.streams.find(
    (entry) => entry.stream.kind === 'process-stdout',
  )?.artifact;
  if (receipt === null || receipt === undefined)
    throw new Error('the stdout stream carries no artifact receipt');
  return receipt;
}

/** Reads every retained byte of a receipt through io_artifact_read. */
export async function readArtifact(
  broker: CapBroker,
  receipt: string,
  pageBytes = 65_536,
): Promise<{ bytes: Buffer; pages: number }> {
  const chunks: Buffer[] = [];
  let cursor = 0;
  let pages = 0;
  for (;;) {
    const page = await broker.ok<{
      data: string;
      encoding: 'utf8' | 'base64';
      cursor: number;
      truncated: boolean;
    }>('io_artifact_read', {
      receipt,
      cursor,
      maxBytes: pageBytes,
      decoder: 'bytes',
    });
    pages += 1;
    const chunk = Buffer.from(page.data, 'base64');
    chunks.push(chunk);
    if (page.cursor === cursor) break;
    cursor = page.cursor;
    if (!page.truncated) break;
  }
  return { bytes: Buffer.concat(chunks), pages };
}

/** Reads every retained byte of an operation stream through io_read. */
export async function readStream(
  broker: CapBroker,
  operation: string,
  streamNumber = 1,
): Promise<Buffer> {
  const chunks: Buffer[] = [];
  let cursor = 0;
  for (;;) {
    const page = await broker.ok<{
      data: string;
      cursor: number;
      truncated: boolean;
    }>('io_read', {
      session: await broker.session(),
      selector: { operation, streamNumber, direction: 'out' },
      cursor,
      maxBytes: 65_536,
      decoder: 'bytes',
    });
    chunks.push(Buffer.from(page.data, 'base64'));
    if (page.cursor === cursor || !page.truncated) break;
    cursor = page.cursor;
  }
  return Buffer.concat(chunks);
}

/** The broker-owned output store diagnostics on the live runtime. */
export function storeDiagnostics(broker: CapBroker): {
  orphanEvidence: number;
  artifactCount: number;
  quotaUsed: number;
  quotaLimit: number;
  recoveryWarnings: readonly string[];
  quarantined: readonly string[];
  timingBytes: number;
} {
  const output = broker.runtime.output as unknown as {
    diagnostics(): ReturnType<typeof storeDiagnostics>;
  };
  return output.diagnostics();
}
