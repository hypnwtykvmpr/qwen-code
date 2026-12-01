/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Unit-level access to the real durable output store for BYT clauses whose
 * bound lives inside capture storage: the terminal-gap reserve and the
 * append-to-subscriber wake path. It opens a real DurableOutputStore on a
 * temporary directory and settles one capture through the same admission and
 * dispatch decisions the broker uses. Nothing is mocked.
 */

import { createHash } from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

import type {
  AdmissionDecision,
  AdmissionRecord,
  TransitionDecision,
} from '../../../../src/io/admission-types.js';
import { DurableOutputStore } from '../../../../src/io/output/store.js';
import type {
  OutputCapture,
  OutputStore,
} from '../../../../src/io/output-contract.js';
import type {
  ArtifactOrigin,
  LimitSet,
  OutputSpec,
  Owner,
  StreamRef,
} from '../../../../src/io/types.js';

const owner: Owner = {
  hostId: 'byt-unit-host',
  brokerInstance: 'byt-unit-broker',
  sessionId: 's-byt-unit',
  generation: 1,
};

const clock = 1_000_000;

function requestIdFor(seed: string): string {
  const hex = createHash('sha256').update(seed).digest('hex').slice(0, 32);
  return `r1.${1_700_000_000_000 + parseInt(hex.slice(24), 16)}.${hex}`;
}

function record(
  requestId: string,
  operationId: string,
  phase: AdmissionRecord['phase'],
  version: number,
): AdmissionRecord {
  return {
    requestId,
    kind: 'operation',
    canonicalHash: 'hash',
    owner,
    workerIncarnation: null,
    configVersion: 1,
    lookup: {
      lookupKind: 'operation',
      operation: { operationId, requestId } as never,
    },
    reservations: {},
    version,
    phase,
    requestIdTimestamp: clock,
    admittedAt: clock,
    lifecycleResolvedAt: null,
    reservationsReleased: false,
  };
}

export interface UnitStore {
  readonly store: OutputStore;
  close(): Promise<void>;
}

export async function openUnitStore(limits: LimitSet): Promise<UnitStore> {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'io-byt-unit-'));
  const store = await DurableOutputStore.open(
    {
      directory,
      installationId: 'byt-unit',
      hostId: owner.hostId,
      brokerInstance: owner.brokerInstance,
      limits,
      retryTimestamp: () => clock,
      backend: 'node-reference',
      version: 'test',
    },
    { retentionSweepMs: null },
  );
  return {
    store,
    async close() {
      await store.close().catch(() => undefined);
      fs.rmSync(directory, { recursive: true, force: true, maxRetries: 5 });
    },
  };
}

/** Prepares, admits, dispatches and opens one stdout capture. */
export async function openCapture(
  store: OutputStore,
  seed: string,
  output: OutputSpec,
): Promise<OutputCapture> {
  const requestId = requestIdFor(seed);
  const operationId = `op-${seed}`;
  const origin: ArtifactOrigin = {
    requestId,
    owner,
    workerIncarnation: null,
    streamNumber: 1,
    direction: 'out',
    kind: 'operation',
    operationId,
    name: 'stdout',
  };
  const stream: StreamRef = {
    owner,
    workerIncarnation: null,
    operationId,
    endpointId: null,
    streamNumber: 1,
    kind: 'process-stdout',
    direction: 'out',
    media: 'bytes',
    halfClose: 'unsupported',
    finalOffset: null,
  };
  const prepared = store.prepare([
    {
      origin,
      stream,
      output,
      producerBufferedBytes: 65_536,
      maxBatchBytes: 65_536,
    },
  ]);
  if (!prepared.ok) throw new Error(`prepare: ${prepared.error.code}`);
  const reservation = prepared.value;
  const settled = reservation.settleAdmission({
    kind: 'committed',
    record: record(requestId, operationId, 'admitted', 1),
    startToken: 'token',
  } satisfies AdmissionDecision);
  if (!settled.ok) throw new Error(`admission: ${settled.error.code}`);
  const dispatch: TransitionDecision = {
    kind: 'committed',
    record: record(requestId, operationId, 'started', 2),
  };
  const opened = await reservation.openSinks(
    dispatch,
    new AbortController().signal,
  );
  if (!opened.ok) throw new Error(`open: ${opened.error.code}`);
  return reservation.captures[0] as OutputCapture;
}

/** One append through the real admission-of-bytes path. */
export async function appendBytes(
  capture: OutputCapture,
  offset: number,
  bytes: Uint8Array,
): Promise<{ acceptedBytes: number; error: { code: string } | null }> {
  const attempt = capture.tryAppend({
    offset,
    bytes,
    observation: capture.observeBatch(),
  });
  if (attempt.kind !== 'accepted')
    throw new Error(`append was not accepted: ${attempt.kind}`);
  const outcome = await attempt.completion;
  return {
    acceptedBytes: outcome.acceptedBytes,
    error: outcome.error === null ? null : { code: outcome.error.code },
  };
}
