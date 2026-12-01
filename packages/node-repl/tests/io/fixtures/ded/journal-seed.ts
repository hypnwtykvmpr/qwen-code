/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Journal seeding for the DED-06 installation-cap case.
 *
 * The cap is a property of the real installation, so the record set has to be
 * real product state. 100,000 admissions through the durable path would be a
 * load campaign (one fsync each), so the seed is written directly in the
 * journal's documented frame format:
 *
 *   uint32 big-endian payload length, uint32 big-endian CRC32 of the payload,
 *   then the UTF-8 JSON payload `{ v: 1, t: retryTimestamp, put: record }`.
 *
 * The product validates every frame on load (length bound, checksum, record
 * shape), so a wrong seed fails the open instead of passing the case.
 */

import fs from 'node:fs';
import path from 'node:path';

import { JOURNAL_FILE_NAME } from '../../../../src/io/journal.js';
import type { AdmissionRecord } from '../../../../src/io/admission-types.js';

const CRC_TABLE = (() => {
  const table = new Uint32Array(256);
  for (let index = 0; index < 256; index += 1) {
    let value = index;
    for (let bit = 0; bit < 8; bit += 1) {
      value = (value & 1) === 1 ? 0xedb88320 ^ (value >>> 1) : value >>> 1;
    }
    table[index] = value >>> 0;
  }
  return table;
})();

function crc32(bytes: Buffer): number {
  let crc = 0xffffffff;
  for (const byte of bytes) {
    crc = CRC_TABLE[(crc ^ byte) & 0xff] ^ (crc >>> 8);
  }
  return (crc ^ 0xffffffff) >>> 0;
}

function frame(entry: unknown): Buffer {
  const payload = Buffer.from(JSON.stringify(entry), 'utf8');
  const out = Buffer.allocUnsafe(8 + payload.length);
  out.writeUInt32BE(payload.length, 0);
  out.writeUInt32BE(crc32(payload), 4);
  payload.copy(out, 8);
  return out;
}

export interface SeedOperationOptions {
  readonly requestId: string;
  readonly at: number;
  readonly operationId: string;
}

/**
 * Seeds one operation record in the `started` phase. The product's own recovery
 * marks it lost on open, which is the only way to observe a retained lost
 * operation: a graceful restart cancels owned work instead.
 */
export function seedStartedOperation(
  directory: string,
  options: SeedOperationOptions,
): void {
  fs.mkdirSync(directory, { recursive: true });
  const record: AdmissionRecord = {
    requestId: options.requestId,
    kind: 'operation',
    canonicalHash: `sha256:${'d'.repeat(64)}`,
    owner: {
      hostId: 'seed-host',
      brokerInstance: 'seed-broker',
      sessionId: 's-seed-lost',
      generation: 1,
    },
    workerIncarnation: null,
    configVersion: 1,
    lookup: {
      lookupKind: 'operation',
      operation: {
        operationId: options.operationId,
        requestId: options.requestId,
        owner: {
          hostId: 'seed-host',
          brokerInstance: 'seed-broker',
          sessionId: 's-seed-lost',
          generation: 1,
        },
        state: 'running',
        terminal: null,
        terminalCause: null,
        cleanupComplete: false,
        outputComplete: false,
        streams: [],
        artifacts: [],
        secondaryErrors: [],
        stages: [],
      } as never,
    },
    reservations: {},
    version: 1,
    phase: 'started',
    requestIdTimestamp: options.at,
    admittedAt: options.at,
    lifecycleResolvedAt: null,
    reservationsReleased: false,
  };
  const target = path.join(directory, JOURNAL_FILE_NAME);
  const existing = fs.existsSync(target)
    ? fs.readFileSync(target)
    : Buffer.alloc(0);
  fs.writeFileSync(
    target,
    Buffer.concat([existing, frame({ v: 1, t: options.at, put: record })]),
  );
}

export interface SeedOptions {
  readonly count: number;
  /** Every seeded record is stamped and resolved at this retry timestamp. */
  readonly at: number;
  /** The last record stays cleanup-pending, so it is pinned by ownership. */
  readonly pinnedTail?: boolean;
}

export function seedAdmissionJournal(
  directory: string,
  options: SeedOptions,
): { readonly pinnedRequestId: string | null } {
  fs.mkdirSync(directory, { recursive: true });
  const chunks: Buffer[] = [];
  let pinnedRequestId: string | null = null;
  for (let index = 0; index < options.count; index += 1) {
    const suffix = index.toString(16).padStart(32, '0');
    const requestId = `r1.${options.at}.${suffix}`;
    const pinned = options.pinnedTail === true && index === options.count - 1;
    if (pinned) pinnedRequestId = requestId;
    const record: AdmissionRecord = {
      requestId,
      kind: 'operation',
      canonicalHash: `sha256:${'0'.repeat(63)}${(index % 16).toString(16)}`,
      owner: {
        hostId: 'seed-host',
        brokerInstance: 'seed-broker',
        sessionId: `s-seed-${index.toString(16).padStart(8, '0')}`,
        generation: 1,
      },
      workerIncarnation: null,
      configVersion: 1,
      lookup: {
        lookupKind: 'operation',
        operation: {
          operationId: `op.seed-${suffix}`,
        } as never,
      },
      reservations: {},
      version: 1,
      phase: pinned ? 'started' : 'terminal',
      requestIdTimestamp: options.at,
      admittedAt: options.at,
      lifecycleResolvedAt: pinned ? null : options.at,
      reservationsReleased: false,
    };
    if (!pinned) {
      record.reservationsReleased = true;
    }
    chunks.push(frame({ v: 1, t: options.at, put: record }));
  }
  fs.writeFileSync(
    path.join(directory, JOURNAL_FILE_NAME),
    Buffer.concat(chunks),
  );
  return { pinnedRequestId };
}
