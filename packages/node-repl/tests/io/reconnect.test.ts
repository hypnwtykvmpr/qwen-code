/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { afterEach, describe, expect, it } from 'vitest';

import { DurableAdmissionService } from '../../src/io/admission.js';
import type { AdmissionCandidate } from '../../src/io/admission-types.js';
import type { OperationStatus, Owner } from '../../src/io/types.js';

const WALL = 1_800_000_000_000;
const OWNER: Owner = {
  hostId: '<host-id>',
  brokerInstance: '<broker-instance>',
  sessionId: '<session-id>',
  generation: 1,
};

const directories: string[] = [];
const services: DurableAdmissionService[] = [];

afterEach(async () => {
  while (services.length > 0) {
    const service = services.pop();
    if (service !== undefined) {
      await service.close().catch(() => undefined);
    }
  }
  while (directories.length > 0) {
    const directory = directories.pop();
    if (directory !== undefined) {
      rmSync(directory, { recursive: true, force: true });
    }
  }
});

function temporaryDirectory(): string {
  const directory = mkdtempSync(join(tmpdir(), 'node-repl-reconnect-'));
  directories.push(directory);
  return directory;
}

function retryId(timestamp: number, nonce: number): string {
  return `r1.${timestamp}.${nonce.toString(16).padStart(32, '0')}`;
}

function candidate(requestId: string): AdmissionCandidate {
  return {
    requestId,
    kind: 'operation',
    canonicalHash: `sha256:${'a'.repeat(64)}`,
    owner: { ...OWNER },
    workerIncarnation: null,
    configVersion: 1,
    lookup: {
      lookupKind: 'operation',
      operation: { operationId: 'operation-1' } as unknown as OperationStatus,
    },
    reservations: { slot: 1 },
  };
}

async function open(
  directory: string,
  clock: { monotonic: number },
): Promise<DurableAdmissionService> {
  const service = await DurableAdmissionService.open({
    directory,
    capacity: { slot: 2 },
    maxRecords: 10,
    retentionMs: 1000,
    maxClockSkewMs: 300_000,
    now: () => WALL,
    monotonicNow: () => clock.monotonic,
  });
  services.push(service);
  return service;
}

describe('durable reconnect', () => {
  it('marks a started record lost on restart and never issues a second start', async () => {
    const directory = temporaryDirectory();
    const first = await open(directory, { monotonic: 0 });
    const request = candidate(retryId(WALL, 1));
    const admitted = await first.admitOrResolve(request);
    expect(admitted.kind).toBe('committed');
    if (admitted.kind !== 'committed') {
      return;
    }
    const dispatched = await first.transition(
      {
        requestId: admitted.record.requestId,
        version: admitted.record.version,
        owner: admitted.record.owner,
        workerIncarnation: admitted.record.workerIncarnation,
      },
      {
        kind: 'dispatch',
        startToken: admitted.startToken,
        lookup: request.lookup,
      },
    );
    expect(dispatched.kind).toBe('committed');
    await first.close();

    const second = await open(directory, { monotonic: 0 });
    const snapshot = await second.recover();
    expect(snapshot.records).toHaveLength(1);
    expect(snapshot.records[0].phase).toBe('lost');
    expect(snapshot.reservations['slot']).toBe(1);

    const retry = await second.admitOrResolve(candidate(retryId(WALL, 1)));
    expect(retry.kind).toBe('retained');
    if (retry.kind === 'retained') {
      expect('startToken' in retry).toBe(false);
    }

    const resolved = await second.transition(
      {
        requestId: snapshot.records[0].requestId,
        version: snapshot.records[0].version,
        owner: snapshot.records[0].owner,
        workerIncarnation: snapshot.records[0].workerIncarnation,
      },
      {
        kind: 'resolve',
        lookup: request.lookup,
      },
    );
    expect(resolved.kind).toBe('committed');
    expect((await second.recover()).reservations['slot']).toBeUndefined();
  });

  it('treats a resolved expired record as a miss and rejects its old identity', async () => {
    const directory = temporaryDirectory();
    const first = await open(directory, { monotonic: 0 });
    const request = candidate(retryId(WALL, 2));
    const admitted = await first.admitOrResolve(request);
    if (admitted.kind !== 'committed') {
      throw new Error('admission was not committed');
    }
    const terminal = await first.transition(
      {
        requestId: admitted.record.requestId,
        version: admitted.record.version,
        owner: admitted.record.owner,
        workerIncarnation: admitted.record.workerIncarnation,
      },
      { kind: 'terminal', lookup: request.lookup },
    );
    if (terminal.kind !== 'committed') {
      throw new Error('terminal transition was not committed');
    }
    const resolved = await first.transition(
      {
        requestId: terminal.record.requestId,
        version: terminal.record.version,
        owner: terminal.record.owner,
        workerIncarnation: terminal.record.workerIncarnation,
      },
      { kind: 'resolve', lookup: request.lookup },
    );
    expect(resolved.kind).toBe('committed');
    await first.close();

    const clock = { monotonic: 0 };
    const second = await open(directory, clock);
    clock.monotonic = 4_000;
    expect(await second.lookup(request.requestId)).toBeNull();
    expect(await second.expire()).toBe(1);
    const old = await second.admitOrResolve(candidate(retryId(WALL, 2)));
    expect(old.kind).toBe('rejected');
    if (old.kind === 'rejected') {
      expect(old.error.code).toBe('REQUEST_EXPIRED');
    }
    const fresh = await second.admitOrResolve(
      candidate(retryId(WALL + 4_000, 3)),
    );
    expect(fresh.kind).toBe('committed');
  });
});
