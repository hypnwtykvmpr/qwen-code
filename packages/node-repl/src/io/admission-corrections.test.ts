/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

import { spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { afterEach, describe, expect, it } from 'vitest';

import { DurableAdmissionService } from './admission.js';
import type { AdmissionServiceOptions } from './admission.js';
import type { AdmissionCandidate, AdmissionRecord } from './admission-types.js';
import { JOURNAL_LOCK_FILE_NAME } from './journal.js';
import type { OperationStatus, Owner } from './types.js';
import { parseSessionHandle } from '../sessions/handles.js';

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
  const directory = mkdtempSync(join(tmpdir(), 'node-repl-corrections-'));
  directories.push(directory);
  return directory;
}

function retryId(timestamp: number, nonce: number): string {
  return `r1.${timestamp}.${nonce.toString(16).padStart(32, '0')}`;
}

function operationLookup(): AdmissionCandidate['lookup'] {
  return {
    lookupKind: 'operation',
    operation: {
      operationId: 'operation-1',
      state: 'running',
    } as unknown as OperationStatus,
  };
}

function candidate(
  requestId: string,
  overrides: Partial<AdmissionCandidate> = {},
): AdmissionCandidate {
  return {
    requestId,
    kind: 'operation',
    canonicalHash: `sha256:${'a'.repeat(64)}`,
    owner: { ...OWNER },
    workerIncarnation: null,
    configVersion: 1,
    lookup: operationLookup(),
    reservations: {},
    ...overrides,
  };
}

async function open(
  directory: string,
  overrides: Partial<AdmissionServiceOptions> = {},
): Promise<DurableAdmissionService> {
  const service = await DurableAdmissionService.open({
    directory,
    capacity: { slot: 100 },
    maxRecords: 100,
    retentionMs: 1000,
    maxClockSkewMs: 300_000,
    now: () => WALL,
    monotonicNow: () => 0,
    ...overrides,
  });
  services.push(service);
  return service;
}

function expectation(record: AdmissionRecord) {
  return {
    requestId: record.requestId,
    version: record.version,
    owner: record.owner,
    workerIncarnation: record.workerIncarnation,
  };
}

describe('R1 uncertain visibility', () => {
  it('keeps an uncertain admission visible and pinned before reopen', async () => {
    const directory = temporaryDirectory();
    const admission = await open(directory, {
      capacity: { slot: 1 },
      beforeSync: () => {
        throw new Error('injected pre-sync fault');
      },
    });
    const request = candidate(retryId(WALL, 1), {
      reservations: { slot: 1 },
    });
    const decision = await admission.admitOrResolve(request);
    expect(decision.kind).toBe('uncertain');
    if (decision.kind === 'uncertain') {
      expect(decision.record?.phase).toBe('lost');
    }

    const visible = await admission.lookup(request.requestId);
    expect(visible?.phase).toBe('lost');
    expect(visible?.reservations['slot']).toBe(1);
    const inventory = await admission.recover();
    expect(
      inventory.records.some(
        (record) => record.requestId === request.requestId,
      ),
    ).toBe(true);
    expect(inventory.reservations['slot']).toBe(1);

    await admission.close();
    const reopened = await open(directory, { capacity: { slot: 1 } });
    const recovered = await reopened.lookup(request.requestId);
    expect(recovered?.phase).toBe('lost');
    const retry = await reopened.admitOrResolve(candidate(retryId(WALL, 1)));
    expect(retry.kind).toBe('retained');
    if (retry.kind === 'retained') {
      expect('startToken' in retry).toBe(false);
    }
    const blocked = await reopened.admitOrResolve(
      candidate(retryId(WALL, 2), { reservations: { slot: 1 } }),
    );
    expect(blocked.kind).toBe('rejected');
    if (blocked.kind === 'rejected') {
      expect(blocked.error.code).toBe('CAPACITY_EXCEEDED');
    }
  });

  it('publishes a conservative projection for an uncertain transition', async () => {
    const directory = temporaryDirectory();
    let syncs = 0;
    const admission = await open(directory, {
      beforeSync: () => {
        syncs += 1;
        if (syncs === 2) {
          throw new Error('injected transition fault');
        }
      },
    });
    const request = candidate(retryId(WALL, 2));
    const admitted = await admission.admitOrResolve(request);
    expect(admitted.kind).toBe('committed');
    if (admitted.kind !== 'committed') {
      return;
    }
    const terminal = await admission.transition(expectation(admitted.record), {
      kind: 'terminal',
      lookup: request.lookup,
    });
    expect(terminal.kind).toBe('uncertain');
    const visible = await admission.lookup(request.requestId);
    expect(visible?.phase).toBe('lost');
    expect(visible?.reservationsReleased).toBe(false);
  });
});

describe('R2 control headroom', () => {
  it('keeps terminal and resolve writable at ordinary journal fullness', async () => {
    const directory = temporaryDirectory();
    const admission = await open(directory, {
      maxJournalBytes: 12_000,
      maxFrameBytes: 1024,
      compactAtBytes: 1_000_000,
      maxRecords: 200,
      capacity: {},
    });
    const first = await admission.admitOrResolve(candidate(retryId(WALL, 10)));
    expect(first.kind).toBe('committed');
    if (first.kind !== 'committed') {
      return;
    }
    let rejected = false;
    for (let index = 2; index < 40; index += 1) {
      const decision = await admission.admitOrResolve(
        candidate(retryId(WALL, 10 + index)),
      );
      if (decision.kind === 'rejected') {
        expect(decision.error.code).toBe('CAPACITY_EXCEEDED');
        expect(decision.error.dimension).toBe('journal-bytes');
        rejected = true;
        break;
      }
    }
    expect(rejected).toBe(true);

    const terminal = await admission.transition(expectation(first.record), {
      kind: 'terminal',
      lookup: operationLookup(),
    });
    expect(terminal.kind).toBe('committed');
    if (terminal.kind !== 'committed') {
      return;
    }
    const resolved = await admission.transition(expectation(terminal.record), {
      kind: 'resolve',
      lookup: operationLookup(),
    });
    expect(resolved.kind).toBe('committed');
    await admission.close();

    const reopened = await open(directory, {
      maxJournalBytes: 12_000,
      maxFrameBytes: 1024,
      compactAtBytes: 1_000_000,
      maxRecords: 200,
      capacity: {},
    });
    const after = await reopened.lookup(first.record.requestId);
    expect(after?.reservationsReleased).toBe(true);
    expect(after?.lifecycleResolvedAt).not.toBeNull();
  });

  it('refuses an underfunded 3064-byte admission before creating work', async () => {
    const admission = await open(temporaryDirectory(), {
      maxJournalBytes: 3064,
      maxFrameBytes: 1024,
    });
    const request = candidate(retryId(WALL, 20));
    const result = await admission.admitOrResolve(request);
    expect(result.kind).toBe('rejected');
    if (result.kind === 'rejected')
      expect(result.error.dimension).toBe('journal-bytes');
    expect(await admission.lookup(request.requestId)).toBeNull();
    expect((await admission.recover()).records).toHaveLength(0);
  });

  it.each([1, 1_000_000])(
    'settles repeated final growth with compaction threshold %i',
    async (compactAtBytes) => {
      const directory = temporaryDirectory();
      const options = {
        maxJournalBytes: 12_000,
        maxFrameBytes: 2048,
        compactAtBytes,
        capacity: { slot: 100 },
      };
      const admission = await open(directory, options);
      const request = candidate(retryId(WALL, 21), {
        reservations: { slot: 1 },
      });
      const first = await admission.admitOrResolve(request);
      expect(first.kind).toBe('committed');
      if (first.kind !== 'committed')
        throw new Error('fixture admission did not commit');
      const next = await admission.admitOrResolve(candidate(retryId(WALL, 22)));
      expect(next.kind).toBe('rejected');
      const dispatched = await admission.transition(expectation(first.record), {
        kind: 'dispatch',
        startToken: first.startToken,
        lookup: request.lookup,
      });
      expect(dispatched.kind).toBe('committed');
      if (dispatched.kind !== 'committed')
        throw new Error('fixture dispatch did not commit');
      const grown = operationLookup();
      if (grown.lookupKind !== 'operation') throw new Error('invalid fixture');
      grown.operation.secondaryErrors = [
        {
          code: 'INTERNAL',
          phase: 'cleanup',
          message: 'x'.repeat(1000),
          retryable: false,
        },
      ];
      const terminal = await admission.transition(
        expectation(dispatched.record),
        { kind: 'terminal', lookup: grown },
      );
      expect(terminal.kind).toBe('committed');
      await admission.close();
      const reopened = await open(directory, options);
      const retained = await reopened.lookup(request.requestId);
      expect(retained?.phase).toBe('terminal');
      if (!retained) throw new Error('fixture record missing');
      const resolved = await reopened.transition(expectation(retained), {
        kind: 'resolve',
        lookup: grown,
      });
      expect(resolved.kind).toBe('committed');
      expect((await reopened.recover()).reservations).toEqual({});
      await reopened.close();
      const final = await open(directory, options);
      expect(
        (await final.lookup(request.requestId))?.reservationsReleased,
      ).toBe(true);
    },
  );

  it('rejects a preview whose required recovery projection exceeds the frame bound', async () => {
    const admission = await open(temporaryDirectory(), { maxFrameBytes: 700 });
    const request = candidate(retryId(WALL, 23));
    const result = await admission.admitOrResolve(request);
    expect(result.kind).toBe('rejected');
    if (result.kind === 'rejected')
      expect(result.error.dimension).toBe('journal-frame');
    expect(await admission.lookup(request.requestId)).toBeNull();
  });

  it('preserves retired two-log development data and reports its unsupported format', async () => {
    const directory = temporaryDirectory();
    const initial = await open(directory);
    expect(
      (await initial.admitOrResolve(candidate(retryId(WALL, 24)))).kind,
    ).toBe('committed');
    await initial.close();
    const before = readFileSync(join(directory, 'journal.log'));
    writeFileSync(join(directory, 'control.log'), 'legacy-fixture');
    await expect(open(directory)).rejects.toMatchObject({
      code: 'unsupported-journal-format',
    });
    expect(readFileSync(join(directory, 'journal.log'))).toEqual(before);
    expect(readFileSync(join(directory, 'control.log'), 'utf8')).toBe(
      'legacy-fixture',
    );
  });

  it('keeps recovery lost transitions writable at ordinary fullness', async () => {
    const directory = temporaryDirectory();
    const admission = await open(directory, {
      maxJournalBytes: 12_000,
      maxFrameBytes: 1024,
      compactAtBytes: 1_000_000,
      maxRecords: 200,
      capacity: {},
    });
    const started: string[] = [];
    for (let index = 0; index < 40; index += 1) {
      const request = candidate(retryId(WALL, 100 + index));
      const decision = await admission.admitOrResolve(request);
      if (decision.kind === 'rejected') {
        break;
      }
      if (decision.kind !== 'committed') {
        break;
      }
      const dispatched = await admission.transition(
        expectation(decision.record),
        {
          kind: 'dispatch',
          startToken: decision.startToken,
          lookup: request.lookup,
        },
      );
      expect(dispatched.kind).toBe('committed');
      started.push(request.requestId);
    }
    expect(started.length).toBeGreaterThan(0);
    await admission.close();

    const reopened = await open(directory, {
      maxJournalBytes: 12_000,
      maxFrameBytes: 1024,
      compactAtBytes: 1_000_000,
      maxRecords: 200,
      capacity: {},
    });
    const snapshot = await reopened.recover();
    for (const requestId of started) {
      expect(
        snapshot.records.find((record) => record.requestId === requestId)
          ?.phase,
      ).toBe('lost');
    }
  });
});

describe('R3 process-lifetime ownership', () => {
  it('reclaims after an owned child exits without close', async () => {
    const directory = temporaryDirectory();
    const request = candidate(retryId(WALL, 200));
    const admissionUrl = new URL('./admission.ts', import.meta.url).href;
    const childCode = `
import { DurableAdmissionService } from ${JSON.stringify(admissionUrl)};
const service = await DurableAdmissionService.open({
  directory: ${JSON.stringify(directory)},
  capacity: { slot: 1 },
  now: () => ${WALL},
  monotonicNow: () => 0,
});
const decision = await service.admitOrResolve(${JSON.stringify(request)});
process.exit(decision.kind === 'committed' ? 0 : 2);
`;
    const child = spawnSync(
      process.execPath,
      ['--import', 'tsx/esm', '--input-type=module', '-e', childCode],
      {
        cwd: process.cwd(),
        encoding: 'utf8',
        timeout: 20_000,
        windowsHide: true,
      },
    );
    expect({ status: child.status, stderr: child.stderr }).toMatchObject({
      status: 0,
    });
    const reopened = await open(directory);
    const record = await reopened.lookup(request.requestId);
    expect(record).not.toBeNull();
  });

  it('allows one simultaneous replacement and protects a live owner', async () => {
    const directory = temporaryDirectory();
    const results = await Promise.allSettled([
      DurableAdmissionService.open({
        directory,
        capacity: { slot: 1 },
        now: () => WALL,
        monotonicNow: () => 0,
      }),
      DurableAdmissionService.open({
        directory,
        capacity: { slot: 1 },
        now: () => WALL,
        monotonicNow: () => 0,
      }),
    ]);
    const fulfilled = results.filter((result) => result.status === 'fulfilled');
    const rejected = results.filter((result) => result.status === 'rejected');
    expect(fulfilled).toHaveLength(1);
    expect(rejected).toHaveLength(1);
    if (fulfilled[0]?.status === 'fulfilled') {
      services.push(fulfilled[0].value);
    }
    const live = await DurableAdmissionService.open({
      directory,
      capacity: { slot: 1 },
      now: () => WALL,
      monotonicNow: () => 0,
    }).catch((error: unknown) => error);
    expect(live).toBeInstanceOf(Error);
  });

  it('ignores malformed advisory metadata and stale files', async () => {
    const directory = temporaryDirectory();
    writeFileSync(join(directory, JOURNAL_LOCK_FILE_NAME), '{"bad":');
    const admission = await open(directory);
    expect(admission.installationId).toMatch(/^[0-9a-f]{32}$/);
  });
});

describe('R4 recovered lookup projections', () => {
  it('projects operation and evaluation work to terminated lost', async () => {
    const operationDirectory = temporaryDirectory();
    const operationService = await open(operationDirectory);
    const operation = candidate(retryId(WALL, 300));
    const admitted = await operationService.admitOrResolve(operation);
    if (admitted.kind !== 'committed') {
      throw new Error('operation admission failed');
    }
    await operationService.transition(expectation(admitted.record), {
      kind: 'dispatch',
      startToken: admitted.startToken,
      lookup: operation.lookup,
    });
    await operationService.close();

    const operationReopened = await open(operationDirectory);
    const operationRecord = await operationReopened.lookup(operation.requestId);
    expect(operationRecord?.lookup.lookupKind).toBe('operation');
    if (operationRecord?.lookup.lookupKind === 'operation') {
      expect(operationRecord.lookup.operation.terminal).toBe('lost');
      expect(operationRecord.lookup.operation.cleanupComplete).toBe(false);
      expect(operationRecord.lookup.operation.cleanupCertainty).toBe(
        'uncertain',
      );
      expect(operationRecord.lookup.operation.outputComplete).toBe(false);
    }
    if (operationRecord?.lookup.lookupKind === 'operation') {
      const resolvedLookup: AdmissionCandidate['lookup'] = {
        lookupKind: 'operation',
        operation: {
          ...operationRecord.lookup.operation,
          terminal: 'succeeded',
          cleanupComplete: true,
          cleanupCertainty: 'proved',
        },
      };
      const resolved = await operationReopened.transition(
        expectation(operationRecord),
        { kind: 'resolve', lookup: resolvedLookup },
      );
      expect(resolved.kind).toBe('committed');
      if (resolved.kind !== 'committed') {
        return;
      }
      const afterResolve = await operationReopened.lookup(operation.requestId);
      if (afterResolve?.lookup.lookupKind === 'operation') {
        expect(afterResolve.lookup.operation.cleanupComplete).toBe(true);
        expect(afterResolve.lookup.operation.cleanupCertainty).toBe('proved');
        expect(afterResolve.version).toBe(resolved.record.version);
      }
    }

    const evaluationDirectory = temporaryDirectory();
    const evaluationService = await open(evaluationDirectory);
    const evaluation = candidate(retryId(WALL, 301), {
      kind: 'evaluation',
      lookup: {
        lookupKind: 'evaluation',
        evaluation: { phase: 'running', terminal: null } as never,
      },
      reservations: {},
    });
    const evaluationAdmitted =
      await evaluationService.admitOrResolve(evaluation);
    expect(evaluationAdmitted.kind).toBe('committed');
    await evaluationService.close();
    const evaluationReopened = await open(evaluationDirectory);
    const evaluationRecord = await evaluationReopened.lookup(
      evaluation.requestId,
    );
    if (evaluationRecord?.lookup.lookupKind === 'evaluation') {
      expect(evaluationRecord.lookup.evaluation.phase).toBe('terminal');
      expect(evaluationRecord.lookup.evaluation.terminal).toBe('lost');
    }
  });

  it('projects session, endpoint and drain recoveries as non-live', async () => {
    const sessionDirectory = temporaryDirectory();
    const sessionService = await open(sessionDirectory);
    const session = candidate(retryId(WALL, 302), {
      kind: 'session',
      owner: null,
      configVersion: null,
      lookup: {
        lookupKind: 'session',
        // Legacy durable descriptors predate the returned opaque handle.
        session: {
          hostId: OWNER.hostId,
          brokerInstance: OWNER.brokerInstance,
          sessionId: 's-00000000-0000-0000-0000-000000000001',
          generation: 7,
          state: 'open',
          expiresAt: '2026-01-01T00:00:00Z',
        } as never,
      },
      reservations: {},
    });
    expect((await sessionService.admitOrResolve(session)).kind).toBe(
      'committed',
    );
    await sessionService.close();
    const sessionReopened = await open(sessionDirectory);
    const sessionRecord = await sessionReopened.lookup(session.requestId);
    if (sessionRecord?.lookup.lookupKind === 'session') {
      expect(sessionRecord.lookup.session.state).toBe('closed');
      expect(sessionRecord.lookup.session.expiresAt).toBeNull();
      expect(parseSessionHandle(sessionRecord.lookup.session.handle)).toEqual({
        hostId: OWNER.hostId,
        brokerInstance: OWNER.brokerInstance,
        sessionId: 's-00000000-0000-0000-0000-000000000001',
        generation: 7,
      });
      expect(
        session.lookup.lookupKind === 'session' &&
          'handle' in session.lookup.session,
      ).toBe(false);
    }

    const endpointDirectory = temporaryDirectory();
    const endpointService = await open(endpointDirectory);
    const endpoint = candidate(retryId(WALL, 303), {
      kind: 'endpoint',
      lookup: {
        lookupKind: 'endpoint',
        endpoint: { state: 'ready' } as never,
      },
      reservations: {},
    });
    expect((await endpointService.admitOrResolve(endpoint)).kind).toBe(
      'committed',
    );
    await endpointService.close();
    const endpointReopened = await open(endpointDirectory);
    const endpointRecord = await endpointReopened.lookup(endpoint.requestId);
    if (endpointRecord?.lookup.lookupKind === 'endpoint') {
      expect(endpointRecord.lookup.endpoint.state).toBe('failed');
      expect(endpointRecord.lookup.endpoint.error?.certainty).toBe('uncertain');
    }

    const drainDirectory = temporaryDirectory();
    const drainService = await open(drainDirectory);
    const drain = candidate(retryId(WALL, 304), {
      kind: 'drain',
      lookup: {
        lookupKind: 'drain',
        drain: {
          state: 'stopping',
          admission: 'open',
          cleanup: { complete: true, certainty: 'proved' },
        } as never,
      },
      reservations: {},
    });
    expect((await drainService.admitOrResolve(drain)).kind).toBe('committed');
    await drainService.close();
    const drainReopened = await open(drainDirectory);
    const drainRecord = await drainReopened.lookup(drain.requestId);
    expect(drainRecord?.lookup.lookupKind).toBe('drain');
    if (drainRecord?.lookup.lookupKind === 'drain') {
      expect(drainRecord.lookup.drain.state).toBe('lost');
      expect(drainRecord.lookup.drain.admission).toBe('stopped');
      expect(drainRecord.lookup.drain.cleanup.complete).toBe(false);
    }
  });
});

describe('R5 read visibility and responsiveness', () => {
  it('serves committed and pending reads before an unrelated sync completes', async () => {
    const directory = temporaryDirectory();
    let release!: () => void;
    let paused = false;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const admission = await open(directory, {
      beforeSync: () => (paused ? gate : undefined),
    });
    const first = candidate(retryId(WALL, 400));
    const committed = await admission.admitOrResolve(first);
    expect(committed.kind).toBe('committed');

    paused = true;
    const inFlight = candidate(retryId(WALL, 401));
    const pendingAdmission = admission.admitOrResolve(inFlight);
    await new Promise((resolve) => setTimeout(resolve, 20));

    const existing = await Promise.race([
      admission.lookup(first.requestId),
      new Promise<null>((resolve) => setTimeout(() => resolve(null), 200)),
    ]);
    expect(existing).not.toBeNull();

    await expect(admission.lookup(inFlight.requestId)).rejects.toMatchObject({
      code: 'INTERNAL',
      certainty: 'uncertain',
    });

    release();
    expect((await pendingAdmission).kind).toBe('committed');
    const committedAgain = await admission.lookup(inFlight.requestId);
    expect(committedAgain?.phase).toBe('admitted');
    expect(committedAgain?.version).toBe(1);
  });
});
