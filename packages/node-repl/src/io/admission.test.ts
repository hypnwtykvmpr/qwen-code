/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

import {
  appendFileSync,
  mkdtempSync,
  readFileSync,
  readdirSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { afterEach, describe, expect, it } from 'vitest';

import { DurableAdmissionService } from './admission.js';
import type { AdmissionServiceOptions } from './admission.js';
import type {
  AdmissionCandidate,
  AdmissionDecision,
  AdmissionRecord,
  TransitionDecision,
} from './admission-types.js';
import { JOURNAL_FILE_NAME, JournalError } from './journal.js';
import type { OperationStatus, Owner } from './types.js';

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
  const directory = mkdtempSync(join(tmpdir(), 'node-repl-admission-'));
  directories.push(directory);
  return directory;
}

function retryId(timestamp: number, nonce: number): string {
  return `r1.${timestamp}.${nonce.toString(16).padStart(32, '0')}`;
}

function operationLookup(marker: string): AdmissionCandidate['lookup'] {
  return {
    lookupKind: 'operation',
    operation: { operationId: marker } as unknown as OperationStatus,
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
    lookup: operationLookup('operation-1'),
    reservations: { slot: 1 },
    ...overrides,
  };
}

interface Clock {
  monotonic: number;
}

async function service(
  directory: string,
  clock: Clock,
  overrides: Partial<AdmissionServiceOptions> = {},
): Promise<DurableAdmissionService> {
  const created = await DurableAdmissionService.open({
    directory,
    capacity: { slot: 2 },
    maxRecords: 10,
    retentionMs: 1000,
    maxClockSkewMs: 300_000,
    now: () => WALL,
    monotonicNow: () => clock.monotonic,
    ...overrides,
  });
  services.push(created);
  return created;
}

function committed(decision: AdmissionDecision) {
  if (decision.kind !== 'committed') {
    throw new Error(`expected committed, received ${decision.kind}`);
  }
  return decision;
}

it('I45 times the submitted durable admission through publication without replay samples or observer authority', async () => {
  const clock = { monotonic: 0 };
  const samples: Array<{ duration: number; owner: unknown }> = [];
  let release!: () => void;
  let entered!: () => void;
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  const entry = new Promise<void>((resolve) => {
    entered = resolve;
  });
  let armed = false;
  const broker = await service(temporaryDirectory(), clock, {
    beforeSync: async () => {
      if (armed) {
        entered();
        await gate;
      }
    },
    diagnostics: {
      timing: (_stage, duration, owner) => {
        samples.push({ duration, owner });
        throw new Error('observer failure must not revoke a durable decision');
      },
    },
  });
  await broker.recover();
  armed = true;
  const input = candidate(retryId(WALL, 951));
  const pending = broker.admitOrResolve(input);
  await entry;
  expect(samples).toEqual([]);
  clock.monotonic = 25;
  release();
  expect((await pending).kind).toBe('committed');
  expect(samples).toEqual([
    {
      duration: 25,
      owner: { sessionId: OWNER.sessionId, generation: OWNER.generation },
    },
  ]);
  expect((await broker.admitOrResolve(input)).kind).toBe('retained');
  await broker.lookup(input.requestId);
  expect(samples).toHaveLength(1);
  expect(
    (await broker.admitOrResolve(candidate(retryId(WALL, 952)))).kind,
  ).toBe('committed');
  expect(samples).toHaveLength(2);
});

function transitioned(decision: TransitionDecision) {
  if (decision.kind !== 'committed') {
    throw new Error(`expected committed transition, received ${decision.kind}`);
  }
  return decision;
}

function rejectionCode(decision: AdmissionDecision | TransitionDecision) {
  if (decision.kind !== 'rejected') {
    throw new Error(`expected rejected, received ${decision.kind}`);
  }
  return decision.error.code;
}

function expectation(record: AdmissionRecord) {
  return {
    requestId: record.requestId,
    version: record.version,
    owner: record.owner,
    workerIncarnation: record.workerIncarnation,
  };
}

describe('admission identity and dispatch', () => {
  it('reports published diagnostic counts without waiting for a held journal write', async () => {
    let enter!: () => void;
    let release!: () => void;
    const entered = new Promise<void>((resolve) => {
      enter = resolve;
    });
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const admission = await service(
      temporaryDirectory(),
      { monotonic: 0 },
      {
        beforeSync: () => {
          enter();
          return gate;
        },
      },
    );
    const pending = admission.admitOrResolve(candidate(retryId(WALL, 71)));
    try {
      await entered;
      const during = admission.diagnostics();
      expect(during).toEqual({
        admissions: 0,
        pinned: 0,
        cap: 10,
        drainRetained: 0,
        pendingWrites: 1,
        reservations: {},
        capacity: { slot: 2 },
      });
      expect(Object.isFrozen(during.reservations)).toBe(true);
      expect(Object.isFrozen(during.capacity)).toBe(true);
      release();
      expect((await pending).kind).toBe('committed');
      expect(admission.diagnostics()).toEqual({
        admissions: 1,
        pinned: 1,
        cap: 10,
        drainRetained: 0,
        pendingWrites: 0,
        reservations: { slot: 1 },
        capacity: { slot: 2 },
      });
      expect(during.admissions).toBe(0);
      expect(during.reservations).toEqual({});
    } finally {
      release();
      await pending;
    }
  });

  it('commits a new admission once and resolves an identical retry', async () => {
    const clock: Clock = { monotonic: 0 };
    const admission = await service(temporaryDirectory(), clock);
    const request = candidate(retryId(WALL, 1));

    const first = committed(await admission.admitOrResolve(request));
    expect(first.startToken.length).toBeGreaterThan(0);

    const second = await admission.admitOrResolve(candidate(retryId(WALL, 1)));
    expect(second.kind).toBe('retained');
    if (second.kind === 'retained') {
      expect('startToken' in second).toBe(false);
    }

    const conflict = await admission.admitOrResolve(
      candidate(retryId(WALL, 1), {
        canonicalHash: `sha256:${'b'.repeat(64)}`,
      }),
    );
    expect(rejectionCode(conflict)).toBe('REQUEST_CONFLICT');
  });

  it('consumes the start token on dispatch and never grants another', async () => {
    const clock: Clock = { monotonic: 0 };
    const admission = await service(temporaryDirectory(), clock);
    const request = candidate(retryId(WALL, 2));
    const first = committed(await admission.admitOrResolve(request));

    const dispatched = transitioned(
      await admission.transition(expectation(first.record), {
        kind: 'dispatch',
        startToken: first.startToken,
        lookup: request.lookup,
      }),
    );
    expect(dispatched.record.phase).toBe('started');
    expect(dispatched.record.version).toBe(2);

    const repeated = await admission.transition(
      expectation(dispatched.record),
      {
        kind: 'dispatch',
        startToken: first.startToken,
        lookup: request.lookup,
      },
    );
    expect(rejectionCode(repeated)).toBe('REQUEST_CONFLICT');

    const forged = await admission.admitOrResolve(candidate(retryId(WALL, 3)));
    const forgedDispatch = await admission.transition(
      expectation(committed(forged).record),
      {
        kind: 'dispatch',
        startToken: first.startToken,
        lookup: request.lookup,
      },
    );
    expect(rejectionCode(forgedDispatch)).toBe('REQUEST_CONFLICT');
  });

  it('clones caller input and never persists raw request extras', async () => {
    const clock: Clock = { monotonic: 0 };
    const directory = temporaryDirectory();
    const admission = await service(directory, clock);
    const request = candidate(retryId(WALL, 4), {
      source: 'secret-source-text',
      env: { TOKEN: 'secret-environment-value' },
    } as unknown as Partial<AdmissionCandidate>);
    const first = committed(await admission.admitOrResolve(request));

    request.owner!.sessionId = '<mutated-session>';
    (request.reservations as Record<string, number>)['slot'] = 99;
    (
      request.lookup as { operation: { operationId: string } }
    ).operation.operationId = 'mutated-operation';

    const stored = await admission.lookup(first.record.requestId);
    expect(stored?.owner?.sessionId).toBe(OWNER.sessionId);
    expect(stored?.reservations['slot']).toBe(1);
    expect(
      (stored?.lookup as { operation: { operationId: string } }).operation
        .operationId,
    ).toBe('operation-1');

    (
      stored!.lookup as { operation: { operationId: string } }
    ).operation.operationId = 'mutated-again';
    const again = await admission.lookup(first.record.requestId);
    expect(
      (again?.lookup as { operation: { operationId: string } }).operation
        .operationId,
    ).toBe('operation-1');

    const journal = readFileSync(join(directory, JOURNAL_FILE_NAME), 'utf8');
    expect(journal).not.toContain('secret-source-text');
    expect(journal).not.toContain('secret-environment-value');
  });

  it('does not treat a worker incarnation as request identity', async () => {
    const clock: Clock = { monotonic: 0 };
    const admission = await service(temporaryDirectory(), clock);
    const request = candidate(retryId(WALL, 6));
    committed(await admission.admitOrResolve(request));
    const retry = await admission.admitOrResolve(
      candidate(retryId(WALL, 6), {
        workerIncarnation: '<other-incarnation>',
      }),
    );
    expect(retry.kind).toBe('retained');
  });

  it('treats broker-minted lookup IDs as result data, not input identity', async () => {
    const clock: Clock = { monotonic: 0 };
    const admission = await service(temporaryDirectory(), clock);
    committed(await admission.admitOrResolve(candidate(retryId(WALL, 5))));
    const retry = await admission.admitOrResolve(
      candidate(retryId(WALL, 5), {
        lookup: operationLookup('broker-minted-operation-2'),
      }),
    );
    expect(retry.kind).toBe('retained');
  });
});

describe('journal bounds', () => {
  it('refuses an over-frame admission explicitly', async () => {
    const clock: Clock = { monotonic: 0 };
    const admission = await service(temporaryDirectory(), clock, {
      maxFrameBytes: 64,
      maxRecords: 100,
      capacity: { slot: 100 },
    });
    const decision = await admission.admitOrResolve(
      candidate(retryId(WALL, 7)),
    );
    expect(decision.kind).toBe('rejected');
    if (decision.kind === 'rejected') {
      expect(decision.error.code).toBe('CAPACITY_EXCEEDED');
      expect(decision.error.dimension).toBe('journal-frame');
    }
    expect(await admission.lookup(retryId(WALL, 7))).toBeNull();
  });

  it('refuses new admissions at the journal byte bound without uncertainty', async () => {
    const clock: Clock = { monotonic: 0 };
    const admission = await service(temporaryDirectory(), clock, {
      maxJournalBytes: 4096,
      maxFrameBytes: 1024,
      compactAtBytes: 10_000_000,
      maxRecords: 100,
      capacity: { slot: 100 },
    });
    const first = committed(
      await admission.admitOrResolve(candidate(retryId(WALL, 8))),
    );
    let sawCapacity = false;
    for (let index = 1; index <= 20; index += 1) {
      const decision = await admission.admitOrResolve(
        candidate(retryId(WALL, 8 + index)),
      );
      if (decision.kind === 'rejected') {
        expect(decision.error.code).toBe('CAPACITY_EXCEEDED');
        expect(decision.error.dimension).toBe('journal-bytes');
        sawCapacity = true;
        break;
      }
      expect(decision.kind).toBe('committed');
    }
    expect(sawCapacity).toBe(true);
    const after = await admission.admitOrResolve(candidate(retryId(WALL, 99)));
    expect(after.kind).toBe('rejected');
    expect(await admission.lookup(first.record.requestId)).not.toBeNull();
  });
});

describe('request timestamp boundaries', () => {
  it('accepts the exact skew boundary and rejects one millisecond beyond', async () => {
    const clock: Clock = { monotonic: 0 };
    const admission = await service(temporaryDirectory(), clock, {
      maxRecords: 100,
      capacity: { slot: 100 },
    });

    expect(
      (await admission.admitOrResolve(candidate(retryId(WALL + 300_000, 10))))
        .kind,
    ).toBe('committed');
    expect(
      rejectionCode(
        await admission.admitOrResolve(candidate(retryId(WALL + 300_001, 11))),
      ),
    ).toBe('REQUEST_CLOCK_SKEW');
  });

  it('expires exactly at the retention boundary, not one millisecond before', async () => {
    const clock: Clock = { monotonic: 0 };
    const admission = await service(temporaryDirectory(), clock, {
      maxRecords: 100,
      capacity: { slot: 100 },
    });

    expect(
      rejectionCode(
        await admission.admitOrResolve(candidate(retryId(WALL - 1000, 12))),
      ),
    ).toBe('REQUEST_EXPIRED');
    expect(
      (await admission.admitOrResolve(candidate(retryId(WALL - 999, 13)))).kind,
    ).toBe('committed');
  });

  it('resolves a retained record before any elapsed-time check', async () => {
    const clock: Clock = { monotonic: 0 };
    const admission = await service(temporaryDirectory(), clock, {
      retentionMs: 10,
    });
    const request = candidate(retryId(WALL, 14));
    committed(await admission.admitOrResolve(request));
    clock.monotonic = 5_000;

    const retry = await admission.admitOrResolve(candidate(retryId(WALL, 14)));
    expect(retry.kind).toBe('retained');
    expect((await admission.lookup(request.requestId))?.phase).toBe('admitted');
  });

  // DED-02 / api.md REQUEST_CLOCK_SKEW: "Admission for every start". Start
  // paths create provisional owners before their durable admission, so they
  // need the same age rule ahead of that work, without admitting anything.
  it('prechecks the same skew and expiry boundaries without admitting', async () => {
    const clock: Clock = { monotonic: 0 };
    const admission = await service(temporaryDirectory(), clock, {
      maxRecords: 100,
      capacity: { slot: 100 },
    });

    expect(await admission.precheckFresh(retryId(WALL + 300_000, 20))).toBe(
      null,
    );
    const skewed = await admission.precheckFresh(retryId(WALL + 300_001, 21));
    expect(skewed).toMatchObject({
      code: 'REQUEST_CLOCK_SKEW',
      phase: 'admission',
      retryable: true,
    });
    expect(
      (await admission.precheckFresh(retryId(WALL - 1000, 22)))?.code,
    ).toBe('REQUEST_EXPIRED');
    expect(await admission.precheckFresh(retryId(WALL - 999, 23))).toBe(null);
    // The precheck is the admission rule itself, not a second copy of it.
    expect(
      rejectionCode(
        await admission.admitOrResolve(candidate(retryId(WALL + 300_001, 21))),
      ),
    ).toBe(skewed?.code);
    // Nothing was admitted, reserved or journaled by the prechecks.
    expect(await admission.lookup(retryId(WALL + 300_000, 20))).toBe(null);
    expect((await admission.recover()).records).toEqual([]);
    // Unsupported syntax is left to structural validation and admission.
    expect(await admission.precheckFresh('not-a-request-id')).toBe(null);
  });

  it('prechecks a retained record as fresh-exempt, before any age check', async () => {
    const clock: Clock = { monotonic: 0 };
    const admission = await service(temporaryDirectory(), clock, {
      retentionMs: 10,
    });
    const request = candidate(retryId(WALL, 24));
    committed(await admission.admitOrResolve(request));
    clock.monotonic = 5_000;
    expect(await admission.precheckFresh(request.requestId)).toBe(null);
    expect((await admission.precheckFresh(retryId(WALL, 25)))?.code).toBe(
      'REQUEST_EXPIRED',
    );
  });
});

describe('expiry, reservations, and capacity', () => {
  it('keeps unresolved records pinned and releases capacity only on resolve', async () => {
    const clock: Clock = { monotonic: 0 };
    const admission = await service(temporaryDirectory(), clock, {
      maxRecords: 2,
      capacity: { slot: 1 },
    });
    const first = committed(
      await admission.admitOrResolve(candidate(retryId(WALL, 20))),
    );
    expect(
      rejectionCode(
        await admission.admitOrResolve(candidate(retryId(WALL, 21))),
      ),
    ).toBe('CAPACITY_EXCEEDED');

    const terminal = transitioned(
      await admission.transition(expectation(first.record), {
        kind: 'terminal',
        lookup: operationLookup('operation-terminal'),
      }),
    );
    clock.monotonic = 2_000;
    expect(await admission.lookup(first.record.requestId)).not.toBeNull();

    const resolved = transitioned(
      await admission.transition(expectation(terminal.record), {
        kind: 'resolve',
        lookup: operationLookup('operation-resolved'),
      }),
    );
    expect(resolved.record.lifecycleResolvedAt).toBe(WALL + 2_000);

    clock.monotonic = 4_000;
    expect(await admission.lookup(first.record.requestId)).toBeNull();
    expect(await admission.expire()).toBe(1);
    expect(
      (await admission.admitOrResolve(candidate(retryId(WALL + 4_000, 21))))
        .kind,
    ).toBe('committed');
  });

  it('refuses a new admission at the record cap while control operations work', async () => {
    const clock: Clock = { monotonic: 0 };
    const admission = await service(temporaryDirectory(), clock, {
      maxRecords: 1,
      capacity: { slot: 2 },
    });
    const first = committed(
      await admission.admitOrResolve(candidate(retryId(WALL, 22))),
    );
    expect(
      rejectionCode(
        await admission.admitOrResolve(candidate(retryId(WALL, 23))),
      ),
    ).toBe('CAPACITY_EXCEEDED');

    expect(await admission.lookup(first.record.requestId)).not.toBeNull();
    const terminal = transitioned(
      await admission.transition(expectation(first.record), {
        kind: 'terminal',
        lookup: operationLookup('operation-terminal'),
      }),
    );
    expect(terminal.record.phase).toBe('terminal');
  });

  it('serializes concurrent identical admissions', async () => {
    const clock: Clock = { monotonic: 0 };
    const admission = await service(temporaryDirectory(), clock);
    const request = candidate(retryId(WALL, 24));
    const decisions = await Promise.all([
      admission.admitOrResolve(request),
      admission.admitOrResolve(candidate(retryId(WALL, 24))),
    ]);
    const kinds = decisions.map((decision) => decision.kind).sort();
    expect(kinds).toEqual(['committed', 'retained']);
    const snapshot = await admission.recover();
    expect(snapshot.reservations['slot']).toBe(1);
  });
});

describe('restart recovery', () => {
  it('reconciles started work to lost without issuing a new start', async () => {
    const clock: Clock = { monotonic: 0 };
    const directory = temporaryDirectory();
    const firstService = await service(directory, clock);
    const request = candidate(retryId(WALL, 30));
    const first = committed(await firstService.admitOrResolve(request));
    const dispatched = transitioned(
      await firstService.transition(expectation(first.record), {
        kind: 'dispatch',
        startToken: first.startToken,
        lookup: request.lookup,
      }),
    );
    await firstService.close();

    const clock2: Clock = { monotonic: 0 };
    const secondService = await service(directory, clock2);
    const snapshot = await secondService.recover();
    expect(snapshot.records).toHaveLength(1);
    expect(snapshot.records[0].phase).toBe('lost');
    expect(snapshot.records[0].version).toBe(dispatched.record.version + 1);
    expect(snapshot.reservations['slot']).toBe(1);

    const retry = await secondService.admitOrResolve(
      candidate(retryId(WALL, 30)),
    );
    expect(retry.kind).toBe('retained');
    if (retry.kind === 'retained') {
      expect('startToken' in retry).toBe(false);
      expect(retry.record.phase).toBe('lost');
    }

    const resolved = transitioned(
      await secondService.transition(expectation(snapshot.records[0]), {
        kind: 'resolve',
        lookup: operationLookup('operation-recovered'),
      }),
    );
    expect(resolved.record.reservationsReleased).toBe(true);
    expect(
      (await secondService.recover()).reservations['slot'],
    ).toBeUndefined();
  });

  it('keeps terminal-but-unresolved records pinned across restart', async () => {
    const clock: Clock = { monotonic: 0 };
    const directory = temporaryDirectory();
    const firstService = await service(directory, clock, {
      capacity: { slot: 1 },
    });
    const first = committed(
      await firstService.admitOrResolve(candidate(retryId(WALL, 31))),
    );
    const terminal = transitioned(
      await firstService.transition(expectation(first.record), {
        kind: 'terminal',
        lookup: operationLookup('operation-terminal'),
      }),
    );
    await firstService.close();

    const clock2: Clock = { monotonic: 0 };
    const secondService = await service(directory, clock2, {
      capacity: { slot: 1 },
    });
    const snapshot = await secondService.recover();
    expect(snapshot.records[0].phase).toBe('terminal');
    expect(snapshot.reservations['slot']).toBe(1);
    expect(
      rejectionCode(
        await secondService.admitOrResolve(candidate(retryId(WALL, 32))),
      ),
    ).toBe('CAPACITY_EXCEEDED');

    transitioned(
      await secondService.transition(expectation(terminal.record), {
        kind: 'resolve',
        lookup: operationLookup('operation-resolved'),
      }),
    );
    expect(
      (await secondService.recover()).reservations['slot'],
    ).toBeUndefined();
  });
});

describe('storage fault boundaries', () => {
  it('repairs a torn tail and reports the discarded bytes', async () => {
    const clock: Clock = { monotonic: 0 };
    const directory = temporaryDirectory();
    const firstService = await service(directory, clock);
    const request = candidate(retryId(WALL, 40));
    committed(await firstService.admitOrResolve(request));
    await firstService.close();

    appendFileSync(
      join(directory, JOURNAL_FILE_NAME),
      Buffer.from([0xde, 0xad, 0xbe, 0xef, 0x01]),
    );

    const secondService = await service(directory, { monotonic: 0 });
    expect(secondService.storageRecovery.tornTailBytes).toBe(5);
    expect(secondService.storageRecovery.quarantinedTailFile).not.toBeNull();
    const quarantined = readFileSync(
      join(directory, secondService.storageRecovery.quarantinedTailFile!),
    );
    expect([...quarantined]).toEqual([0xde, 0xad, 0xbe, 0xef, 0x01]);
    expect(await secondService.lookup(request.requestId)).not.toBeNull();
  });

  it('refuses a corrupt frame explicitly', async () => {
    const clock: Clock = { monotonic: 0 };
    const directory = temporaryDirectory();
    const firstService = await service(directory, clock);
    committed(await firstService.admitOrResolve(candidate(retryId(WALL, 41))));
    await firstService.close();

    const journalPath = join(directory, JOURNAL_FILE_NAME);
    const bytes = readFileSync(journalPath);
    bytes[12] = bytes[12] ^ 0xff;
    writeFileSync(journalPath, bytes);

    await expect(
      DurableAdmissionService.open({
        directory,
        capacity: { slot: 1 },
        now: () => WALL,
        monotonicNow: () => 0,
      }),
    ).rejects.toThrow(JournalError);
  });

  it('retains uncertainty evidence when the journal frame is absent', async () => {
    const clock: Clock = { monotonic: 0 };
    const directory = temporaryDirectory();
    const admission = await service(directory, clock, {
      beforeSync: () => {
        throw new Error('injected sync fault');
      },
    });
    const request = candidate(retryId(WALL, 44));
    expect((await admission.admitOrResolve(request)).kind).toBe('uncertain');
    await admission.close();

    rmSync(join(directory, JOURNAL_FILE_NAME), { force: true });
    const reopened = await service(directory, { monotonic: 0 });
    expect(reopened.storageRecovery.uncertainRecords).toBe(1);
    const found = await reopened.lookup(request.requestId);
    expect(found?.phase).toBe('lost');
    const retry = await reopened.admitOrResolve(candidate(retryId(WALL, 44)));
    expect(retry.kind).toBe('retained');
    if (retry.kind === 'retained') {
      expect('startToken' in retry).toBe(false);
    }
    const resolved = transitioned(
      await reopened.transition(expectation(found!), {
        kind: 'resolve',
        lookup: operationLookup('operation-recovered'),
      }),
    );
    expect(resolved.record.reservationsReleased).toBe(true);
    expect(
      readdirSync(directory).filter((name) => name.startsWith('uncertain-')),
    ).toHaveLength(0);
  });

  it('keeps the event loop responsive during delayed persistence', async () => {
    const clock: Clock = { monotonic: 0 };
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const admission = await service(temporaryDirectory(), clock, {
      beforeSync: () => gate,
    });
    let ticks = 0;
    let settled = false;
    const timer = setInterval(() => {
      ticks += 1;
    }, 10);
    try {
      const pending = admission.admitOrResolve(candidate(retryId(WALL, 45)));
      pending.finally(() => {
        settled = true;
      });
      await new Promise((resolve) => setTimeout(resolve, 80));
      expect(ticks).toBeGreaterThan(0);
      expect(settled).toBe(false);
      release();
      expect((await pending).kind).toBe('committed');
    } finally {
      clearInterval(timer);
    }
  });

  it('surfaces an uncertain commit without issuing a token', async () => {
    const clock: Clock = { monotonic: 0 };
    const directory = temporaryDirectory();
    const admission = await service(directory, clock, {
      beforeSync: () => {
        throw new Error('injected sync fault');
      },
    });
    const request = candidate(retryId(WALL, 42));
    const uncertain = await admission.admitOrResolve(request);
    expect(uncertain.kind).toBe('uncertain');
    if (uncertain.kind === 'uncertain') {
      expect(uncertain.record?.phase).toBe('lost');
      expect(uncertain.record?.lookup.lookupKind).toBe('operation');
      if (uncertain.record?.lookup.lookupKind === 'operation') {
        expect(uncertain.record.lookup.operation).toMatchObject({
          terminal: 'lost',
          cleanupComplete: false,
        });
      }
      expect(uncertain.error.code).toBe('INTERNAL');
    }
    expect(
      (await admission.admitOrResolve(candidate(retryId(WALL, 43)))).kind,
    ).toBe('uncertain');
    await admission.close();

    const reopened = await service(directory, { monotonic: 0 });
    await reopened.recover();
    const found = await reopened.lookup(request.requestId);
    if (found !== null) {
      expect(found.phase).toBe('lost');
      expect(
        (await reopened.admitOrResolve(candidate(retryId(WALL, 42)))).kind,
      ).toBe('retained');
    }
  });
});

describe('transition validation and ownership', () => {
  it('matches lookup kinds and validates the captured owner', async () => {
    const clock: Clock = { monotonic: 0 };
    const admission = await service(temporaryDirectory(), clock);
    const request = candidate(retryId(WALL, 50));
    const first = committed(await admission.admitOrResolve(request));

    const wrongKind = await admission.transition(expectation(first.record), {
      kind: 'terminal',
      lookup: { lookupKind: 'session', session: {} } as never,
    });
    expect(rejectionCode(wrongKind)).toBe('ARGUMENT_INVALID');

    const resolveTooEarly = await admission.transition(
      expectation(first.record),
      { kind: 'resolve', lookup: request.lookup },
    );
    expect(rejectionCode(resolveTooEarly)).toBe('REQUEST_CONFLICT');

    const staleVersion = await admission.transition(
      { ...expectation(first.record), version: 2 },
      { kind: 'terminal', lookup: request.lookup },
    );
    expect(rejectionCode(staleVersion)).toBe('REQUEST_CONFLICT');

    const wrongOwner = await admission.transition(
      {
        ...expectation(first.record),
        owner: { ...OWNER, generation: 2 },
      },
      { kind: 'terminal', lookup: request.lookup },
    );
    expect(rejectionCode(wrongOwner)).toBe('OPERATION_NOT_OWNED');

    const wrongIncarnation = await admission.transition(
      {
        ...expectation(first.record),
        workerIncarnation: '<other-incarnation>',
      },
      { kind: 'terminal', lookup: request.lookup },
    );
    expect(rejectionCode(wrongIncarnation)).toBe('NATIVE_HANDLE_STALE');

    const unknown = await admission.transition(
      {
        ...expectation(first.record),
        requestId: retryId(WALL, 51),
      },
      { kind: 'terminal', lookup: request.lookup },
    );
    expect(rejectionCode(unknown)).toBe('OPERATION_UNKNOWN');

    const terminal = transitioned(
      await admission.transition(expectation(first.record), {
        kind: 'terminal',
        lookup: operationLookup('operation-terminal'),
      }),
    );
    const resolved = transitioned(
      await admission.transition(expectation(terminal.record), {
        kind: 'resolve',
        lookup: operationLookup('operation-resolved'),
      }),
    );
    const duplicate = await admission.transition(expectation(resolved.record), {
      kind: 'resolve',
      lookup: operationLookup('operation-resolved'),
    });
    expect(rejectionCode(duplicate)).toBe('REQUEST_CONFLICT');
  });

  it('keeps installation identity stable and excludes a second owner', async () => {
    const clock: Clock = { monotonic: 0 };
    const directory = temporaryDirectory();
    const firstService = await service(directory, clock);
    expect(firstService.installationId).toMatch(/^[0-9a-f]{32}$/);

    await expect(
      DurableAdmissionService.open({
        directory,
        capacity: { slot: 1 },
        now: () => WALL,
        monotonicNow: () => 0,
      }),
    ).rejects.toThrow(JournalError);

    await firstService.close();
    const secondService = await service(directory, { monotonic: 0 });
    expect(secondService.installationId).toBe(firstService.installationId);
  });
});
