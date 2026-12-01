import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { afterEach, expect, it } from 'vitest';
import { DurableAdmissionService } from '../io/admission.js';
import type {
  AdmissionCandidate,
  AdmissionRecord,
} from '../io/admission-types.js';
import { createDefaultLimits } from '../io/limits.js';
import { NodeReplSecurityPolicy } from '../security-policy.js';
import {
  SessionRegistry,
  descriptorHandle,
  type KernelControl,
  type SessionResult,
} from './registry.js';

const cleanup: Array<() => Promise<void>> = [];
afterEach(async () => {
  for (const close of cleanup.splice(0).reverse()) await close();
});
const rid = (n: number) =>
  `r1.${Date.now()}.${n.toString(16).padStart(32, '0')}`;
function okay<T>(result: SessionResult<T>): T {
  if (!result.ok) throw new Error(JSON.stringify(result.error));
  return result.result;
}
const lookup = (operationId: string): AdmissionCandidate['lookup'] =>
  ({
    lookupKind: 'operation',
    operation: { operationId, state: 'starting', terminal: null },
  }) as AdmissionCandidate['lookup'];
const expected = (record: AdmissionRecord) => ({
  requestId: record.requestId,
  version: record.version,
  owner: record.owner,
  workerIncarnation: record.workerIncarnation,
});

it('diagnostic capacity observes provisional resources and the shared listener job rule without releasing them', async () => {
  const f = await fixture({
    activePerSession: 3,
    listenersPerSession: 2,
    streamsPerSession: 8,
  });
  const listener = okay(
    await f.registry.acquireManagedListener(f.handle, 'ls-diag', rid(60), {
      processes: 0,
      streams: 0,
      ptys: 0,
    }),
  );
  const endpoint = okay(
    await f.registry.acquireEndpoint(f.handle, 'ep-diag', rid(61), {
      processes: 0,
      streams: 1,
      ptys: 0,
    }),
  );
  const operation = okay(
    await f.registry.acquireManagedOperation(f.handle, 'op-diag', rid(62), {
      processes: 1,
      streams: 2,
      ptys: 1,
    }),
  );
  const owner = operation.capture.owner;
  try {
    const snapshot = f.registry.diagnosticCapacity(owner);
    expect(
      Object.fromEntries(snapshot.map((row) => [row.name, row.used])),
    ).toEqual({
      'operations.activePerSession': 2,
      'processes.perSession': 1,
      'streams.perSession': 3,
      'processes.ptyPerSession': 1,
      'listeners.perSession': 1,
    });
    expect(
      snapshot.find((row) => row.name === 'streams.perSession')?.limit,
    ).toBe(8);
    snapshot[0].used = 500;
    expect(f.registry.diagnosticCapacity(owner)[0].used).toBe(2);
    expect(f.registry.diagnosticCapacity(null)).toEqual([]);
    expect(
      f.registry.diagnosticCapacity({
        ...owner,
        generation: owner.generation + 1,
      }),
    ).toEqual([]);
    expect(listener.signal.aborted).toBe(false);
    expect(endpoint.signal.aborted).toBe(false);
  } finally {
    operation.rollbackUnsubmitted();
    endpoint.release();
    listener.release();
  }
  expect(
    f.registry.diagnosticCapacity(owner).every((row) => row.used === 0),
  ).toBe(true);
});

async function fixture(
  options: {
    activePerSession?: number;
    listenersPerSession?: number;
    streamsPerSession?: number;
  } = {},
) {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'managed-launch-'));
  let gate: Promise<void> | undefined;
  let entered: (() => void) | undefined;
  const admission = await DurableAdmissionService.open({
    directory: path.join(root, 'journal'),
    capacity: {
      'operations.activeGlobal': 8,
      'processes.global': 16,
      'streams.global': 32,
      'processes.ptyGlobal': 4,
      'listeners.global': 2,
    },
    beforeSync: () => {
      entered?.();
      return gate;
    },
  });
  const limits = createDefaultLimits();
  limits.operations.activePerSession = options.activePerSession ?? 1;
  if (options.listenersPerSession !== undefined)
    limits.listeners.perSession = options.listenersPerSession;
  if (options.streamsPerSession !== undefined)
    limits.streams.perSession = options.streamsPerSession;
  const state = {
    complete: true,
    certainty: 'proved' as const,
    pendingProcessIds: [],
  };
  const adapter: KernelControl = {
    start() {
      throw new Error('This fixture must not execute a kernel.');
    },
    getGeneration: () => 1,
    getCleanupState: () => state,
    reconcileCleanup: () => state,
    reset: async () => ({ generation: 2, cleanup: state }),
    close: async () => ({ generation: 1, cleanup: state }),
  };
  let clock = Date.now();
  const registry = new SessionRegistry({
    admission,
    hostId: 'test-host',
    brokerInstance: 'test-broker',
    limits,
    runtime: {
      homeDir: root,
      tmpRootDir: path.join(root, 'tmp'),
      policy: NodeReplSecurityPolicy.default(),
      readableRoots: [root],
      envBaseline: { SAMPLE: 'before' },
      createAdapter: () => adapter,
      now: () => clock,
      idleExpiryMs: 1000,
    },
  });
  cleanup.push(async () => {
    await registry.dispose();
    await admission.close();
    fs.rmSync(root, { recursive: true, force: true });
  });
  const session = okay(await registry.open({ requestId: rid(1), cwd: root }));
  return {
    admission,
    registry,
    handle: descriptorHandle(session),
    advance: () => {
      clock += 2000;
    },
    pause: () => {
      let release!: () => void;
      const began = new Promise<void>((resolve) => {
        entered = resolve;
      });
      gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      return {
        began,
        release: () => {
          gate = undefined;
          entered = undefined;
          release();
        },
      };
    },
  };
}

it.each(['admit', 'dispatch'] as const)(
  'revokes a managed launch while %s is waiting for durable storage',
  async (stage) => {
    const f = await fixture();
    const lease = okay(
      await f.registry.acquireManagedOperation(f.handle, 'op-1', rid(2), {
        processes: 1,
        streams: 2,
        ptys: 0,
      }),
    );
    const candidate = {
      canonicalHash: `sha256:${'a'.repeat(64)}`,
      workerIncarnation: null,
      lookup: lookup('op-1'),
    };
    if (stage === 'dispatch')
      expect((await lease.admit(candidate)).kind).toBe('committed');
    const paused = f.pause();
    const pending =
      stage === 'admit'
        ? lease.admit(candidate)
        : lease.dispatch(candidate.lookup);
    await paused.began;
    const resetting = f.registry.reset(f.handle);
    expect(lease.signal.aborted).toBe(true);
    // Status remains responsive while the journal and lifecycle fence are busy.
    expect((await f.registry.list({})).ok).toBe(true);
    paused.release();
    const decision = await pending;
    expect(decision.kind).toBe('committed');
    if (stage === 'admit')
      expect((await lease.dispatch(candidate.lookup)).kind).toBe('rejected');
    expect(() => lease.assertLaunchable()).toThrow();
    const reset = okay(await resetting);
    expect(reset.cleanup.complete).toBe(false);
    expect(reset.cleanup.pending).toEqual(['op-1']);
    expect(reset.affectedOperations).toEqual(['op-1']);
    expect(
      (await f.admission.recover()).reservations['operations.activeGlobal'],
    ).toBe(1);
    const record = await f.admission.lookup(lease.requestId);
    if (!record) throw new Error('missing admitted record');
    const terminal = await f.admission.transition(expected(record), {
      kind: 'terminal',
      lookup: candidate.lookup,
    });
    if (terminal.kind !== 'committed') throw new Error('terminal failed');
    const resolved = await f.admission.transition(expected(terminal.record), {
      kind: 'resolve',
      lookup: candidate.lookup,
    });
    if (resolved.kind !== 'committed') throw new Error('resolution failed');
    lease.releaseAfterResolution(resolved);
    expect((await f.admission.recover()).reservations).toEqual({});
    const newHandle = descriptorHandle(reset.session);
    const next = okay(
      await f.registry.acquireManagedOperation(newHandle, 'op-2', rid(3), {
        processes: 1,
        streams: 2,
        ptys: 0,
      }),
    );
    try {
      const stale = await f.registry.reset(f.handle);
      expect(stale.ok).toBe(false);
      expect(next.signal.aborted).toBe(false);
    } finally {
      next.rollbackUnsubmitted();
    }
  },
);

it('keeps immutable captured configuration, active expiry protection and session resource reservations', async () => {
  const f = await fixture();
  const lease = okay(
    await f.registry.acquireManagedOperation(f.handle, 'op-1', rid(4), {
      processes: 1,
      streams: 2,
      ptys: 0,
    }),
  );
  const admitted = await lease.admit({
    canonicalHash: `sha256:${'b'.repeat(64)}`,
    workerIncarnation: null,
    lookup: lookup('op-1'),
  });
  expect(admitted.kind).toBe('committed');
  const dispatched = await lease.dispatch(lookup('op-1'));
  expect(dispatched.kind).toBe('committed');
  lease.assertLaunchable();
  okay(await f.registry.update(f.handle, { envPatch: { SAMPLE: 'after' } }));
  expect(lease.capture.env['SAMPLE']).toBe('before');
  expect(Object.isFrozen(lease.capture.env)).toBe(true);
  expect(Object.isFrozen(lease.capture.limits.bytes)).toBe(true);
  const overflow = await f.registry.acquireManagedOperation(
    f.handle,
    'op-2',
    rid(5),
    { processes: 1, streams: 2, ptys: 0 },
  );
  expect(overflow.ok).toBe(false);
  if (!overflow.ok)
    expect(overflow.error.dimension).toBe('operations.activePerSession');
  f.advance();
  const listed = okay(await f.registry.list({}));
  expect(listed.sessions[0]?.state).toBe('open');
  const closed = okay(await f.registry.close(f.handle));
  expect(lease.signal.aborted).toBe(true);
  expect(closed.cleanup.pending).toEqual(['op-1']);
  expect(closed.cleanup.complete).toBe(false);
  expect(() => lease.rollbackUnsubmitted()).toThrow();
});

it('releases the session lifecycle fence at endpoint registration so later cells admit', async () => {
  const f = await fixture();
  const claim = okay(
    await f.registry.acquireEndpoint(f.handle, 'ep-1', rid(6), {
      processes: 0,
      streams: 1,
      ptys: 0,
    }),
  );
  // The synchronous registration must not hold the session mutex: a later
  // evaluation has to reach admission instead of waiting on the fence.
  const executed = await Promise.race([
    f.registry.execute(f.handle, { requestId: rid(7), code: '1 + 1' }),
    new Promise((resolve) => setTimeout(() => resolve('fence-held'), 500)),
  ]);
  expect(executed).not.toBe('fence-held');
  // An endpoint consumes a stream slot, never an operation slot.
  const operation = okay(
    await f.registry.acquireManagedOperation(f.handle, 'op-1', rid(8), {
      processes: 1,
      streams: 2,
      ptys: 0,
    }),
  );
  operation.rollbackUnsubmitted();
  claim.release();
  claim.release();
  const afterRelease = await Promise.race([
    f.registry.execute(f.handle, { requestId: rid(9), code: '2 + 2' }),
    new Promise((resolve) => setTimeout(() => resolve('fence-held'), 500)),
  ]);
  expect(afterRelease).not.toBe('fence-held');
});
it('shares the job slot between operations and listeners and enforces the listener cap', async () => {
  const f = await fixture({ activePerSession: 2, listenersPerSession: 1 });
  const listener = okay(
    await f.registry.acquireManagedListener(f.handle, 'ls-1', rid(20), {
      processes: 0,
      streams: 0,
      ptys: 0,
    }),
  );
  const secondListener = await f.registry.acquireManagedListener(
    f.handle,
    'ls-2',
    rid(21),
    { processes: 0, streams: 0, ptys: 0 },
  );
  expect(secondListener.ok).toBe(false);
  if (!secondListener.ok)
    expect(secondListener.error.dimension).toBe('listeners.perSession');
  const operation = okay(
    await f.registry.acquireManagedOperation(f.handle, 'op-1', rid(22), {
      processes: 1,
      streams: 2,
      ptys: 0,
    }),
  );
  const admitted = await operation.admit({
    canonicalHash: 'sha256:' + 'c'.repeat(64),
    workerIncarnation: null,
    lookup: lookup('op-1'),
  });
  expect(admitted.kind).toBe('committed');
  const dispatched = await operation.dispatch(lookup('op-1'));
  expect(dispatched.kind).toBe('committed');
  const overflow = await f.registry.acquireManagedOperation(
    f.handle,
    'op-2',
    rid(23),
    { processes: 1, streams: 2, ptys: 0 },
  );
  expect(overflow.ok).toBe(false);
  if (!overflow.ok)
    expect(overflow.error.dimension).toBe('operations.activePerSession');
  listener.release();
  listener.release();
  const admittedListenerSlot = await f.registry.acquireManagedListener(
    f.handle,
    'ls-3',
    rid(24),
    { processes: 0, streams: 0, ptys: 0 },
  );
  // The dispatched operation owns one of two job slots; the listener takes the
  // second, and a further operation then exceeds the shared job limit.
  if (!admittedListenerSlot.ok) throw admittedListenerSlot.error;
  const thirdJob = await f.registry.acquireManagedOperation(
    f.handle,
    'op-3',
    rid(32),
    { processes: 1, streams: 2, ptys: 0 },
  );
  expect(thirdJob.ok).toBe(false);
  if (!thirdJob.ok)
    expect(thirdJob.error.dimension).toBe('operations.activePerSession');
  admittedListenerSlot.result.release();
});

it('leaves a stream-only endpoint unaffected by a full operation table', async () => {
  const f = await fixture({ activePerSession: 1 });
  const operation = okay(
    await f.registry.acquireManagedOperation(f.handle, 'op-1', rid(25), {
      processes: 1,
      streams: 2,
      ptys: 0,
    }),
  );
  const admitted = await operation.admit({
    canonicalHash: 'sha256:' + 'd'.repeat(64),
    workerIncarnation: null,
    lookup: lookup('op-1'),
  });
  expect(admitted.kind).toBe('committed');
  const dispatched = await operation.dispatch(lookup('op-1'));
  expect(dispatched.kind).toBe('committed');
  const endpoint = okay(
    await f.registry.acquireEndpoint(f.handle, 'ep-1', rid(26), {
      processes: 0,
      streams: 1,
      ptys: 0,
    }),
  );
  expect(endpoint.signal.aborted).toBe(false);
  endpoint.release();
});

it('revokes listener holds with the session generation and releases them once', async () => {
  const f = await fixture({ activePerSession: 2 });
  const listener = okay(
    await f.registry.acquireManagedListener(f.handle, 'ls-reset', rid(27), {
      processes: 0,
      streams: 0,
      ptys: 0,
    }),
  );
  await f.registry.reset(f.handle);
  expect(listener.signal.aborted).toBe(true);
  listener.release();
  listener.release();
});

it('keeps a later listener claim when a stale release runs, with no count drift', async () => {
  const f = await fixture({ activePerSession: 2, listenersPerSession: 1 });
  const first = okay(
    await f.registry.acquireManagedListener(f.handle, 'ls-again', rid(28), {
      processes: 0,
      streams: 0,
      ptys: 0,
    }),
  );
  first.release();
  const second = okay(
    await f.registry.acquireManagedListener(f.handle, 'ls-again', rid(29), {
      processes: 0,
      streams: 0,
      ptys: 0,
    }),
  );
  first.release();
  expect(second.signal.aborted).toBe(false);
  const blocked = await f.registry.acquireManagedListener(
    f.handle,
    'ls-other',
    rid(30),
    { processes: 0, streams: 0, ptys: 0 },
  );
  expect(blocked.ok).toBe(false);
  second.release();
  const admitted = okay(
    await f.registry.acquireManagedListener(f.handle, 'ls-other', rid(31), {
      processes: 0,
      streams: 0,
      ptys: 0,
    }),
  );
  admitted.release();
});

it('keeps listener identities distinct from later operation and endpoint claims', async () => {
  const f = await fixture({ activePerSession: 3 });
  const listener = okay(
    await f.registry.acquireManagedListener(f.handle, 'shared-id', rid(40), {
      processes: 0,
      streams: 0,
      ptys: 0,
    }),
  );
  for (const attempt of [
    () =>
      f.registry.acquireManagedOperation(f.handle, 'shared-id', rid(41), {
        processes: 0,
        streams: 0,
        ptys: 0,
      }),
    () =>
      f.registry.acquireEndpoint(f.handle, 'shared-id', rid(42), {
        processes: 0,
        streams: 1,
        ptys: 0,
      }),
  ]) {
    const result = await attempt();
    expect(result.ok).toBe(false);
    if (!result.ok) expect(result.error.code).toBe('REQUEST_CONFLICT');
  }
  listener.release();
});

it('mirrors operation-owned listener capacity into the durable global reservation', async () => {
  const f = await fixture({ activePerSession: 2 });
  const lease = okay(
    await f.registry.acquireManagedOperation(f.handle, 'op-listener', rid(43), {
      processes: 0,
      streams: 0,
      ptys: 0,
      listeners: 1,
    }),
  );
  const admitted = await lease.admit({
    canonicalHash: 'sha256:' + 'e'.repeat(64),
    workerIncarnation: null,
    lookup: lookup('op-listener'),
  });
  expect(admitted.kind).toBe('committed');
  if (admitted.kind !== 'committed') throw new Error('admission failed');
  expect(admitted.record.reservations['listeners.global']).toBe(1);
  lease.releaseAdmission();
});

it('rejects explicit null listener counts rather than treating them as omitted', async () => {
  const f = await fixture({ activePerSession: 2 });
  const resources = {
    processes: 0,
    streams: 0,
    ptys: 0,
    listeners: null as unknown as number,
  };
  const result = await f.registry.acquireManagedListener(
    f.handle,
    'ls-null',
    rid(44),
    resources,
  );
  expect(result.ok).toBe(false);
  if (!result.ok) expect(result.error.code).toBe('ARGUMENT_INVALID');
  const next = okay(
    await f.registry.acquireManagedListener(f.handle, 'ls-valid', rid(45), {
      processes: 0,
      streams: 0,
      ptys: 0,
    }),
  );
  next.release();
});
