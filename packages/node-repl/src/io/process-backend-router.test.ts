import { expect, it, vi } from 'vitest';
import {
  ProcessBackendRouter,
  type ProcessBackendRouterOptions,
} from './process-backend-router.js';
import type { EndpointIdentityBackend } from './endpoint-contract.js';
import type { CleanupFacts, ProcessBackend } from './process-contract.js';
import type { Owner } from './types.js';
import type { PipeTransportBackend } from './pipe-contract.js';

const owner: Owner = {
  hostId: 'fixture',
  brokerInstance: 'fixture',
  sessionId: 'fixture',
  generation: 1,
};
const proved: CleanupFacts = {
  scope: 'job',
  complete: true,
  certainty: 'proved',
  pending: [],
};
const pending: CleanupFacts = {
  scope: 'job',
  complete: false,
  certainty: 'uncertain',
  pending: ['owned-fixture'],
};

/** Scripted unit fixture; this supplies no native process/cleanup evidence. */
function fixture(
  release: ProcessBackend['release'],
  extra: Partial<
    Pick<
      ProcessBackendRouterOptions,
      'createEndpointIdentity' | 'createPipeWorker' | 'maxWorkers'
    >
  > = {},
) {
  const unused = (): never => {
    throw new Error('Unexpected fixture call.');
  };
  const create = vi.fn(() => {
    const backend = {
      claim: (_owner, _operation, _request, signal) => {
        const claim = {
          operationId: _operation,
          requestId: _request,
          signal,
          revoked: false,
          revoke: () => {
            claim.revoked = true;
          },
        };
        return claim;
      },
      release,
      capabilities: unused,
      clock: unused,
      resolveProgram: unused,
      allocateStreams: unused,
      spawn: unused,
      write: unused,
      closeStdin: unused,
      cancel: unused,
      extendDeadline: unused,
      cleanup: unused,
    } satisfies ProcessBackend;
    // The owner observation is an optional provider, not part of the required
    // backend surface; attach it after the structural check.
    return Object.assign(backend, {
      diagnosticNativeOwner: () => ({
        available: true,
        value: {
          owner: { sessionId: owner.sessionId, generation: owner.generation },
          state: 'owned',
          incarnation: 'fixture-incarnation',
          cleanupScope: 'job',
          cleanupRequested: false,
          cleanupProved: false,
        },
      }),
    });
  });
  const router = new ProcessBackendRouter({
    maxWorkers: 1,
    create,
    capabilities: () => ({
      byteSpawn: false,
      ownership: null,
      clock: { kind: 'monotonic', suspendAware: false },
      deadlineEnforcedNatively: false,
      detail: 'scripted fixture',
    }),
    clock: () => ({
      capability: { kind: 'monotonic', suspendAware: false },
      nowMs: () => 0,
    }),
    ...extra,
  });
  return { router, create };
}

it('shares the worker limit across processes and session pipe workers in both directions', async () => {
  const transport: PipeTransportBackend = {
    capabilities: () => ({
      listen: true,
      connect: true,
      halfClose: false,
      bytePath: 'native',
      detail: null,
    }),
    clock: () => ({
      capability: { kind: 'monotonic', suspendAware: true },
      nowMs: () => 0,
    }),
    listen: async (input) => ({
      endpointId: input.endpointId,
      listenerId: input.listenerId,
      workerIncarnation: 'worker',
      resolved: { kind: 'windows-pipe', path: 'fixture' },
      consumerMode: input.consumerMode,
      maxConnections: input.maxConnections,
      close: async () => proved,
    }),
    connect: vi.fn(),
    accept: vi.fn(),
    cleanupOpen: async () => proved,
  };
  const createPipeWorker = vi.fn(() => ({
    transport,
    retire: async () => proved,
  }));
  const { router } = fixture(async () => proved, { createPipeWorker });
  const signal = new AbortController().signal;
  const input = {
    owner,
    endpointId: 'pipe',
    requestId: 'pipe-request',
    listenerId: 'listener',
    endpoint: { kind: 'local' as const, name: 'fixture' },
    consumerMode: 'live' as const,
    maxConnections: 1,
    deadlineNativeMs: 100,
    signal,
  };
  const process = router.claim(owner, 'process', 'process-request', signal);
  await expect(router.pipeTransport.listen(input)).rejects.toMatchObject({
    code: 'CAPACITY_EXCEEDED',
  });
  expect(createPipeWorker).not.toHaveBeenCalled();
  await router.release(process);
  const listener = await router.pipeTransport.listen(input);
  expect(router.diagnostics().activeWorkers).toBe(1);
  expect(() => router.claim(owner, 'other', 'other-request', signal)).toThrow();
  await listener.close({ deadlineNativeMs: 100 });
  expect(router.diagnostics().activeWorkers).toBe(0);
});

it('keeps the cleanup scope of a retired worker for diagnostics', async () => {
  const { router } = fixture(async () => proved);
  const signal = new AbortController().signal;
  const claim = router.claim(owner, 'op-scope', 'req-scope', signal);
  const selector = { sessionId: owner.sessionId, generation: owner.generation };
  const live = router.diagnosticNativeWorkers(selector);
  expect(live.available).toBe(true);
  if (!live.available) return;
  expect(live.value.map((row) => row.native.state)).toContain('owned');
  await router.release(claim);
  const retired = router.diagnosticNativeWorkers(selector);
  expect(retired.available).toBe(true);
  if (!retired.available) return;
  expect(
    retired.value.map((row) => ({
      state: row.native.state,
      scope: row.native.cleanupScope,
      proved: row.native.cleanupProved,
    })),
  ).toContainEqual({ state: 'retired', scope: 'job', proved: true });
});
it('retains uncertain owners at capacity and shares in-flight release until proof arrives', async () => {
  let settle!: (facts: CleanupFacts) => void;
  const release = vi
    .fn<ProcessBackend['release']>()
    .mockImplementationOnce(
      () =>
        new Promise((resolve) => {
          settle = resolve;
        }),
    )
    .mockResolvedValue(proved);
  const { router, create } = fixture(release);
  const claim = router.claim(
    owner,
    'first',
    'request',
    new AbortController().signal,
  );
  const first = router.release(claim);
  const repeated = router.release(claim);
  await Promise.resolve();
  expect(release).toHaveBeenCalledTimes(1);
  settle(pending);
  expect(await first).toEqual(pending);
  expect(await repeated).toEqual(pending);
  expect(() =>
    router.claim(owner, 'second', 'other', new AbortController().signal),
  ).toThrow();
  expect(create).toHaveBeenCalledTimes(1);
  expect(await router.release(claim)).toEqual(proved);
  expect(router.diagnostics().activeWorkers).toBe(0);
  expect(await router.cleanup(claim)).toEqual(proved);
  expect(await router.release(claim)).toEqual(proved);
  expect(release).toHaveBeenCalledTimes(2);
});

it('closes intake synchronously and preserves pending cleanup across disposal attempts', async () => {
  const release = vi
    .fn<ProcessBackend['release']>()
    .mockResolvedValueOnce(pending)
    .mockResolvedValue(proved);
  const { router, create } = fixture(release);
  const aborted = new AbortController();
  aborted.abort();
  expect(() =>
    router.claim(owner, 'aborted', 'aborted', aborted.signal),
  ).toThrow();
  expect(create).not.toHaveBeenCalled();
  const claim = router.claim(
    owner,
    'first',
    'request',
    new AbortController().signal,
  );
  const closing = router.dispose();
  expect(claim.revoked).toBe(true);
  expect(() =>
    router.claim(owner, 'late', 'late', new AbortController().signal),
  ).toThrow();
  expect(await closing).toMatchObject({ complete: false, pending: [claim] });
  expect(await router.dispose()).toEqual({
    complete: true,
    pending: [],
    pendingEndpoints: [],
  });
  const foreign = {
    operationId: 'foreign',
    requestId: 'foreign',
    signal: new AbortController().signal,
    revoked: false,
    revoke() {},
  };
  expect(() => router.cleanup(foreign)).toThrow();
});

function endpointFixture(options: { maxWorkers?: number } = {}) {
  const release = vi
    .fn<EndpointIdentityBackend['release']>()
    .mockResolvedValue(true);
  const open = vi.fn<EndpointIdentityBackend['open']>().mockResolvedValue({
    workerIncarnation: 'fixture-worker',
    streamNumber: 1,
  });
  const createEndpointIdentity = vi.fn(() => ({
    clock: () => ({
      capability: { kind: 'monotonic' as const, suspendAware: true },
      nowMs: () => 0,
    }),
    open,
    release,
  }));
  const base = fixture(async () => proved, {
    createEndpointIdentity,
    ...options,
  });
  const input = {
    owner,
    endpointId: 'endpoint-one',
    requestId: 'request-one',
    directions: ['out' as const],
    signal: new AbortController().signal,
    deadlineNativeMs: 100,
  };
  return { ...base, input, release, open, createEndpointIdentity };
}

it('serves a new endpoint open from a successor while the last release is in flight', async () => {
  const { router, input, release, createEndpointIdentity } = endpointFixture({
    maxWorkers: 2,
  });
  await router.endpointIdentity.open(input);
  let finish!: (complete: boolean) => void;
  release.mockImplementationOnce(
    () =>
      new Promise<boolean>((resolve) => {
        finish = resolve;
      }),
  );
  const retiring = router.endpointIdentity.release(input);
  await Promise.resolve();
  // The session's next file endpoint must not be refused because a
  // predecessor's last endpoint is still retiring.
  await expect(
    router.endpointIdentity.open({
      ...input,
      endpointId: 'successor-endpoint',
      requestId: 'successor-request',
    }),
  ).resolves.toMatchObject({ workerIncarnation: 'fixture-worker' });
  expect(createEndpointIdentity).toHaveBeenCalledTimes(2);
  expect(router.diagnostics().activeWorkers).toBe(2);
  finish(true);
  expect(await retiring).toBe(true);
  expect(router.diagnostics().activeWorkers).toBe(1);
  expect(await router.dispose()).toMatchObject({
    complete: true,
    pendingEndpoints: [],
  });
});

it('shares one endpoint worker within a generation and counts it against process capacity', async () => {
  const { router, input, createEndpointIdentity } = endpointFixture();
  await router.endpointIdentity.open(input);
  await router.endpointIdentity.open({
    ...input,
    endpointId: 'endpoint-two',
    requestId: 'request-two',
  });
  expect(createEndpointIdentity).toHaveBeenCalledTimes(1);
  expect(() =>
    router.claim(owner, 'operation', 'request-process', input.signal),
  ).toThrow();
  await expect(
    router.endpointIdentity.open({
      ...input,
      owner: { ...owner, generation: 2 },
      endpointId: 'other-generation',
    }),
  ).rejects.toMatchObject({ code: 'CAPACITY_EXCEEDED' });
  expect(await router.endpointIdentity.release(input)).toBe(true);
  expect(router.diagnostics().activeWorkers).toBe(1);
  expect(await router.dispose()).toMatchObject({
    complete: true,
    pendingEndpoints: [],
  });
});

it('retains a failed endpoint open without dead-ending the session on a retiring worker', async () => {
  const { router, input, open, release, createEndpointIdentity } =
    endpointFixture({ maxWorkers: 2 });
  open.mockRejectedValueOnce(new Error('lost acknowledgement'));
  await expect(router.endpointIdentity.open(input)).rejects.toThrow(
    'lost acknowledgement',
  );
  release.mockResolvedValueOnce(false);
  expect(await router.endpointIdentity.release(input)).toBe(false);
  // The unproved endpoint stays owned and counted.
  expect(router.diagnostics().activeWorkers).toBe(1);
  // A successor never receives an identity the retiring worker still holds.
  await expect(router.endpointIdentity.open(input)).rejects.toMatchObject({
    code: 'BACKEND_UNAVAILABLE',
  });
  expect(createEndpointIdentity).toHaveBeenCalledTimes(1);
  // A later open is answered by a successor worker, never refused for good.
  await expect(
    router.endpointIdentity.open({
      ...input,
      endpointId: 'new',
      requestId: 'new',
    }),
  ).resolves.toMatchObject({ workerIncarnation: 'fixture-worker' });
  expect(createEndpointIdentity).toHaveBeenCalledTimes(2);
  expect(router.diagnostics().activeWorkers).toBe(2);
  // Releasing the retained endpoint still reaches the worker that owns it.
  expect(await router.endpointIdentity.release(input)).toBe(true);
  expect(router.diagnostics().activeWorkers).toBe(1);
  expect(await router.dispose()).toMatchObject({
    complete: true,
    pendingEndpoints: [],
  });
});

it('serializes releases sharing an endpoint worker so only the final one retires it', async () => {
  const { router, input, release, createEndpointIdentity } = endpointFixture();
  const other = {
    ...input,
    endpointId: 'endpoint-two',
    requestId: 'request-two',
  };
  await router.endpointIdentity.open(input);
  await router.endpointIdentity.open(other);
  let finish!: (complete: boolean) => void;
  release.mockImplementationOnce(
    () =>
      new Promise<boolean>((resolve) => {
        finish = resolve;
      }),
  );
  const first = router.endpointIdentity.release(input);
  const second = router.endpointIdentity.release(other);
  await Promise.resolve();
  expect(release).toHaveBeenCalledTimes(1);
  // An in-flight release of one endpoint leaves the worker usable for another
  // endpoint: it is not retiring while endpoints remain.
  await expect(
    router.endpointIdentity.open({
      ...input,
      endpointId: 'new',
      requestId: 'new',
    }),
  ).resolves.toMatchObject({ workerIncarnation: 'fixture-worker' });
  expect(createEndpointIdentity).toHaveBeenCalledTimes(1);
  finish(true);
  expect(await first).toBe(true);
  expect(await second).toBe(true);
  // Both releases retired their endpoints; the later open keeps the worker.
  expect(router.diagnostics().activeWorkers).toBe(1);
  expect(await router.dispose()).toMatchObject({
    complete: true,
    pendingEndpoints: [],
  });
});
