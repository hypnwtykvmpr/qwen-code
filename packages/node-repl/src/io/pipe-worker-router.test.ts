import { expect, it, vi } from 'vitest';
import { PipeWorkerRouter } from './pipe-worker-router.js';
import type {
  PipeConnectionHandle,
  PipeListenerHandle,
  PipeTransportBackend,
} from './pipe-contract.js';
import type { CleanupFacts } from './process-contract.js';

const clean: CleanupFacts = {
  scope: 'job',
  complete: true,
  certainty: 'proved',
  pending: [],
};
const pending: CleanupFacts = {
  scope: 'job',
  complete: false,
  certainty: 'uncertain',
  pending: ['worker'],
};
const owner = {
  hostId: 'h',
  brokerInstance: 'b',
  sessionId: 's',
  generation: 1,
};
const input = (endpointId: string) => ({
  owner,
  endpointId,
  requestId: endpointId,
  endpoint: { kind: 'local' as const, name: 'fixture' },
  consumerMode: 'live' as const,
  deadlineNativeMs: 10_000,
  signal: new AbortController().signal,
});

function fixture(options: { groups?: number } = {}) {
  const retire = vi
    .fn<(_: number) => Promise<CleanupFacts>>()
    .mockResolvedValue(clean);
  const close = vi.fn().mockResolvedValue({
    ...clean,
    closedDirections: ['out', 'in'],
    disposition: 'drained',
    discarded: [],
  });
  const listenerClose = vi.fn().mockResolvedValue(clean);
  const connect = vi.fn<PipeTransportBackend['connect']>().mockImplementation(
    async (value) =>
      ({
        endpointId: value.endpointId,
        listenerId: null,
        streamNumber: 1,
        workerIncarnation: 'w',
        peer: null,
        halfClose: 'unsupported',
        outputBounds: { producerBufferedBytes: 0, maxBatchBytes: 1 },
        close,
        read: vi.fn(),
        write: vi.fn(),
        settleIo: vi.fn(),
        counters: vi.fn(),
        offset: vi.fn(),
      }) as PipeConnectionHandle,
  );
  const listen = vi.fn<PipeTransportBackend['listen']>().mockImplementation(
    async (value) =>
      ({
        endpointId: value.endpointId,
        listenerId: value.listenerId,
        workerIncarnation: 'w',
        consumerMode: value.consumerMode,
        maxConnections: value.maxConnections,
        resolved: { kind: 'windows-pipe', path: 'fixture' },
        close: listenerClose,
      }) as PipeListenerHandle,
  );
  const cleanupOpen = vi
    .fn<PipeTransportBackend['cleanupOpen']>()
    .mockResolvedValue(clean);
  const transport = {
    connect,
    listen,
    cleanupOpen,
    accept: vi.fn(),
    capabilities: vi.fn(),
    clock: vi.fn(),
  } satisfies PipeTransportBackend;
  const create = vi.fn(() => ({ transport, retire }));
  const router: PipeWorkerRouter = new PipeWorkerRouter({
    create,
    capacity: () => router.size < (options.groups ?? 1),
    clock: () => ({
      capability: { kind: 'monotonic', suspendAware: true },
      nowMs: () => 0,
    }),
  });
  return { router, create, retire, connect, close, cleanupOpen, transport };
}

it('keeps delivered connections independent and retains uncertain final worker retirement', async () => {
  const { router, create, retire } = fixture();
  const listener = await router.listen({
    ...input('listener'),
    listenerId: 'listener',
    maxConnections: 2,
  });
  const connection = await router.connect(input('connection'));
  expect(create).toHaveBeenCalledTimes(1);
  expect(await listener.close({ deadlineNativeMs: 100 })).toEqual(clean);
  expect(retire).not.toHaveBeenCalled();
  await connection.close({ direction: 'out', deadlineNativeMs: 100 });
  expect(retire).not.toHaveBeenCalled();
  retire.mockResolvedValueOnce(pending);
  expect((await connection.close({ deadlineNativeMs: 100 })).complete).toBe(
    false,
  );
  expect(router.size).toBe(1);
  await expect(
    router.connect({
      ...input('other'),
      owner: { ...owner, sessionId: 'other' },
    }),
  ).rejects.toMatchObject({ code: 'CAPACITY_EXCEEDED' });
  expect((await connection.close({ deadlineNativeMs: 100 })).complete).toBe(
    true,
  );
  expect(router.size).toBe(0);
  expect(router.pendingEndpoints).toEqual([]);
});

it('keeps a failed open charged and refuses a foreign cleanup before touching transport', async () => {
  const { router, connect, cleanupOpen, retire } = fixture();
  connect.mockRejectedValueOnce(new Error('observer timed out'));
  await expect(router.connect(input('uncertain'))).rejects.toThrow(
    'observer timed out',
  );
  expect(router.pendingEndpoints).toEqual(['uncertain']);
  const cleanup = {
    owner,
    requestId: 'uncertain',
    endpointId: 'uncertain',
    deadlineNativeMs: 100,
  };
  await expect(
    router.cleanupOpen({ ...cleanup, owner: { ...owner, generation: 2 } }),
  ).rejects.toMatchObject({ code: 'ENDPOINT_MISSING' });
  expect(cleanupOpen).not.toHaveBeenCalled();
  cleanupOpen.mockResolvedValueOnce(pending);
  expect((await router.cleanupOpen(cleanup)).complete).toBe(false);
  expect(retire).not.toHaveBeenCalled();
  expect((await router.cleanupOpen(cleanup)).complete).toBe(true);
  expect(router.size).toBe(0);
});

it('serves fresh work from a newly created worker after a proved retirement', async () => {
  const { router, create, retire, close } = fixture();
  await router.connect(input('dead'));
  close.mockResolvedValueOnce({
    scope: 'job',
    complete: false,
    certainty: 'uncertain',
    pending: ['worker'],
  });
  const dead = await router.connect(input('dead'));
  const first = await dead.close({ deadlineNativeMs: 100 });
  expect(first.complete).toBe(false);
  expect(router.size).toBe(1);
  // The next close retries the exact retirement; once proved the group is gone.
  expect((await dead.close({ deadlineNativeMs: 100 })).complete).toBe(true);
  expect(retire).toHaveBeenCalledTimes(1);
  expect(router.size).toBe(0);
  // Fresh work is served by a newly created worker, not the dead group.
  const fresh = await router.connect(input('fresh'));
  expect(create).toHaveBeenCalledTimes(2);
  expect(fresh.endpointId).toBe('fresh');
  await fresh.close({ deadlineNativeMs: 100 });
  expect(router.size).toBe(0);
});

it('serves a new pipe endpoint from a successor while the final retirement is in flight', async () => {
  const { router, retire, create } = fixture({ groups: 2 });
  const first = await router.connect(input('one'));
  let finish!: (facts: CleanupFacts) => void;
  retire.mockImplementationOnce(
    () =>
      new Promise<CleanupFacts>((resolve) => {
        finish = resolve;
      }),
  );
  const closing = first.close({ deadlineNativeMs: 100 });
  await Promise.resolve();
  // The session's next pipe endpoint must not be refused because the
  // predecessor's last endpoint is still retiring.
  const second = await router.connect(input('two'));
  expect(create).toHaveBeenCalledTimes(2);
  expect(router.size).toBe(2);
  finish(pending);
  expect((await closing).complete).toBe(false);
  // The unproved predecessor stays charged next to its successor.
  expect(router.size).toBe(2);
  expect((await second.close({ deadlineNativeMs: 100 })).complete).toBe(true);
  expect(router.size).toBe(1);
  await router.dispose(100);
  expect(router.size).toBe(0);
});

it('keeps a pinned pipe endpoint on its own worker and serves the next from a successor', async () => {
  const { router, retire, create, cleanupOpen } = fixture({
    groups: 2,
  });
  const first = await router.connect(input('one'));
  retire.mockResolvedValueOnce(pending);
  expect((await first.close({ deadlineNativeMs: 100 })).complete).toBe(false);
  // The unproved endpoint stays owned and counted.
  expect(router.size).toBe(1);
  expect(router.pendingEndpoints).toEqual(['one']);
  // An identity the retiring worker still holds is never re-issued.
  await expect(router.connect(input('one'))).rejects.toMatchObject({
    code: 'BACKEND_UNAVAILABLE',
  });
  expect(create).toHaveBeenCalledTimes(1);
  // A different endpoint is answered by a successor worker.
  const second = await router.connect(input('two'));
  expect(create).toHaveBeenCalledTimes(2);
  expect(router.size).toBe(2);
  // Cleanup of the retained endpoint still reaches the worker that owns it.
  cleanupOpen.mockResolvedValueOnce(clean);
  expect(
    (
      await router.cleanupOpen({
        owner,
        requestId: 'one',
        endpointId: 'one',
        deadlineNativeMs: 100,
      })
    ).complete,
  ).toBe(true);
  expect(router.size).toBe(1);
  await second.close({ deadlineNativeMs: 100 });
  expect(router.size).toBe(0);
});

it('re-evaluates one-way narrowing as workers are adopted and retired', async () => {
  const { router, transport } = fixture();
  const caps = {
    listen: true,
    connect: true,
    halfClose: false as const,
    bytePath: 'native' as const,
    detail: null,
    oneWay: true,
    oneWayNarrowed: false,
  };
  transport.capabilities = vi.fn(() => ({ ...caps }));
  // Nothing adopted yet: no group has declared the adapter.
  expect(router.capabilities().oneWay).toBe(false);
  expect(router.capabilities().oneWayNarrowed).toBe(false);
  const connection = await router.connect(input('narrow'));
  expect(router.capabilities().oneWay).toBe(true);
  expect(router.capabilities().oneWayNarrowed).toBe(false);
  // An adopted hello that lacks the adapter narrows the router on the next read.
  caps.oneWayNarrowed = true;
  expect(router.capabilities().oneWayNarrowed).toBe(true);
  await connection.close({ deadlineNativeMs: 100 });
  expect(router.size).toBe(0);
  // With the group retired the fact is no longer claimed.
  expect(router.capabilities().oneWayNarrowed).toBe(false);
});

it('retains failed host disposal and retries exact worker retirement without new intake', async () => {
  const { router, retire } = fixture();
  await router.connect(input('first'));
  await router.connect(input('second'));
  retire.mockResolvedValueOnce(pending);
  await router.dispose(100);
  expect(router.pendingEndpoints).toEqual(['first', 'second']);
  await expect(router.connect(input('third'))).rejects.toMatchObject({
    code: 'ENDPOINT_CLOSED',
  });
  await router.dispose(200);
  expect(retire).toHaveBeenCalledTimes(2);
  expect(router.size).toBe(0);
});
