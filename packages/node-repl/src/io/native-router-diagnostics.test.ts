/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */
import { expect, it, vi } from 'vitest';
import { ProcessBackendRouter } from './process-backend-router.js';
import type { CleanupFacts, ProcessBackend } from './process-contract.js';
import type { EndpointIdentityBackend } from './endpoint-contract.js';
import type {
  NativeEndpointDiagnosticProvider,
  NativeOwnerDiagnosticProvider,
  NativeOwnerObservation,
} from './native-diagnostics.js';
import type { PipeTransportBackend } from './pipe-contract.js';
import type { Owner } from './types.js';

const owner: Owner = {
  hostId: 'h',
  brokerInstance: 'b',
  sessionId: 's',
  generation: 1,
};
const pending: CleanupFacts = {
  scope: 'job',
  complete: false,
  certainty: 'uncertain',
  pending: ['worker'],
};
const proved: CleanupFacts = {
  scope: 'job',
  complete: true,
  certainty: 'proved',
  pending: [],
};
const unused = (): never => {
  throw new Error('Diagnostic read triggered an effect.');
};

function fixture() {
  const processState: NativeOwnerObservation = {
    owner,
    state: 'not-started',
    incarnation: null,
    cleanupScope: null,
    cleanupRequested: false,
    cleanupProved: false,
  };
  const endpointState: NativeOwnerObservation = {
    owner,
    state: 'owned',
    incarnation: 'identity-worker',
    cleanupScope: 'job',
    cleanupRequested: false,
    cleanupProved: false,
  };
  const pipeState: NativeOwnerObservation = {
    owner,
    state: 'owned',
    incarnation: 'pipe-worker',
    cleanupScope: 'job',
    cleanupRequested: false,
    cleanupProved: false,
  };
  const release = vi.fn<ProcessBackend['release']>().mockResolvedValue(pending);
  const process: ProcessBackend & NativeOwnerDiagnosticProvider = {
    claim: (_owner, operationId, requestId, signal) => ({
      operationId,
      requestId,
      signal,
      revoked: false,
      revoke: () => {},
    }),
    release,
    diagnosticNativeOwner: () => ({ available: true, value: processState }),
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
  };
  const identity: EndpointIdentityBackend &
    NativeOwnerDiagnosticProvider &
    NativeEndpointDiagnosticProvider = {
    clock: unused,
    open: vi.fn(),
    release: vi.fn().mockResolvedValue(false),
    diagnosticNativeOwner: () => ({ available: true, value: endpointState }),
    diagnosticNativeEndpoint: () => ({
      available: true,
      value: { proved: true },
    }),
  };
  const closedDirections = new Set<string>();
  let wholeClosed = false;
  const transport: PipeTransportBackend & NativeEndpointDiagnosticProvider = {
    capabilities: unused,
    clock: unused,
    connect: async (input) => ({
      endpointId: input.endpointId,
      listenerId: null,
      peer: null,
      halfClose: 'unsupported',
      streamNumber: 1,
      workerIncarnation: 'pipe-worker',
      outputBounds: { producerBufferedBytes: 0, maxBatchBytes: 1 },
      counters: unused,
      offset: unused,
      read: unused,
      write: unused,
      settleIo: unused,
      close: async (request) => {
        if (request.direction === undefined) {
          wholeClosed = true;
          closedDirections.add('out');
          closedDirections.add('in');
        } else closedDirections.add(request.direction);
        return {
          ...proved,
          closedDirections:
            request.direction === undefined
              ? ['in', 'out']
              : [request.direction],
          disposition: 'drained',
          discarded: [],
        };
      },
    }),
    accept: vi.fn(),
    cleanupOpen: vi.fn().mockResolvedValue(proved),
    diagnosticNativeEndpoint: ({ scope }) => ({
      available: true,
      value: {
        proved: scope === 'whole' ? wholeClosed : closedDirections.has(scope),
      },
    }),
    listen: async (input) => ({
      endpointId: input.endpointId,
      listenerId: input.listenerId,
      workerIncarnation: 'pipe-worker',
      resolved: { kind: 'windows-pipe', path: 'fixture' },
      consumerMode: input.consumerMode,
      maxConnections: input.maxConnections,
      close: async () => proved,
    }),
  };
  const retire = vi.fn().mockResolvedValue(pending);
  const router = new ProcessBackendRouter({
    maxWorkers: 4,
    create: () => process,
    createEndpointIdentity: () => identity,
    createPipeWorker: () => ({
      transport,
      retire,
      diagnosticNativeOwner: () => ({ available: true, value: pipeState }),
    }),
    capabilities: unused,
    clock: unused,
  });
  return {
    router,
    process,
    processState,
    identity,
    endpointState,
    pipeState,
    transport,
    release,
    retire,
  };
}

it('I45 router retains exact process subjects independently of startup and release observers', async () => {
  const f = fixture();
  const caller = { ...owner };
  const claim = f.router.claim(
    caller,
    'op',
    'request',
    new AbortController().signal,
  );
  caller.generation = 9;
  const initial = f.router.diagnosticNativeWorkers(owner);
  expect(initial).toMatchObject({
    available: true,
    value: [{ operationId: 'op', native: { state: 'not-started' } }],
  });
  expect(f.router.diagnostics().activeWorkers).toBe(1);
  expect(f.router.diagnosticNativeWorkers({ ...owner, generation: 9 })).toEqual(
    { available: true, value: [] },
  );
  Object.assign(f.processState, { state: 'starting', cleanupRequested: true });
  await f.router.release(claim);
  const observed = f.router.diagnosticNativeWorkers(owner);
  expect(observed).toMatchObject({
    available: true,
    value: [{ native: { state: 'starting', cleanupRequested: true } }],
  });
  if (!observed.available) throw new Error('Expected observation');
  Object.assign(observed.value[0]!.native.owner, { generation: 8 });
  expect(f.router.diagnosticNativeWorkers(owner)).toMatchObject({
    available: true,
    value: [{ native: { owner: { generation: 1 } } }],
  });
  expect(f.release).toHaveBeenCalledTimes(1);
  f.release.mockResolvedValueOnce(proved);
  await f.router.release(claim);
  // A proved release drops the live claim but keeps its last observed owner row,
  // so the subject outlives the live entry instead of vanishing from diagnostics.
  const retired = f.router.diagnosticNativeWorkers();
  expect(retired.available).toBe(true);
  if (!retired.available) return;
  expect(retired.value).toHaveLength(1);
  expect(retired.value[0]).toMatchObject({
    operationId: null,
    endpointIds: [],
    native: {
      owner: { sessionId: 's', generation: 1 },
      state: 'retired',
      incarnation: null,
      cleanupScope: null,
      cleanupRequested: true,
      cleanupProved: true,
    },
  });
});

it('I45 router forwards endpoint proof separately from retained outer identity worker', async () => {
  const f = fixture();
  await f.router.endpointIdentity.open({
    owner,
    endpointId: 'ep',
    requestId: 'req',
    directions: ['out'],
    signal: new AbortController().signal,
    deadlineNativeMs: 100,
  });
  await f.router.endpointIdentity.release({
    endpointId: 'ep',
    requestId: 'req',
    deadlineNativeMs: 100,
  });
  expect(
    f.router.endpointIdentity.diagnosticNativeEndpoint?.({
      endpointId: 'ep',
      scope: 'identity',
    }),
  ).toEqual({ available: true, value: { proved: true } });
  expect(f.router.diagnosticNativeWorkers(owner)).toMatchObject({
    available: true,
    value: [
      {
        operationId: null,
        endpointIds: ['ep'],
        native: { incarnation: 'identity-worker', cleanupProved: false },
      },
    ],
  });
  expect(f.identity.release).toHaveBeenCalledTimes(1);
});

it('I45 router forwards exact pipe scopes without treating worker retirement as endpoint proof', async () => {
  const f = fixture();
  const connection = await f.router.pipeTransport.connect({
    owner,
    endpointId: 'ls',
    requestId: 'req',
    endpoint: { kind: 'local', name: 'fixture' },
    consumerMode: 'live',
    signal: new AbortController().signal,
    deadlineNativeMs: 100,
  });
  await connection.close({ direction: 'out', deadlineNativeMs: 100 });
  expect(
    f.router.pipeTransport.diagnosticNativeEndpoint({
      endpointId: 'ls',
      scope: 'out',
    }),
  ).toEqual({ available: true, value: { proved: true } });
  expect(
    f.router.pipeTransport.diagnosticNativeEndpoint({
      endpointId: 'ls',
      scope: 'whole',
    }),
  ).toEqual({ available: true, value: { proved: false } });
  expect(f.retire).not.toHaveBeenCalled();
  await connection.close({ deadlineNativeMs: 100 });
  expect(
    f.router.pipeTransport.diagnosticNativeEndpoint({
      endpointId: 'ls',
      scope: 'whole',
    }),
  ).toEqual({ available: true, value: { proved: true } });
  expect(f.router.diagnosticNativeWorkers()).toMatchObject({
    available: true,
    value: [{ endpointIds: ['ls'], native: { incarnation: 'pipe-worker' } }],
  });
  expect(f.retire).toHaveBeenCalledTimes(1);
  expect(f.transport.cleanupOpen).not.toHaveBeenCalled();
});

it('I45 router refuses missing, throwing and foreign owner observations without inventing absence', () => {
  const f = fixture();
  f.router.claim(owner, 'op', 'req', new AbortController().signal);
  delete f.process.diagnosticNativeOwner;
  expect(f.router.diagnosticNativeWorkers()).toEqual({
    available: false,
    reason: 'not-instrumented',
  });
  f.process.diagnosticNativeOwner = unused;
  expect(f.router.diagnosticNativeWorkers()).toEqual({
    available: false,
    reason: 'proof-unavailable',
  });
  f.process.diagnosticNativeOwner = () => ({
    available: true,
    value: {
      ...f.processState,
      owner: { sessionId: 'foreign', generation: 1 },
    },
  });
  expect(f.router.diagnosticNativeWorkers()).toEqual({
    available: false,
    reason: 'proof-unavailable',
  });
  expect(
    f.router.endpointIdentity.diagnosticNativeEndpoint?.({
      endpointId: 'missing',
      scope: 'identity',
    }).available,
  ).toBe(false);
});
