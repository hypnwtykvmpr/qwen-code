import { readFileSync } from 'node:fs';
import vm from 'node:vm';
import { describe, expect, it } from 'vitest';
import { createManagedIoContext } from './kernel-io-bridge.js';
import { createDefaultLimits } from './limits.js';
import { success } from './response.js';
import type { AdmissionService } from './admission-types.js';
import type {
  ManagedOperationBroker,
  OperationRegistry,
} from './operations.js';
import type { PipeEndpointRegistry } from './pipe-registry.js';
import type {
  EndpointDescriptor,
  SessionDescriptor,
  StreamDirection,
} from './types.js';

/** Windows local pipe prefix, kept as data so escapes are never misread. */
const PIPES = '\\\\' + '.' + '\\\\pipe\\\\';

function harness(
  hostDuplexKind: 'windows-pipe' | 'unix-socket' = 'windows-pipe',
) {
  const limits = createDefaultLimits();
  const owner = {
    hostId: 'host',
    brokerInstance: 'broker',
    sessionId: 'session',
    generation: 1,
  };
  const session = {
    ...owner,
    state: 'open',
    expiresAt: null,
  } as unknown as SessionDescriptor;
  const entries = new Map<string, EndpointDescriptor>();
  const calls: Array<{ method: string; input: Record<string, unknown> }> = [];
  const describeEndpoint = (
    id: string,
    listener = false,
  ): EndpointDescriptor => ({
    endpointId: id,
    requestId: 'request.' + id,
    owner,
    workerIncarnation: 'worker',
    state: 'ready',
    kind: listener ? 'pipe-listener' : 'pipe-connection',
    listenerId: 'listener',
    endpoint: { kind: 'local', name: 'fixture' },
    consumerMode: 'live',
    retainedRange: null,
    capture: null,
    createdAt: new Date().toISOString(),
    deadlineAt: null,
    error: null,
    counters: {
      accepted: 0,
      written: 0,
      peerRead: null,
      retained: 0,
      discarded: 0,
    },
    streams: listener
      ? []
      : (['out', 'in'] as StreamDirection[]).map((direction) => ({
          owner,
          workerIncarnation: 'worker',
          operationId: null,
          endpointId: id,
          streamNumber: 7,
          kind: 'pipe',
          direction,
          media: 'bytes',
          halfClose: 'unsupported',
          finalOffset: null,
        })),
  });
  function opened(id: string, listener = false) {
    const endpoint = describeEndpoint(id, listener);
    entries.set(id, endpoint);
    return success(endpoint, session);
  }
  const pipes = {
    hostDuplexKind: () => hostDuplexKind,
    listen: async (input: Record<string, unknown>) => {
      calls.push({ method: 'listen', input });
      return opened('ep.listener', true);
    },
    connect: async (input: Record<string, unknown>) => {
      calls.push({ method: 'connect', input });
      return opened('ep.connection');
    },
    accept: async (input: Record<string, unknown>) => {
      calls.push({ method: 'accept', input });
      return opened('ep.accepted');
    },
    status: async (input: { endpointId: string }) =>
      success(entries.get(input.endpointId)!, session),
    list: () => [...entries.values()],
    readLive: async (input: Record<string, unknown>) => {
      calls.push({ method: 'readLive', input });
      return success(
        { bytes: Uint8Array.of(0, 255, 65), eof: false, cursor: 3 },
        session,
      );
    },
    write: async (input: Record<string, unknown>) => {
      calls.push({ method: 'write', input });
      return success(
        {
          acceptedBytes: 3,
          nextOffset: 3,
          replayed: false,
          deadlineAt: new Date().toISOString(),
        },
        session,
      );
    },
    closeConnection: async (input: { direction?: StreamDirection }) => {
      calls.push({ method: 'close', input });
      return success(
        {
          scope: 'job',
          complete: true,
          certainty: 'proved',
          pending: [],
          closedDirections: input.direction ? [input.direction] : ['out', 'in'],
          disposition: 'drained',
          discarded: [],
        },
        session,
      );
    },
    closeListener: async (input: Record<string, unknown>) => {
      calls.push({ method: 'listenerClose', input });
      return success({ closed: false, pending: ['open:ep.pending'] }, session);
    },
  } as unknown as PipeEndpointRegistry;
  const registry = { describe: () => session } as unknown as OperationRegistry;
  const broker = {} as ManagedOperationBroker;
  const context = createManagedIoContext(
    {
      pipes,
      registry,
      broker,
      limits,
      admission: { retryTimestamp: () => Date.now() } as AdmissionService,
    },
    {
      session: 'host-session',
      isActive: () => true,
      completion: new AbortController().signal,
      onOperation: () => {},
    },
  );
  const realm = vm.createContext({
    Buffer,
    bridge: {
      managedIoSync: () => JSON.stringify({ ok: true, result: context.limits }),
      managedIoCall: async (
        method: Parameters<typeof context.dispatch>[0],
        payload: string,
      ) =>
        JSON.stringify(
          await context.dispatch(
            method,
            JSON.parse(payload),
            new AbortController().signal,
          ),
        ),
    },
  });
  const source = readFileSync(
    new URL('../runtime/managed-io-facade.mjs', import.meta.url),
    'utf8',
  );
  vm.runInContext(
    source.replace(
      'export function createManagedIoFacade',
      'function createManagedIoFacade',
    ) + '\nglobalThis.io = createManagedIoFacade(bridge);',
    realm,
  );
  return { realm, context, calls, entries };
}

describe('pipe facade and host dispatch', () => {
  it('keeps a listener and duplex handle across cells with exact byte views and host session binding', async () => {
    const { realm, calls } = harness();
    await vm.runInContext(
      "io.pipe.listen({ requestId: 'listen', endpoint: { kind: 'local', name: 'fixture' }, session: 'forged' }).then(x => globalThis.listener=x)",
      realm,
    );
    await vm.runInContext(
      "listener.accept({requestId:'accept',listenerId:'forged'}).then(x => globalThis.connection=x)",
      realm,
    );
    expect(
      vm.runInContext(
        'connection.readable.streamNumber === connection.writable.streamNumber && connection.writeBytes instanceof Function',
        realm,
      ),
    ).toBe(true);
    const bytes = await vm.runInContext(
      'connection.readBytes({maxBytes:16}).then(x => Array.from(x.bytes))',
      realm,
    );
    expect(Array.from(bytes)).toEqual([0, 255, 65]);
    await vm.runInContext(
      "connection.writeBytes({writeId:'w',offset:0,bytes:new Uint8Array([9,0,255,65,9]).subarray(1,4)})",
      realm,
    );
    expect(
      calls.find((call) => call.method === 'listen')?.input['session'],
    ).toBe('host-session');
    expect(
      calls.find((call) => call.method === 'accept')?.input['listenerId'],
    ).toBe('listener');
    expect(
      Array.from(
        calls.find((call) => call.method === 'write')?.input[
          'bytes'
        ] as Uint8Array,
      ),
    ).toEqual([0, 255, 65]);
    const closed = await vm.runInContext(
      "connection.close({direction:'out'})",
      realm,
    );
    expect(closed).toMatchObject({
      closed: true,
      closedDirections: ['out'],
      discarded: [],
      pendingCleanup: [],
    });
    const listenerClose = await vm.runInContext('listener.close()', realm);
    expect(listenerClose).toMatchObject({
      closed: false,
      pending: [],
      pendingCleanup: ['open:ep.pending'],
    });
  });

  it('returns realm-local half-close errors without changing the connection', async () => {
    const { realm, calls } = harness();
    await vm.runInContext(
      "io.pipe.connect({requestId:'connect',endpoint:{kind:'local',name:'fixture'}}).then(x => globalThis.connection=x)",
      realm,
    );
    const error = await vm.runInContext(
      'connection.shutdownWrite({finalOffset:0}).catch(e => ({local:e instanceof Error,code:e.code,capability:e.detail.capability,hasTime:!!e.response.serverTime}))',
      realm,
    );
    expect(error).toEqual({
      local: true,
      code: 'CAPABILITY_UNAVAILABLE',
      capability: 'io.pipe.half-close',
      hasTime: true,
    });
    expect(calls.map((call) => call.method)).toEqual(['connect']);
  });

  it('forwards a one-way endpoint with its declared direction', async () => {
    const { context, calls } = harness('windows-pipe');
    const endpoint = {
      kind: 'fifo',
      path: PIPES + 'one-way',
      direction: 'write',
    };
    const opened = await context.dispatch(
      'pipeListen',
      { requestId: 'one-way-listen', endpoint, listenerId: 'ls.one-way' },
      new AbortController().signal,
    );
    expect(opened.ok).toBe(true);
    expect(calls.map((call) => call.method)).toEqual(['listen']);
    expect(calls[0]?.input['endpoint']).toEqual(endpoint);
  });

  it('refuses an explicit endpoint kind this host does not provide', async () => {
    const { context, calls } = harness('windows-pipe');
    const host = { kind: 'windows-pipe', path: PIPES + 'explicit' };
    const foreign = { kind: 'unix-socket', path: '/tmp/foreign.sock' };
    const refused = await context.dispatch(
      'pipeListen',
      {
        requestId: 'explicit-foreign',
        endpoint: foreign,
        listenerId: 'ls.foreign',
      },
      new AbortController().signal,
    );
    expect(refused).toMatchObject({
      ok: false,
      error: {
        code: 'ENDPOINT_UNSUPPORTED',
        phase: 'admission',
        message: expect.stringContaining('unix-socket'),
      },
    });
    // The host kind is forwarded byte-identical.
    const accepted = await context.dispatch(
      'pipeListen',
      { requestId: 'explicit-host', endpoint: host, listenerId: 'ls.host' },
      new AbortController().signal,
    );
    expect(accepted.ok).toBe(true);
    expect(calls.map((call) => call.method)).toEqual(['listen']);
    expect(calls[0]?.input['endpoint']).toEqual(host);
  });

  it('mirrors the rule on a host whose explicit kind is a socket', async () => {
    const { context, calls } = harness('unix-socket');
    const refused = await context.dispatch(
      'pipeConnect',
      {
        requestId: 'socket-host-pipe',
        endpoint: { kind: 'windows-pipe', path: PIPES + 'foreign' },
      },
      new AbortController().signal,
    );
    expect(refused).toMatchObject({
      ok: false,
      error: { code: 'ENDPOINT_UNSUPPORTED' },
    });
    expect(calls).toEqual([]);
  });

  it('rejects malformed data and negative deadlines before touching transport', async () => {
    const { context, calls } = harness();
    await context.dispatch(
      'pipeConnect',
      { requestId: 'connect', endpoint: { kind: 'local', name: 'fixture' } },
      new AbortController().signal,
    );
    for (const data of ['AQ=', '%%%%', 'AB==']) {
      const result = await context.dispatch(
        'pipeWrite',
        { endpointId: 'ep.connection', writeId: 'w', offset: 0, data },
        new AbortController().signal,
      );
      expect(result).toMatchObject({
        ok: false,
        error: { code: 'ARGUMENT_INVALID' },
      });
    }
    expect(
      await context.dispatch(
        'pipeReadLive',
        { endpointId: 'ep.connection', maxBytes: 8, deadlineMs: -1 },
        new AbortController().signal,
      ),
    ).toMatchObject({ ok: false, error: { code: 'ARGUMENT_INVALID' } });
    expect(calls.map((call) => call.method)).toEqual(['connect']);
  });
});
