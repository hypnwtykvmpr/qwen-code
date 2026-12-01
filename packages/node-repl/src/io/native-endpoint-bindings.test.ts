import { expect, it, vi } from 'vitest';
import {
  NativeEndpointBindings,
  type EndpointControl,
} from './native-endpoint-bindings.js';
import type { EndpointIdentityBackend } from './endpoint-contract.js';

const owner = {
  hostId: 'fixture',
  brokerInstance: 'fixture',
  sessionId: 'fixture',
  generation: 1,
};
function fixture(
  transform: (open: Record<string, unknown>) => void = () => undefined,
) {
  let next = 1;
  const state: { bindings: NativeEndpointBindings | null } = { bindings: null };
  const request = vi.fn<EndpointControl['request']>(async (payload) => {
    if (payload['kind'] === 'endpoint-release')
      return { ...payload, released: true };
    const streamNumber = next++;
    const streams: Record<string, number> = {};
    for (const direction of payload['directions'] as string[]) {
      const open: Record<string, unknown> = {
        ...payload,
        operationId: null,
        direction,
        streamNumber,
        workerIncarnation: 'worker-fixture',
        owner,
        media: 'bytes',
        halfClose: 'unsupported',
        finalOffset: null,
        kindName: direction === 'in' ? 'endpoint-sink' : 'endpoint-source',
      };
      transform(open);
      const error = state.bindings!.onOpen(open);
      if (error !== null) throw error;
      streams[direction] = streamNumber;
    }
    return { ...payload, accepted: true, streams };
  });
  const control: EndpointControl = {
    owner,
    now: () => 10,
    start: async () => undefined,
    incarnation: () => 'worker-fixture',
    request,
    numberInUse: () => false,
  };
  state.bindings = new NativeEndpointBindings(control);
  const bindings = state.bindings;
  const input: Parameters<EndpointIdentityBackend['open']>[0] = {
    owner,
    requestId: 'request-one',
    endpointId: 'endpoint-one',
    directions: ['out', 'in'],
    signal: new AbortController().signal,
    deadlineNativeMs: 100,
  };
  return { bindings, input, request, control };
}

it('I45 granular identity diagnostics preserve pending startup and reject unknown or wrong scope without effects', async () => {
  const { bindings, input, request, control } = fixture();
  const query = { endpointId: input.endpointId, scope: 'identity' as const };
  expect(bindings.diagnosticNativeEndpoint(query)).toEqual({
    available: false,
    reason: 'proof-unavailable',
  });
  let finish!: () => void;
  const start = vi.fn(
    () =>
      new Promise<void>((resolve) => {
        finish = resolve;
      }),
  );
  control.start = start;
  const opening = bindings.open(input);
  const originalNow = control.now;
  control.now = () => {
    throw new Error('diagnostics must not read the clock');
  };
  expect(bindings.diagnosticNativeEndpoint(query)).toEqual({
    available: true,
    value: { proved: false },
  });
  expect(
    bindings.diagnosticNativeEndpoint({ ...query, scope: 'whole' }),
  ).toEqual({ available: false, reason: 'proof-unavailable' });
  expect(start).toHaveBeenCalledTimes(1);
  expect(request).not.toHaveBeenCalled();
  control.now = originalNow;
  finish();
  await opening;
  await bindings.release(input);
});

it('I45 granular identity diagnostics retain exact last-binding release independently of outer retirement', async () => {
  const { bindings, input, request, control } = fixture();
  await bindings.open(input);
  const query = { endpointId: input.endpointId, scope: 'identity' as const };
  request.mockRejectedValueOnce(
    new Error('release acknowledgement unavailable'),
  );
  expect(await bindings.release(input)).toBe(false);
  expect(bindings.diagnosticNativeEndpoint(query)).toEqual({
    available: true,
    value: { proved: false },
  });
  expect(await bindings.release(input)).toBe(true);
  expect(bindings.size).toBe(0);
  const calls = request.mock.calls.length;
  control.now = () => {
    throw new Error('diagnostics must not read the clock');
  };
  // The adapter may still be waiting for final outer-worker retirement here.
  // No retired() notification has been delivered to this binding owner.
  expect(bindings.diagnosticNativeEndpoint(query)).toEqual({
    available: true,
    value: { proved: true },
  });
  bindings.retired();
  expect(bindings.diagnosticNativeEndpoint(query)).toEqual({
    available: true,
    value: { proved: true },
  });
  expect(
    bindings.diagnosticNativeEndpoint({ ...query, endpointId: 'never-owned' }),
  ).toEqual({ available: false, reason: 'proof-unavailable' });
  expect(request).toHaveBeenCalledTimes(calls);
});

it('I45 granular identity diagnostics bound released proof and invalidate it for a new live allocation', async () => {
  const { bindings, input } = fixture();
  for (let index = 0; index < 257; index += 1) {
    const next = {
      ...input,
      endpointId: `bounded-${index}`,
      requestId: `bounded-${index}`,
    };
    await bindings.open(next);
    await bindings.release(next);
  }
  expect(
    bindings.diagnosticNativeEndpoint({
      endpointId: 'bounded-0',
      scope: 'identity',
    }),
  ).toEqual({ available: false, reason: 'proof-unavailable' });
  expect(
    bindings.diagnosticNativeEndpoint({
      endpointId: 'bounded-256',
      scope: 'identity',
    }),
  ).toEqual({ available: true, value: { proved: true } });
  const next = {
    ...input,
    endpointId: 'bounded-256',
    requestId: 'fresh-allocation',
  };
  await bindings.open(next);
  expect(
    bindings.diagnosticNativeEndpoint({
      endpointId: next.endpointId,
      scope: 'identity',
    }),
  ).toEqual({ available: true, value: { proved: false } });
  bindings.retired();
  expect(
    bindings.diagnosticNativeEndpoint({
      endpointId: next.endpointId,
      scope: 'identity',
    }),
  ).toEqual({ available: true, value: { proved: true } });
});

it('publishes one duplex identity only after OPEN agreement and never reallocates an identical retry', async () => {
  const { bindings, input, request } = fixture();
  const first = await bindings.open(input);
  expect(first).toEqual({
    streamNumber: 1,
    workerIncarnation: 'worker-fixture',
  });
  expect(await bindings.open({ ...input, directions: ['in', 'out'] })).toEqual(
    first,
  );
  expect(request).toHaveBeenCalledTimes(1);
  await expect(
    bindings.open({ ...input, requestId: 'different' }),
  ).rejects.toMatchObject({ code: 'REQUEST_CONFLICT' });
  await expect(
    bindings.open({ ...input, endpointId: 'another' }),
  ).rejects.toMatchObject({ code: 'REQUEST_CONFLICT' });
  expect(await bindings.release(input)).toBe(true);
  expect(await bindings.release(input)).toBe(true);
  expect(bindings.size).toBe(0);
});

it.each([
  ['owner', { ...owner, generation: 2 }],
  ['workerIncarnation', 'another-worker'],
  ['operationId', 'invented-operation'],
  ['halfClose', 'supported'],
  ['streamNumber', Number.MAX_SAFE_INTEGER + 1],
])(
  'rejects a contradictory OPEN %s before returning a stream',
  async (field, value) => {
    const { bindings, input } = fixture((open) => {
      open[field as string] = value;
    });
    await expect(bindings.open(input)).rejects.toMatchObject({
      code: 'PROTOCOL_VIOLATION',
    });
    expect(bindings.size).toBe(1);
    expect(await bindings.release(input)).toBe(true);
  },
);

it('retains an open while startup is pending and cannot release ahead of a later allocation', async () => {
  const { bindings, input, control, request } = fixture();
  let finish!: () => void;
  control.start = () =>
    new Promise<void>((resolve) => {
      finish = resolve;
    });
  const opening = bindings.open(input);
  expect(await bindings.release(input)).toBe(false);
  expect(request).not.toHaveBeenCalled();
  finish();
  await opening;
  expect(await bindings.release(input)).toBe(true);
});

it('rejects an acknowledgement without OPEN and retains it for cleanup', async () => {
  const { bindings, input, request } = fixture();
  request.mockImplementationOnce(async (payload) => ({
    ...payload,
    accepted: true,
    streams: { out: 1, in: 1 },
  }));
  await expect(bindings.open(input)).rejects.toMatchObject({
    code: 'PROTOCOL_VIOLATION',
  });
  expect(bindings.size).toBe(1);
  expect(await bindings.release(input)).toBe(true);
});

it('rejects a stream number already reserved for process bytes', async () => {
  const { bindings, input, control } = fixture();
  control.numberInUse = () => true;
  await expect(bindings.open(input)).rejects.toMatchObject({
    code: 'PROTOCOL_VIOLATION',
  });
});
