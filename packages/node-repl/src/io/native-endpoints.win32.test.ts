import { randomBytes } from 'node:crypto';
import { expect, it } from 'vitest';
import { createNativeExecution } from './native-execution.js';

const nativeRoot = process.env['NATIVE_IO_DEVELOPMENT_ROOT'];
if (nativeRoot === undefined) {
  throw new Error(
    'NATIVE_IO_DEVELOPMENT_ROOT is required; the win32 vitest globalSetup must provision it.',
  );
}
it('allocates real endpoint identities and retires their shared native owner', async () => {
  const runtime = createNativeExecution({ root: nativeRoot!, maxWorkers: 1 });
  expect(runtime.backend).not.toBeNull();
  const backend = runtime.backend!;
  const identity = backend.endpointIdentity;
  const owner = {
    hostId: 'fixture',
    brokerInstance: randomBytes(16).toString('hex'),
    sessionId: randomBytes(16).toString('hex'),
    generation: 1,
  };
  const deadline = () => identity.clock().nowMs() + 10_000;
  const input = {
    owner,
    endpointId: 'endpoint-one',
    requestId: 'endpoint-request-one',
    directions: ['out' as const],
    signal: new AbortController().signal,
    deadlineNativeMs: deadline(),
  };
  const other = {
    ...input,
    endpointId: 'endpoint-two',
    requestId: 'endpoint-request-two',
    directions: ['out' as const, 'in' as const],
  };
  try {
    const first = await identity.open(input);
    expect(await identity.open(input)).toEqual(first);
    const second = await identity.open(other);
    expect(second.workerIncarnation).toBe(first.workerIncarnation);
    expect(second.streamNumber).toBeGreaterThan(first.streamNumber);
    expect(backend.diagnostics().activeWorkers).toBe(1);
    await expect(
      identity.open({ ...input, requestId: 'conflicting-request' }),
    ).rejects.toMatchObject({ code: 'REQUEST_CONFLICT' });
    expect(
      await identity.release({ ...input, deadlineNativeMs: deadline() }),
    ).toBe(true);
    expect(backend.diagnostics().activeWorkers).toBe(1);
    expect(
      await identity.release({ ...other, deadlineNativeMs: deadline() }),
    ).toBe(true);
    expect(backend.diagnostics().activeWorkers).toBe(0);
  } finally {
    expect(await backend.dispose()).toMatchObject({
      complete: true,
      pending: [],
      pendingEndpoints: [],
    });
  }
}, 25_000);
