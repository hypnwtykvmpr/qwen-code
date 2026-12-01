/**
 * FG-7B: a live terminal accepts one asynchronous interrupt request. The answer
 * reports whether the request reached the input lane; the terminal snapshot's
 * interrupt leaf stays the authoritative observation, so the tool result never
 * claims the byte was written.
 */
import { expect, it } from 'vitest';

import {
  harness,
  managedHandle,
  requestId,
  waitUntil,
} from './operations.broker.harness.js';

type InterruptOutcome = {
  readonly ok: boolean;
  readonly value?: {
    readonly requested: boolean;
    readonly interrupt: string;
  };
  readonly error?: {
    readonly code: string;
    readonly capability?: string;
    readonly message?: string;
  };
};

type InterruptSurface = {
  interrupt?: (input: {
    session: string;
    operation: string;
  }) => Promise<InterruptOutcome>;
};

function surfaceOf(broker: unknown): InterruptSurface['interrupt'] {
  const surface = broker as InterruptSurface;
  if (surface.interrupt === undefined)
    throw new Error('the broker exposes no terminal interrupt surface');
  return surface.interrupt.bind(broker);
}

async function terminalOperation() {
  const { broker, backend, output } = await harness();
  backend.caps = { ...backend.caps, terminalProtocol: 1 };
  const run = await broker.run({
    session: managedHandle,
    requestId,
    spec: { kind: 'spawn', program: process.execPath, mode: 'terminal' },
    waitMs: 50,
  });
  if (!run.ok) throw run.error;
  await waitUntil(() => backend.terminalInput !== null);
  return {
    broker,
    backend,
    output,
    operation: run.value.operation.operationId,
  };
}

it('requests one interrupt for a live terminal without claiming it was written', async () => {
  const { broker, backend, output, operation } = await terminalOperation();
  try {
    const interrupt = surfaceOf(broker);
    const result = await interrupt!({ session: managedHandle, operation });
    expect(result).toMatchObject({
      ok: true,
      value: { requested: true, interrupt: 'pending' },
    });
    expect(backend.interruptRequests).toBe(1);
  } finally {
    await broker.dispose();
    await output.close();
  }
});

it('refuses an interrupt for a byte operation as a terminal capability', async () => {
  const { broker, output } = await harness();
  try {
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: { kind: 'spawn', program: process.execPath, mode: 'bytes' },
      waitMs: 50,
    });
    if (!run.ok) throw run.error;
    const interrupt = surfaceOf(broker);
    const result = await interrupt!({
      session: managedHandle,
      operation: run.value.operation.operationId,
    });
    expect(result.ok).toBe(false);
    expect(result.error).toMatchObject({
      code: 'CAPABILITY_UNAVAILABLE',
      capability: 'io.terminal',
    });
  } finally {
    await broker.dispose();
    await output.close();
  }
});

it('refuses when the retained backend has no interrupt lane', async () => {
  const { broker, backend, output, operation } = await terminalOperation();
  try {
    // A worker without the interrupt lane leaves the method absent; the class
    // prototype still owns one, so shadow it with an explicit undefined.
    Object.defineProperty(backend, 'interruptTerminal', {
      value: undefined,
      configurable: true,
    });
    const interrupt = surfaceOf(broker);
    const result = await interrupt!({ session: managedHandle, operation });
    expect(result.ok).toBe(false);
    expect(result.error).toMatchObject({
      code: 'CAPABILITY_UNAVAILABLE',
      capability: 'io.terminal',
    });
  } finally {
    await broker.dispose();
    await output.close();
  }
});

it('keeps ownership checks ahead of the interrupt request', async () => {
  const { broker, backend, output, operation } = await terminalOperation();
  try {
    const interrupt = surfaceOf(broker);
    const unknown = await interrupt!({
      session: managedHandle,
      operation: 'op.missing',
    });
    expect(unknown.ok).toBe(false);
    expect(unknown.error).toMatchObject({ code: 'OPERATION_UNKNOWN' });
    expect(backend.interruptRequests).toBe(0);
    expect(operation.length).toBeGreaterThan(0);
  } finally {
    await broker.dispose();
    await output.close();
  }
});
