/**
 * FG-7 A: a terminal operation has exactly one input lane and one combined
 * output lane and no separate stderr. A selector that addresses a lane outside
 * that pair is invalid input, refused at admission before any native I/O.
 */
import { expect, it } from 'vitest';

import {
  harness,
  managedHandle,
  requestId,
  statusOf,
  waitUntil,
} from './operations.broker.harness.js';

async function terminalOperation() {
  const { broker, backend, output } = await harness();
  backend.caps = { ...backend.caps, terminalProtocol: 1 };
  backend.closeTerminal = async () => ({
    closed: false,
    closedDirections: [],
    disposition: 'drained',
    discarded: [],
    pendingCleanup: [],
  });
  const run = await broker.run({
    session: managedHandle,
    requestId,
    spec: { kind: 'spawn', program: process.execPath, mode: 'terminal' },
    waitMs: 50,
  });
  if (!run.ok) throw run.error;
  await waitUntil(() => backend.terminalInput !== null);
  const operation = run.value.operation.operationId;
  const streams = backend.terminalInput!.streams;
  return { broker, backend, output, operation, streams };
}

it('rejects a separate-stderr read selector before native I/O', async () => {
  const { broker, output, operation, streams } = await terminalOperation();
  try {
    const read = await broker.read({
      session: managedHandle,
      selector: {
        operation,
        streamNumber: streams.output.streamNumber + 1,
        direction: 'out',
      },
      cursor: 0,
      maxBytes: 16,
      decoder: 'utf-8',
    });
    expect(read.ok).toBe(false);
    if (!read.ok)
      expect(read.error).toMatchObject({
        code: 'ARGUMENT_INVALID',
        phase: 'admission',
        dimension: 'selector',
      });
  } finally {
    await broker.dispose();
    await output.close();
  }
});

it('rejects a foreign input lane on write and close before native I/O', async () => {
  const { broker, output, operation, streams } = await terminalOperation();
  try {
    const before = statusOf(broker, operation).streams.length;
    const foreignLane =
      Math.max(streams.input.streamNumber, streams.output.streamNumber) + 1;
    const foreign = {
      operation,
      streamNumber: foreignLane,
      direction: 'in' as const,
    };
    const written = await broker.write({
      session: managedHandle,
      selector: foreign,
      writeId: 'wrong-lane',
      offset: 0,
      bytes: new Uint8Array([1]),
    });
    expect(written.ok).toBe(false);
    if (!written.ok)
      expect(written.error).toMatchObject({
        code: 'ARGUMENT_INVALID',
        phase: 'admission',
        dimension: 'selector',
      });
    const closed = await broker.closeStdin({
      session: managedHandle,
      selector: foreign,
      finalOffset: 0,
    });
    expect(closed.ok).toBe(false);
    if (!closed.ok)
      expect(closed.error).toMatchObject({
        code: 'ARGUMENT_INVALID',
        phase: 'admission',
        dimension: 'selector',
      });
    // Neither refusal bound, fenced or wrote a stream.
    expect(statusOf(broker, operation).streams).toHaveLength(before);
  } finally {
    await broker.dispose();
    await output.close();
  }
});

it('rejects a foreign close lane and leaves the real pair addressable', async () => {
  const { broker, output, operation, streams } = await terminalOperation();
  try {
    const before = statusOf(broker, operation).streams.length;
    const foreign = await broker.closeTerminal({
      session: managedHandle,
      selector: {
        operation,
        streamNumber:
          Math.max(streams.input.streamNumber, streams.output.streamNumber) + 1,
        direction: 'out',
      },
    });
    expect(foreign.ok).toBe(false);
    if (!foreign.ok)
      expect(foreign.error).toMatchObject({
        code: 'ARGUMENT_INVALID',
        phase: 'admission',
        dimension: 'selector',
      });
    // The real combined output lane is not a selector error and closes nothing
    // on its own, so the pair stays addressable.
    expect(statusOf(broker, operation).streams).toHaveLength(before);
    const real = await broker.closeTerminal({
      session: managedHandle,
      selector: {
        operation,
        streamNumber: streams.output.streamNumber,
        direction: 'out',
      },
    });
    if (!real.ok) expect(real.error.code).not.toBe('ARGUMENT_INVALID');
  } finally {
    await broker.dispose();
    await output.close();
  }
});
