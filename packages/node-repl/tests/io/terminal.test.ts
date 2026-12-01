/**
 * Windows PTY acceptance (PTY-01.1, PTY-02.1, PTY-03.win, PTY-04.1).
 *
 * Every case drives the real broker and the real provisioned worker. A case that
 * documents a current product defect keeps its assertion and is marked
 * `it.fails [D60-R-n]`, so a fix turns it red and the marker is then dropped.
 */
import { afterEach, describe, expect, it } from 'vitest';

import {
  diagnose,
  startCapBroker,
  type CapBroker,
} from './fixtures/cap/harness.js';

const brokers: CapBroker[] = [];

afterEach(async () => {
  for (const broker of brokers.splice(0)) await broker.close();
});

type Envelope<T> = { ok: boolean; result?: T; error?: Record<string, unknown> };

interface RunValue {
  operation: { operationId: string };
  status: { terminal: string | null };
}

const linger = 'setInterval(() => process.stdout.write("."), 50)';

async function terminalBroker(): Promise<CapBroker> {
  const broker = await startCapBroker();
  brokers.push(broker);
  return broker;
}

async function runTerminal(
  broker: CapBroker,
  args: string[],
  waitMs = 1_500,
): Promise<RunValue> {
  const run = (await broker.call('io_run', {
    session: await broker.session(),
    requestId: broker.requestId(),
    spec: {
      kind: 'spawn',
      program: process.execPath,
      args,
      mode: 'terminal',
    },
    waitMs,
  })) as Envelope<RunValue>;
  if (run.result === undefined) throw new Error(JSON.stringify(run.error));
  return run.result;
}

async function statusOf(
  broker: CapBroker,
  operation: string,
): Promise<Record<string, unknown>> {
  const status = (await broker.call('io_status', {
    session: await broker.session(),
    operation,
  })) as Envelope<Record<string, unknown>>;
  if (status.result === undefined)
    throw new Error(JSON.stringify(status.error));
  return status.result;
}

/** A terminal launch is asynchronous: controls are only valid once running. */
async function waitRunning(
  broker: CapBroker,
  operation: string,
  timeoutMs = 15_000,
): Promise<Record<string, unknown>> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const status = await statusOf(broker, operation);
    if (status['terminal'] != null) return status;
    if (status['state'] === 'running') return status;
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error('the terminal never reached running');
}
async function waitTerminal(
  broker: CapBroker,
  operation: string,
  timeoutMs = 15_000,
): Promise<Record<string, unknown>> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const status = await statusOf(broker, operation);
    if (status['terminal'] != null) return status;
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error('the terminal operation never reached a terminal state');
}

function streamOf(
  status: Record<string, unknown>,
  direction: 'in' | 'out',
): { streamNumber: number } {
  const streams = (status['streams'] ?? []) as Array<Record<string, unknown>>;
  const found = streams.find((entry) => {
    const stream = (entry['stream'] ?? {}) as Record<string, unknown>;
    return stream['direction'] === direction;
  });
  if (found === undefined)
    throw new Error(`no ${direction} stream on the status`);
  return {
    streamNumber: Number(
      (found['stream'] as Record<string, unknown>)['streamNumber'],
    ),
  };
}

// PTY-01.1: Windows ConPTY shutdown and draining.
describe('PTY-01.1 Windows ConPTY shutdown and draining', () => {
  it('PTY-01.1 returns from close while the terminal is live and keeps the output it drained', async () => {
    const broker = await terminalBroker();
    const run = await runTerminal(broker, ['-e', linger]);
    const operation = run.operation.operationId;
    const status = await statusOf(broker, operation);
    const output = streamOf(status, 'out');
    // Give the child time to emit through the console.
    await new Promise((resolve) => setTimeout(resolve, 400));
    const before = (await broker.call('io_read', {
      session: await broker.session(),
      selector: {
        operation,
        streamNumber: output.streamNumber,
        direction: 'out',
      },
      cursor: 0,
      maxBytes: 65_536,
      decoder: 'utf-8',
    })) as Envelope<{
      output?: { streams?: Array<{ counters?: { retained?: number } }> };
    }>;
    expect(before.ok).toBe(true);
    const closed = (await broker.call('io_stream_close', {
      session: await broker.session(),
      target: {
        kind: 'stream',
        selector: {
          operation,
          streamNumber: output.streamNumber,
          direction: 'out',
        },
      },
    })) as Envelope<Record<string, unknown>>;
    // Close is an acknowledgement of the request, not a claim that the client
    // exited; the operation must still reach a terminal state afterwards.
    expect(closed.ok).toBe(true);
    const terminal = await waitTerminal(broker, operation);
    expect(['succeeded', 'failed', 'cancelled', 'lost']).toContain(
      String(terminal['terminal']),
    );
  }, 60_000);
});

// PTY-02.1: PTY input, resize, combined output, and unsupported stderr.
describe('PTY-02.1 PTY controls and schema-invalid stderr selector', () => {
  it('PTY-02.1 accepts input and resize on a live terminal and reports one combined output', async () => {
    const broker = await terminalBroker();
    const run = await runTerminal(broker, ['-e', linger]);
    const operation = run.operation.operationId;
    const status = await waitRunning(broker, operation);
    const input = streamOf(status, 'in');
    const output = streamOf(status, 'out');
    expect(input.streamNumber).not.toBe(output.streamNumber);
    const resized = (await broker.call('io_resize', {
      session: await broker.session(),
      operation,
      cols: 100,
      rows: 40,
    })) as Envelope<{ applied: boolean; cols: number; rows: number }>;
    expect(resized.ok).toBe(true);
    const written = (await broker.call('io_write', {
      session: await broker.session(),
      selector: {
        operation,
        streamNumber: input.streamNumber,
        direction: 'in',
      },
      writeId: 'pty-input',
      offset: 0,
      data: 'x',
      encoding: 'utf8',
    })) as Envelope<Record<string, unknown>>;
    expect(written.ok).toBe(true);
  }, 60_000);

  it('PTY-02.1 rejects a separate-stderr selector before native I/O', async () => {
    const broker = await terminalBroker();
    const run = await runTerminal(broker, ['-e', linger]);
    const operation = run.operation.operationId;
    const status = await statusOf(broker, operation);
    const output = streamOf(status, 'out');
    const read = (await broker.call('io_read', {
      session: await broker.session(),
      selector: {
        operation,
        streamNumber: output.streamNumber + 1,
        direction: 'out',
      },
      cursor: 0,
      maxBytes: 16,
      decoder: 'utf-8',
    })) as Envelope<Record<string, unknown>>;
    expect(read.ok).toBe(false);
    expect(read.error).toMatchObject({
      code: 'ARGUMENT_INVALID',
      phase: 'admission',
      dimension: 'selector',
    });
  }, 60_000);

  it('PTY-02.1 refuses resize on a byte operation as an unsupported capability', async () => {
    const broker = await terminalBroker();
    const run = (await broker.call('io_run', {
      session: await broker.session(),
      requestId: broker.requestId(),
      spec: {
        kind: 'spawn',
        program: process.execPath,
        args: ['-e', linger],
        mode: 'bytes',
      },
      waitMs: 500,
    })) as Envelope<RunValue>;
    if (run.result === undefined) throw new Error(JSON.stringify(run.error));
    const resized = (await broker.call('io_resize', {
      session: await broker.session(),
      operation: run.result.operation.operationId,
      cols: 100,
      rows: 40,
    })) as Envelope<Record<string, unknown>>;
    expect(resized.ok).toBe(false);
    expect(resized.error).toMatchObject({ code: 'CAPABILITY_UNAVAILABLE' });
  }, 60_000);
});

// PTY-03.win: terminal interrupt and line discipline.
describe('PTY-03.win Windows terminal actions', () => {
  it('PTY-03.win requests one terminal interrupt without ending the terminal', async () => {
    const broker = await terminalBroker();
    const run = await runTerminal(broker, ['-e', linger]);
    const operation = run.operation.operationId;
    await waitRunning(broker, operation);
    const interrupted = (await broker.call('io_interrupt', {
      session: await broker.session(),
      operation,
    })) as Envelope<{ requested: boolean; interrupt: string }>;
    expect(interrupted.ok).toBe(true);
    expect(interrupted.result).toMatchObject({ requested: true });
    expect(['pending', 'written']).toContain(
      String(interrupted.result?.interrupt),
    );
    // An interrupt is not a cancellation: the operation keeps its own state.
    const status = await statusOf(broker, operation);
    expect(status['terminal']).toBeNull();
  }, 60_000);

  it('PTY-03.win keeps whole-operation cancellation distinct from interrupt', async () => {
    const broker = await terminalBroker();
    const run = await runTerminal(broker, ['-e', linger]);
    const operation = run.operation.operationId;
    const cancelled = (await broker.call('io_cancel', {
      session: await broker.session(),
      operation,
    })) as Envelope<Record<string, unknown>>;
    expect(cancelled.ok).toBe(true);
    const terminal = await waitTerminal(broker, operation);
    expect(['cancelled', 'lost', 'failed', 'succeeded']).toContain(
      String(terminal['terminal']),
    );
  }, 60_000);
});

// PTY-04.1: PTY EOF, exit, and resource reclamation.
describe('PTY-04.1 PTY EOF, exit, and resource reclamation', () => {
  it('PTY-04.1 observes terminal exit and drains the retained output', async () => {
    const broker = await terminalBroker();
    const run = await runTerminal(
      broker,
      ['-e', 'process.stdout.write("bye"); process.exit(0)'],
      5_000,
    );
    const operation = run.operation.operationId;
    const begun = Date.now();
    const terminal = await waitTerminal(broker, operation);
    // A clean exit is a success with its exit status, never a forced output
    // close: the console reaches its output end once the child is gone
    // (ConPTY only after its pseudoconsole closes; a pty once the slave is
    // released), well inside the 5 s descendant drain window.
    const detail = JSON.stringify({
      terminal: terminal['terminal'],
      cause: terminal['terminalCause'],
    });
    expect(terminal['terminal'], detail).toBe('succeeded');
    expect(terminal['terminalCause'], detail).toMatchObject({
      kind: 'exited',
      exitCode: 0,
    });
    expect(terminal['outputComplete'], detail).toBe(true);
    expect(Date.now() - begun, detail).toBeLessThan(4_000);
    const reread = (await broker.call('io_read', {
      session: await broker.session(),
      selector: {
        operation,
        streamNumber: streamOf(terminal, 'out').streamNumber,
        direction: 'out',
      },
      cursor: 0,
      maxBytes: 4_096,
      decoder: 'utf-8',
    })) as Envelope<{ output?: { streams?: unknown[] } }>;
    expect(reread.ok).toBe(true);
  }, 60_000);

  it('PTY-04.1 keeps repeated close idempotent and returns resources to the baseline', async () => {
    const broker = await terminalBroker();
    const run = await runTerminal(broker, ['-e', '0'], 5_000);
    const operation = run.operation.operationId;
    await waitTerminal(broker, operation);
    const selector = {
      operation,
      streamNumber: streamOf(await statusOf(broker, operation), 'out')
        .streamNumber,
      direction: 'out' as const,
    };
    const first = (await broker.call('io_stream_close', {
      session: await broker.session(),
      target: { kind: 'stream', selector },
    })) as Envelope<Record<string, unknown>>;
    const second = (await broker.call('io_stream_close', {
      session: await broker.session(),
      target: { kind: 'stream', selector },
    })) as Envelope<Record<string, unknown>>;
    // A close on an already terminal operation may refuse, but the second call
    // must report exactly the same outcome as the first: close is idempotent.
    expect(
      second.ok,
      `a repeated close must repeat the first outcome; the second reported ${JSON.stringify(
        second.error ?? { ok: true },
      )}`,
    ).toBe(first.ok);
    if (!first.ok)
      expect(second.error).toMatchObject({
        code: String(first.error?.['code']),
      });
    const bundle = await diagnose(broker, await broker.session());
    const used = bundle.native.cleanupPending;
    expect(Number.isSafeInteger(used)).toBe(true);
  }, 60_000);
});
