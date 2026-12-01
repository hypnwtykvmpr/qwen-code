import { randomUUID } from 'node:crypto';
import net from 'node:net';

import { afterEach, describe, expect, it, vi } from 'vitest';

import {
  NodeReferenceBytes,
  namesReferenceTransport,
  referencePipeNames,
  type ReferencePipeNames,
} from './node-reference-bytes.js';
import type { OperationError } from './types.js';

const servers: net.Server[] = [];
const sockets: net.Socket[] = [];

function pipeName(): string {
  return `\\\\.\\pipe\\i24-${randomUUID().replace(/-/g, '')}`;
}

interface PipeServer {
  readonly name: string;
  readonly server: net.Server;
  readonly accepted: Promise<net.Socket>;
}

async function pipeServer(): Promise<PipeServer> {
  const name = pipeName();
  const server = net.createServer();
  const accepted = new Promise<net.Socket>((resolve) => {
    server.once('connection', (socket) => {
      sockets.push(socket);
      resolve(socket);
    });
  });
  await new Promise<void>((resolve, reject) => {
    server.listen(name, resolve);
    server.once('error', reject);
  });
  servers.push(server);
  return { name, server, accepted };
}

afterEach(() => {
  for (const socket of sockets.splice(0)) {
    socket.destroy();
  }
  for (const server of servers.splice(0)) {
    server.close();
  }
});

async function waitUntil(
  predicate: () => boolean,
  timeoutMs = 30_000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) {
      throw new Error('condition was not met in time');
    }
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

interface Collected {
  calls: Array<{
    direction: 'stdout' | 'stderr';
    offset: number;
    bytes: Buffer;
  }>;
  ends: Array<{
    direction: 'stdout' | 'stderr';
    kind: 'eof' | 'forced-close';
    offset: number;
  }>;
  failures: OperationError[];
  progress: Array<{ writtenBytes: number; discardedBytes: number }>;
}

function input(
  collected: Collected,
  accept: (
    call: { offset: number; bytes: Buffer },
    index: number,
  ) => Promise<number>,
) {
  return {
    onOutput: async (
      direction: 'stdout' | 'stderr',
      batch: { offset: number; bytes: Uint8Array },
    ) => {
      const buffer = Buffer.from(batch.bytes);
      collected.calls.push({ direction, offset: batch.offset, bytes: buffer });
      const accepted = await accept(
        { offset: batch.offset, bytes: buffer },
        collected.calls.length - 1,
      );
      return { acceptedBytes: accepted, error: null };
    },
    onProducerEnd: (
      direction: 'stdout' | 'stderr',
      end:
        | { kind: 'eof'; finalOffset: number }
        | { kind: 'forced-close'; observedOffset: number },
    ) => {
      collected.ends.push({
        direction,
        kind: end.kind,
        offset: end.kind === 'eof' ? end.finalOffset : end.observedOffset,
      });
    },
    onFailure: (error: OperationError) => {
      collected.failures.push(error);
    },
    onInputProgress: (facts: {
      writtenBytes: number;
      discardedBytes: number;
    }) => {
      collected.progress.push(facts);
    },
  };
}

function names(
  stdout: string,
  stderr: string,
  stdin: string | null = null,
): ReferencePipeNames {
  return referencePipeNames(
    { transport: 'named-pipe', stdout, stderr, stdin },
    stdin !== null,
  );
}

describe('reference pipe names', () => {
  it('accepts an omitted stdin when none was reserved', () => {
    const stdout = pipeName();
    const stderr = pipeName();
    expect(
      referencePipeNames({ transport: 'named-pipe', stdout, stderr }, false),
    ).toEqual({ transport: 'named-pipe', stdin: null, stdout, stderr });
    expect(() =>
      referencePipeNames({ transport: 'named-pipe', stdout, stderr }, true),
    ).toThrow();
  });

  it('rejects non-canonical names, a mismatched transport and duplicates', () => {
    const stdout = pipeName();
    const stderr = pipeName();
    for (const value of [
      { transport: 'other', stdout, stderr },
      { transport: 'named-pipe', stdout: `${stdout}\\child`, stderr },
      { transport: 'named-pipe', stdout: `${stdout}\\..\\x`, stderr },
      { transport: 'named-pipe', stdout, stderr: stdout },
    ]) {
      expect(() => referencePipeNames(value, false)).toThrow();
    }
  });
});

describe('node reference bytes', () => {
  it('reuses one bounded buffer and resends a partially accepted suffix', async () => {
    const collected: Collected = {
      calls: [],
      ends: [],
      failures: [],
      progress: [],
    };
    const out = await pipeServer();
    const err = await pipeServer();
    const bytes = new NodeReferenceBytes(
      input(collected, async (call, index) => {
        if (index === 0 && call.bytes.length >= 4) {
          return 3;
        }
        if (index === 1) {
          // The suffix must be the unaccepted tail of the first batch.
          expect(call.offset).toBe(3);
          expect(call.bytes.equals(collected.calls[0]!.bytes.subarray(3))).toBe(
            true,
          );
          return call.bytes.length;
        }
        return call.bytes.length;
      }),
      4,
      () => Date.now(),
    );
    await bytes.connect(
      names(out.name, err.name),
      new AbortController().signal,
      Date.now() + 30_000,
    );
    const stdout = await out.accepted;
    await err.accepted;
    stdout.write(Buffer.from('abcdefgh'));
    await waitUntil(
      () =>
        collected.calls.reduce((sum, call) => sum + call.bytes.length, 0) >= 8,
      3_000,
    );
    expect(collected.calls[0]).toMatchObject({
      direction: 'stdout',
      offset: 0,
    });
    expect(collected.calls[1]).toMatchObject({
      direction: 'stdout',
      offset: 3,
    });
    for (const call of collected.calls) {
      expect(call.bytes.length).toBeLessThanOrEqual(4);
    }
    stdout.end();
    await waitUntil(
      () => collected.ends.some((end) => end.direction === 'stdout'),
      2_000,
    );
    const stdoutEnd = collected.ends.find((end) => end.direction === 'stdout')!;
    expect(stdoutEnd).toMatchObject({ kind: 'eof', offset: 8 });
    expect(await bytes.release(Date.now() + 30_000)).toBe(true);
    expect(collected.failures).toEqual([]);
  });

  it('holds output EOF until the borrowed callback settles', async () => {
    const collected: Collected = {
      calls: [],
      ends: [],
      failures: [],
      progress: [],
    };
    const out = await pipeServer();
    const err = await pipeServer();
    let releaseFirst: () => void = () => undefined;
    const first = new Promise<void>((resolve) => {
      releaseFirst = resolve;
    });
    const bytes = new NodeReferenceBytes(
      input(collected, async (_call, index) => {
        if (index === 0) {
          await first;
        }
        return _call.bytes.length;
      }),
      8,
      () => Date.now(),
    );
    await bytes.connect(
      names(out.name, err.name),
      new AbortController().signal,
      Date.now() + 30_000,
    );
    const stdout = await out.accepted;
    await err.accepted;
    stdout.write(Buffer.from('data'));
    await waitUntil(() => collected.calls.length === 1, 2_000);
    stdout.end();
    await new Promise((resolve) => setTimeout(resolve, 100));
    expect(collected.ends).toEqual([]);
    releaseFirst();
    await waitUntil(() => collected.ends.length === 1, 2_000);
    expect(collected.ends[0]).toMatchObject({
      direction: 'stdout',
      kind: 'eof',
      offset: 4,
    });
    expect(await bytes.release(Date.now() + 30_000)).toBe(true);
  });

  it('reports an incomplete release while a callback is blocked, then settles once', async () => {
    const collected: Collected = {
      calls: [],
      ends: [],
      failures: [],
      progress: [],
    };
    const out = await pipeServer();
    const err = await pipeServer();
    let releaseFirst: () => void = () => undefined;
    const first = new Promise<void>((resolve) => {
      releaseFirst = resolve;
    });
    const bytes = new NodeReferenceBytes(
      input(collected, async (call, index) => {
        if (index === 0) {
          await first;
        }
        return call.bytes.length;
      }),
      8,
      () => Date.now(),
    );
    await bytes.connect(
      names(out.name, err.name),
      new AbortController().signal,
      Date.now() + 30_000,
    );
    const stdout = await out.accepted;
    await err.accepted;
    stdout.write(Buffer.from('data'));
    await waitUntil(() => collected.calls.length === 1, 2_000);
    expect(await bytes.release(Date.now() + 40)).toBe(false);
    // stderr has no callback in flight, so release may end it; stdout must not
    // report an end while its borrowed callback is still blocked.
    expect(
      collected.ends.filter((item) => item.direction === 'stdout'),
    ).toEqual([]);
    releaseFirst();
    expect(await bytes.release(Date.now() + 30_000)).toBe(true);
    await waitUntil(
      () => collected.ends.some((item) => item.direction === 'stdout'),
      2_000,
    );
    const end = collected.ends.find((item) => item.direction === 'stdout')!;
    expect(end.kind).toBe('forced-close');
    expect(end.offset).toBe(4);
  });

  it('fails a non-empty batch that makes no progress instead of looping', async () => {
    const collected: Collected = {
      calls: [],
      ends: [],
      failures: [],
      progress: [],
    };
    const out = await pipeServer();
    const err = await pipeServer();
    const bytes = new NodeReferenceBytes(
      input(collected, async () => 0),
      4,
      () => Date.now(),
    );
    await bytes.connect(
      names(out.name, err.name),
      new AbortController().signal,
      Date.now() + 30_000,
    );
    const stdout = await out.accepted;
    await err.accepted;
    stdout.write(Buffer.from('x'));
    await waitUntil(() => collected.failures.length === 1, 2_000);
    expect(collected.failures[0]).toMatchObject({ code: 'STREAM_GAP' });
    expect(collected.calls).toHaveLength(1);
    expect(await bytes.release(Date.now() + 30_000)).toBe(true);
  });

  it('writes exact prefixes, applies a local stdin fence and repeats it', async () => {
    const collected: Collected = {
      calls: [],
      ends: [],
      failures: [],
      progress: [],
    };
    const out = await pipeServer();
    const err = await pipeServer();
    const stdin = await pipeServer();
    const bytes = new NodeReferenceBytes(
      input(collected, async (call) => call.bytes.length),
      8,
      () => Date.now(),
    );
    await bytes.connect(
      names(out.name, err.name, stdin.name),
      new AbortController().signal,
      Date.now() + 30_000,
    );
    await out.accepted;
    await err.accepted;
    const peer = await stdin.accepted;
    const received: Buffer[] = [];
    peer.on('data', (chunk) => received.push(Buffer.from(chunk)));
    const written = await bytes.write(
      0,
      Buffer.from('hello'),
      Date.now() + 30_000,
    );
    expect(written).toMatchObject({
      kind: 'accepted',
      acceptedBytes: 5,
      writtenBytes: 5,
      nextOffset: 5,
    });
    await waitUntil(
      () => Buffer.concat(received).toString('utf8') === 'hello',
      2_000,
    );
    expect(await bytes.closeStdin(5, Date.now() + 30_000)).toMatchObject({
      kind: 'accepted',
      fence: 'applied',
      finalOffset: 5,
    });
    expect(await bytes.closeStdin(5, Date.now() + 30_000)).toMatchObject({
      kind: 'accepted',
      fence: 'applied',
    });
    peer.resume();
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(await bytes.release(Date.now() + 30_000)).toBe(true);
  });

  it('refuses a second stdin write while the first is unsettled', async () => {
    const collected: Collected = {
      calls: [],
      ends: [],
      failures: [],
      progress: [],
    };
    const out = await pipeServer();
    const err = await pipeServer();
    const stdin = await pipeServer();
    const bytes = new NodeReferenceBytes(
      input(collected, async (call) => call.bytes.length),
      8,
      () => Date.now(),
    );
    await bytes.connect(
      names(out.name, err.name, stdin.name),
      new AbortController().signal,
      Date.now() + 30_000,
    );
    await out.accepted;
    await err.accepted;
    const peer = await stdin.accepted;
    peer.resume();
    // The first write owns the channel until its socket callback settles, and
    // writeBusy is set before the returned promise is awaited.
    const first = bytes.write(0, Buffer.from('busy'), Date.now() + 30_000);
    const second = await bytes.write(
      4,
      Buffer.from('more'),
      Date.now() + 30_000,
    );
    expect(second).toMatchObject({
      kind: 'rejected',
      acceptedBytes: 0,
      certainty: 'uncertain',
      error: { code: 'ENDPOINT_BUSY', phase: 'write' },
    });
    expect(await first).toMatchObject({ kind: 'accepted', acceptedBytes: 4 });
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(await bytes.release(Date.now() + 30_000)).toBe(true);
  });

  it('settles a normal EOF including the stdin client socket', async () => {
    const collected: Collected = {
      calls: [],
      ends: [],
      failures: [],
      progress: [],
    };
    const out = await pipeServer();
    const err = await pipeServer();
    const stdin = await pipeServer();
    const bytes = new NodeReferenceBytes(
      input(collected, async (call) => call.bytes.length),
      8,
      () => Date.now(),
    );
    await bytes.connect(
      names(out.name, err.name, stdin.name),
      new AbortController().signal,
      Date.now() + 30_000,
    );
    const stdout = await out.accepted;
    const stderrPeer = await err.accepted;
    const stdinPeer = await stdin.accepted;
    // The child closes every end: both outputs EOF and its stdin read end goes.
    stdout.end();
    stderrPeer.end();
    stdinPeer.destroy();
    await waitUntil(() => bytes.settled, 3_000);
    expect(bytes.settled).toBe(true);
    expect(
      collected.ends
        .filter((item) => item.kind === 'eof')
        .map((item) => item.direction)
        .sort(),
    ).toEqual(['stderr', 'stdout']);
    expect(collected.failures).toEqual([]);
  });

  it('rejects unexpected data on the Node-owned stdin channel', async () => {
    const collected: Collected = {
      calls: [],
      ends: [],
      failures: [],
      progress: [],
    };
    const out = await pipeServer();
    const err = await pipeServer();
    const stdin = await pipeServer();
    const bytes = new NodeReferenceBytes(
      input(collected, async (call) => call.bytes.length),
      8,
      () => Date.now(),
    );
    await bytes.connect(
      names(out.name, err.name, stdin.name),
      new AbortController().signal,
      Date.now() + 30_000,
    );
    await out.accepted;
    await err.accepted;
    const stdinPeer = await stdin.accepted;
    const peerErrors: Array<NodeJS.ErrnoException> = [];
    stdinPeer.on('error', (error: NodeJS.ErrnoException) => {
      peerErrors.push(error);
    });
    const peerClosed = new Promise<void>((resolve) => {
      stdinPeer.once('close', resolve);
    });
    stdinPeer.resume();
    stdinPeer.write(Buffer.from('not product input'));
    await waitUntil(() => collected.failures.length === 1, 2_000);
    expect(collected.failures[0]).toMatchObject({ code: 'STREAM_GAP' });
    expect(await bytes.release(Date.now() + 30_000)).toBe(true);
    await peerClosed;
    // The Unix peer may see a reset when the adapter rejects the bad input.
    expect(peerErrors.filter((error) => error.code !== 'ECONNRESET')).toEqual(
      [],
    );
  });

  it('reports a late fence completion on a retry instead of caching the timeout', async () => {
    const collected: Collected = {
      calls: [],
      ends: [],
      failures: [],
      progress: [],
    };
    const out = await pipeServer();
    const err = await pipeServer();
    const stdin = await pipeServer();
    // A fixed clock keeps the one-millisecond budget from expiring before the
    // fence is submitted; only the completion timer can observe it.
    const now = 1_000;
    const bytes = new NodeReferenceBytes(
      input(collected, async (call) => call.bytes.length),
      8,
      () => now,
    );
    await bytes.connect(
      names(out.name, err.name, stdin.name),
      new AbortController().signal,
      now + 2_000,
    );
    await out.accepted;
    await err.accepted;
    const stdinPeer = await stdin.accepted;
    stdinPeer.resume();
    await bytes.write(0, Buffer.from('hello'), now + 1_000);

    const originalEnd = net.Socket.prototype.end;
    let complete: (() => void) | null = null;
    const spy = vi
      .spyOn(net.Socket.prototype, 'end')
      .mockImplementation(function (this: net.Socket, ...args: unknown[]) {
        const callback =
          typeof args[0] === 'function' ? (args[0] as () => void) : undefined;
        complete = () => {
          (originalEnd as unknown as (this: net.Socket) => net.Socket).call(
            this,
          );
          callback?.();
        };
        return this;
      } as never);
    try {
      const first = await bytes.closeStdin(5, now + 1);
      expect(first).toMatchObject({ kind: 'rejected', certainty: 'uncertain' });
      expect(complete).not.toBeNull();
      // The end completion arrives after the observation deadline; the callback
      // settles the retained fence synchronously.
      complete!();
      const second = await bytes.closeStdin(5, now + 1_000);
      expect(second).toMatchObject({ kind: 'accepted', fence: 'applied' });
    } finally {
      spy.mockRestore();
    }
    expect(await bytes.release(now + 2_000)).toBe(true);
  });

  it('fails a fence whose end callback reports an error and repeats the failure', async () => {
    const collected: Collected = {
      calls: [],
      ends: [],
      failures: [],
      progress: [],
    };
    const out = await pipeServer();
    const err = await pipeServer();
    const stdin = await pipeServer();
    const bytes = new NodeReferenceBytes(
      input(collected, async (call) => call.bytes.length),
      8,
      () => Date.now(),
    );
    await bytes.connect(
      names(out.name, err.name, stdin.name),
      new AbortController().signal,
      Date.now() + 30_000,
    );
    await out.accepted;
    await err.accepted;
    const stdinPeer = await stdin.accepted;
    stdinPeer.resume();
    await bytes.write(0, Buffer.from('hello'), Date.now() + 30_000);

    let failEnd: (() => void) | null = null;
    let endCalls = 0;
    const spy = vi
      .spyOn(net.Socket.prototype, 'end')
      .mockImplementation(function (this: net.Socket, ...args: unknown[]) {
        endCalls += 1;
        const callback =
          typeof args[0] === 'function'
            ? (args[0] as (error?: Error | null) => void)
            : undefined;
        failEnd = () => callback?.(new Error('end failed'));
        return this;
      } as never);
    try {
      const firstPromise = bytes.closeStdin(5, Date.now() + 30_000);
      await waitUntil(() => failEnd !== null, 1_000);
      failEnd!();
      const first = await firstPromise;
      expect(first).toMatchObject({ kind: 'rejected', certainty: 'uncertain' });
      const second = await bytes.closeStdin(5, Date.now() + 30_000);
      expect(second).toMatchObject({
        kind: 'rejected',
        certainty: 'uncertain',
      });
      expect(endCalls).toBe(1);
    } finally {
      spy.mockRestore();
    }
    expect(await bytes.release(Date.now() + 30_000)).toBe(true);
  });

  it('fails a connect to a missing endpoint and releases without hanging', async () => {
    const collected: Collected = {
      calls: [],
      ends: [],
      failures: [],
      progress: [],
    };
    const missingOut = pipeName();
    const missingErr = pipeName();
    const bytes = new NodeReferenceBytes(
      input(collected, async (call) => call.bytes.length),
      8,
      () => Date.now(),
    );
    await expect(
      bytes.connect(
        names(missingOut, missingErr),
        new AbortController().signal,
        Date.now() + 500,
      ),
    ).rejects.toMatchObject({
      code: expect.stringMatching(/ENDPOINT_CLOSED|DEADLINE_EXPIRED/),
    });
    expect(await bytes.release(Date.now() + 30_000)).toBe(true);
  });

  it('keeps a timed-out stdin write owned and reports the late native prefix', async () => {
    const collected: Collected = {
      calls: [],
      ends: [],
      failures: [],
      progress: [],
    };
    const out = await pipeServer();
    const err = await pipeServer();
    const stdin = await pipeServer();
    // A fixed clock makes submission deterministic: the one-millisecond deadline
    // can only be observed by the completion timer, never before submission.
    const now = 1_000;
    const bytes = new NodeReferenceBytes(
      input(collected, async (call) => call.bytes.length),
      8,
      () => now,
    );
    await bytes.connect(
      names(out.name, err.name, stdin.name),
      new AbortController().signal,
      now + 2_000,
    );
    await out.accepted;
    await err.accepted;
    const peer = await stdin.accepted;
    // Do not read: a large write cannot complete within the one-millisecond
    // window, so it must answer uncertain and keep the write owned.
    const payload = Buffer.alloc(2 * 1024 * 1024, 7);
    const outcome = await bytes.write(0, payload, now + 1);
    expect(outcome).toMatchObject({ kind: 'rejected', certainty: 'uncertain' });
    // Drain the peer; the late write callback then reports the exact prefix.
    peer.resume();
    await waitUntil(
      () =>
        collected.progress.some((fact) => fact.writtenBytes === payload.length),
      5_000,
    );
    const second = await bytes.write(
      payload.length,
      Buffer.from('x'),
      Date.now() + 1_000,
    );
    expect(second).toMatchObject({ kind: 'rejected', certainty: 'uncertain' });
    expect(await bytes.release(Date.now() + 30_000)).toBe(true);
  });
});

describe('reference transport acknowledgement', () => {
  it('requires exactly the transport the reservation declared', () => {
    expect(namesReferenceTransport('named-pipe', 'named-pipe')).toBe(true);
    expect(namesReferenceTransport('named-pipe', 'native-pipe')).toBe(false);
    expect(namesReferenceTransport('named-pipe', undefined)).toBe(false);
    expect(namesReferenceTransport('named-pipe', 7)).toBe(false);
  });

  it('accepts nothing when the reservation declared no transport', () => {
    expect(namesReferenceTransport(undefined, 'named-pipe')).toBe(false);
    expect(namesReferenceTransport(undefined, undefined)).toBe(false);
  });
});
