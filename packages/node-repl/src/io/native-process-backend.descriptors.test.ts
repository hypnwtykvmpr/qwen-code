/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

import { describe, expect, it, vi } from 'vitest';
import fs from 'node:fs';
import net from 'node:net';
import os from 'node:os';

import {
  CONTROL_CAP_TIMEOUT_NATIVE,
  CONTROL_NOT_SENT_NATIVE,
  NativeProcessBackend,
} from './native-process-backend.js';
import { createDefaultLimits } from './limits.js';
import type { NativeOwnerObservation } from './native-diagnostics.js';
import type {
  OwnershipBootstrap,
  OwnershipResult,
  OwnershipSnapshot,
} from './native-ownership.js';
import type { CleanupFacts, LaunchClaim } from './process-contract.js';
import type { CapturedProcessConfig } from './process-contract.js';
import type { PipelineLaunchConfig } from './pipeline-contract.js';
import type { CapturedTerminalConfig } from './terminal-contract.js';
import type { Owner } from './types.js';

const owner: Owner = {
  hostId: 'host',
  brokerInstance: 'broker',
  sessionId: 'session',
  generation: 3,
};

const INCARNATION = 'worker-bu1';
const EPOCH = 1;
const TOKEN = 'token-bu1';

const provedSnapshot = (): OwnershipSnapshot => ({
  token: TOKEN,
  version: 1,
  state: 'closed',
  revoked: false,
  closing: false,
  transition: 'closed',
  owner,
  workerIncarnation: INCARNATION,
  incarnationEpoch: EPOCH,
  workerPid: 10,
  outerJobActiveProcesses: null,
  operationChildPid: null,
  contained: null,
  handshake: null,
  error: null,
  cleanup: {
    termination: 'observed',
    jobEmptiness: 'empty',
    pendingIo: 'none',
    finalization: 'complete',
    certainty: 'proved',
  },
});

const processConfig = (): CapturedProcessConfig => ({
  owner,
  configVersion: 1,
  program: 'sh',
  argv: ['-c', 'true'],
  cwd: '/tmp',
  env: {},
  stdin: 'closed',
  output: {},
  limits: createDefaultLimits(),
});

const frame = (text: string, type = 8, epoch = EPOCH): Buffer => {
  const payload = Buffer.from(text, 'utf8');
  const header = Buffer.alloc(40);
  header[0] = 0x4e;
  header[1] = 1;
  header[2] = type;
  header[3] = 0;
  header[4] = 0;
  header.writeUInt32LE(payload.length, 24);
  header.writeBigUInt64LE(BigInt(0), 8);
  header.writeBigUInt64LE(BigInt(0), 16);
  header.writeBigUInt64LE(BigInt(epoch), 32);
  return Buffer.concat([header, payload]);
};

const tick = (ms = 25) => new Promise((resolve) => setTimeout(resolve, ms));

/** Flush microtasks and assert `promise` has not settled yet. */
async function expectStillPending(promise: Promise<unknown>): Promise<void> {
  let settled = false;
  void promise.then(
    () => {
      settled = true;
    },
    () => {
      settled = true;
    },
  );
  await Promise.resolve();
  await Promise.resolve();
  expect(settled).toBe(false);
}

/** Fail with the awaited step named instead of hanging as a bare timeout. */
async function within<T>(
  promise: Promise<T>,
  label: string,
  ms = 10_000,
): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  const expired = new Promise<never>((_, reject) => {
    timer = setTimeout(
      () => reject(new Error(`${label} did not answer within ${ms} ms`)),
      ms,
    );
  });
  try {
    return await Promise.race([promise, expired]);
  } finally {
    clearTimeout(timer);
  }
}

/** A descriptor the fixture owns; a failed adoption may close it. */
const openOwned = (): number => fs.openSync(os.devNull, 'r');

/** The first control request of a kind the backend writes, as decoded JSON. */
const waitForRequest = (
  socket: net.Socket,
  kind: string,
): Promise<Record<string, unknown>> =>
  within(
    new Promise<Record<string, unknown>>((resolve) => {
      const onData = (chunk: Buffer) => {
        const payload = JSON.parse(
          chunk.subarray(40).toString('utf8'),
        ) as Record<string, unknown>;
        if (payload['kind'] !== kind) return;
        socket.off('data', onData);
        resolve(payload);
      };
      socket.on('data', onData);
    }),
    `control request ${kind}`,
  );

interface Pair {
  readonly broker: net.Socket;
  readonly worker: net.Socket;
  /** Retained until the case closes: a listener released here could hand its
   * port to the next pair while the closing handle still owns it. */
  readonly server: net.Server;
}

/** One loopback connection whose two ends stand in for a socketpair. */
async function socketPair(): Promise<Pair> {
  const server = net.createServer();
  // The accept listener is installed before the port exists, so no connection
  // can ever be accepted before something is waiting for it.
  let deliver: (socket: net.Socket) => void = () => undefined;
  let fail: (cause: unknown) => void = () => undefined;
  const accepted = new Promise<net.Socket>((resolve, reject) => {
    deliver = resolve;
    fail = reject;
  });
  accepted.catch(() => undefined);
  server.on('connection', (socket) => deliver(socket));
  server.once('error', (cause) => fail(cause));
  await within(
    new Promise<void>((resolve, reject) => {
      server.once('error', reject);
      server.listen(0, '127.0.0.1', () => resolve());
    }),
    'loopback listen',
  );
  const { port } = server.address() as net.AddressInfo;
  const worker = net.connect(port, '127.0.0.1');
  worker.on('error', () => undefined);
  // A loopback connect that never answers would otherwise wait for the test
  // timeout; this bound names it instead of hanging the case.
  const connectTimer = setTimeout(() => {
    worker.destroy(new Error('loopback connect timed out'));
  }, 30_000);
  await new Promise<void>((resolve, reject) => {
    worker.once('connect', () => resolve());
    worker.once('error', reject);
  }).finally(() => clearTimeout(connectTimer));
  const broker = await within(accepted, 'loopback accept');
  broker.on('error', () => undefined);
  return { broker, worker, server };
}

interface Run {
  readonly start: () => Promise<void>;
  readonly claim: LaunchClaim;
  readonly confirmed: Array<{ readonly token: string; readonly line: string }>;
  readonly closed: string[];
  readonly traces: Array<Record<string, unknown>>;
  readonly claimArgs: () => readonly string[];
  readonly backend: NativeProcessBackend;
  readonly pair: (index: number) => Pair;
  readonly sockets: net.Socket[];
  readonly claimCount: () => number;
  readonly claimAgain: (operationId: string) => LaunchClaim;
  readonly release: () => Promise<CleanupFacts>;
  readonly restart: () => Promise<void>;
  readonly setClockJump: (value: boolean) => void;
  /** Freeze monotonicMillis at `value` for scripted waiter witnesses. */
  readonly freezeClock: (value: number) => void;
  readonly readClock: () => number;
  /**
   * After `count` frozen-clock samples, bump the frozen clock to `next`.
   * Used to cross the deadline between checkLive and request().
   */
  readonly bumpClockAfterReads: (count: number, next: number) => void;
  /**
   * On the next control `request()` entry, bump the frozen clock to `next`
   * before the waiter samples — crosses the deadline after checkLive.
   */
  readonly bumpClockOnNextRequest: (next: number) => void;
  close(): void;
}

interface RunOptions {
  /**
   * A scripted start. Every descriptor it names belongs to the fixture, so the
   * product may close one on a failed adoption without touching a host handle.
   */
  readonly start?: () => OwnershipResult;
  readonly adopt?: (pair: Pair, index: number) => net.Socket;
  readonly confirm?: () => OwnershipResult;
  /** What the addon's close and snapshot report; proved cleanup by default. */
  readonly observed?: OwnershipSnapshot | null;
  /** Provisioning-manifest opt-ins, so a hello can be narrower than the bundle. */
  readonly terminal?: boolean;
  readonly pipeline?: boolean;
  readonly nativePipes?: boolean;
  /** Override the control-request wait cap for deterministic waiter witnesses. */
  readonly controlTimeoutMs?: number;
}

/** The provisioned bundle this fake addon reports to `capabilities()`. */
function scriptedManifest(
  options: Pick<RunOptions, 'terminal' | 'pipeline' | 'nativePipes'> = {},
) {
  return {
    target: 'linux',
    arch: 'x64',
    nodeApiFloor: 8,
    buildVersion: '0.26.0',
    protocolVersion: '1.0',
    addon: { file: 'ownership.node', sha256: 'a'.repeat(64) },
    worker: {
      file: 'node-repl-io-worker',
      sha256: 'b'.repeat(64),
      kind: 'native-worker',
      ...(options.terminal === true ? { terminalProtocol: 1 } : {}),
      ...(options.pipeline === true ? { pipeline: true } : {}),
      ...(options.nativePipes === true ? { nativePipes: true } : {}),
    },
    runtime: { libc: 'gnu' },
  };
}

/**
 * A backend on the descriptor transport: the addon launches the worker and
 * returns two descriptors, and an injected adoption returns loopback sockets in
 * their place so the Unix branch runs on a host whose own addon names a pipe.
 */
async function run(options: RunOptions = {}): Promise<Run> {
  const pairs = [await socketPair(), await socketPair()];
  const sockets = pairs.flatMap((pair) => [pair.broker, pair.worker]);
  const confirmed: Array<{ token: string; line: string }> = [];
  const closed: string[] = [];
  const traces: Array<Record<string, unknown>> = [];
  let claimArgs: readonly string[] = [];
  let next = 0;
  let claims = 0;
  let clockJump = false;
  let clockCalls = 0;
  let clockMode: 'live' | 'frozen' = 'live';
  let frozenClock = 0;
  let bumpAfterReads: number | null = null;
  let bumpTo: number | null = null;
  let bumpOnRequestTo: number | null = null;
  const ownedDescriptors = new Set<number>();
  // Each start names fresh descriptors, so a restart owns its own pair and the
  // product never closes a number this fixture does not hold.
  const scriptedStart = (): OwnershipResult => {
    const result =
      options.start === undefined
        ? { ok: true, controlFd: openOwned(), dataFd: openOwned() }
        : options.start();
    for (const fd of [result.controlFd, result.dataFd])
      if (typeof fd === 'number' && Number.isSafeInteger(fd) && fd > 2)
        ownedDescriptors.add(fd);
    return result;
  };
  const bootstrap = {
    kind: 'native',
    build: {
      version: '0.26.0',
      target: 'linux',
      arch: 'x64',
      targetTriple: 'x86_64-unknown-linux-gnu',
      nodeApiFloor: 8,
    },
    manifest: scriptedManifest(options),
    workerPath: 'node-repl-io-worker',
    claim: (input: { args?: readonly string[] }) => {
      claims += 1;
      claimArgs = input.args ?? [];
      return { ok: true, token: TOKEN };
    },
    start: scriptedStart,
    confirmHello: (token: string, line: string) => {
      confirmed.push({ token, line });
      return options.confirm === undefined ? { ok: true } : options.confirm();
    },
    revoke: () => null,
    snapshot: () => options.observed ?? provedSnapshot(),
    close: (token: string) => {
      closed.push(token);
      return Promise.resolve(options.observed ?? provedSnapshot());
    },
    subscribe: () => () => undefined,
    stats: () => ({
      activeEntries: 0,
      pendingLaunches: 0,
      nativeUsers: 0,
      intake: true,
    }),
    monotonicMillis: () => {
      if (clockMode !== 'frozen') {
        return Date.now() + (clockJump ? 20_000 * ++clockCalls : 0);
      }
      const sample = frozenClock;
      if (bumpAfterReads !== null) {
        bumpAfterReads -= 1;
        if (bumpAfterReads <= 0 && bumpTo !== null) {
          frozenClock = bumpTo;
          bumpAfterReads = null;
          bumpTo = null;
        }
      }
      return sample;
    },
  } as unknown as OwnershipBootstrap;
  const backend = new NativeProcessBackend({
    owner,
    bootstrap,
    workerTransport: 'descriptors',
    ...(options.controlTimeoutMs !== undefined
      ? { controlTimeoutMs: options.controlTimeoutMs }
      : {}),
    trace: (event) => {
      traces.push(event);
    },
    adoptWorkerSocket: () => {
      const index = next;
      const pair = pairs[index];
      next += 1;
      if (pair === undefined) throw new Error('no broker descriptor left');
      return options.adopt === undefined
        ? pair.broker
        : options.adopt(pair, index);
    },
  });
  // Cross-layer deadline witness: bump the frozen clock as request() begins.
  const backendInternal = backend as unknown as {
    request: (
      requestId: string,
      payload: Record<string, unknown>,
      deadlineNativeMs?: number,
      capMs?: number,
    ) => Promise<Record<string, unknown>>;
  };
  const realRequest = backendInternal.request.bind(backend);
  backendInternal.request = (requestId, payload, deadlineNativeMs, capMs) => {
    if (bumpOnRequestTo !== null) {
      frozenClock = bumpOnRequestTo;
      bumpOnRequestTo = null;
    }
    return realRequest(requestId, payload, deadlineNativeMs, capMs);
  };
  const claim = backend.claim(
    owner,
    'bu1-op',
    'bu1-request',
    new AbortController().signal,
  );
  const attack = (
    backend as unknown as { startWorker(): Promise<void> }
  ).startWorker();
  void attack.catch(() => undefined);
  return {
    start: () => within(attack, 'worker start handshake', 20_000),
    claim,
    confirmed,
    closed,
    traces,
    claimArgs: () => claimArgs,
    backend,
    pair: (index: number) => {
      const found = pairs[index];
      if (found === undefined) throw new Error('no such connection');
      return found;
    },
    sockets,
    claimCount: () => claims,
    claimAgain: (operationId: string) =>
      backend.claim(
        owner,
        operationId,
        `${operationId}-request`,
        new AbortController().signal,
      ),
    release: () => within(backend.release(claim), 'native release', 30_000),
    restart: () =>
      within(
        (backend as unknown as { startWorker(): Promise<void> }).startWorker(),
        'worker restart',
        20_000,
      ),
    setClockJump: (value: boolean) => {
      clockJump = value;
    },
    freezeClock: (value: number) => {
      frozenClock = value;
      clockMode = 'frozen';
      bumpAfterReads = null;
      bumpTo = null;
      bumpOnRequestTo = null;
    },
    readClock: () =>
      clockMode === 'frozen'
        ? frozenClock
        : Date.now() + (clockJump ? 20_000 * clockCalls : 0),
    bumpClockAfterReads: (count: number, next: number) => {
      bumpAfterReads = count;
      bumpTo = next;
    },
    bumpClockOnNextRequest: (next: number) => {
      bumpOnRequestTo = next;
    },
    close: () => {
      for (const socket of sockets) socket.destroy();
      // The listeners outlive their pair on purpose; releasing them only here
      // keeps every case's ports distinct from the next case's.
      for (const pair of pairs) pair.server.close();
      for (const fd of ownedDescriptors) {
        try {
          fs.closeSync(fd);
        } catch {
          // EBADF: the product already closed it on a failed adoption.
        }
      }
    },
  };
}

/** Scripted setTimeout queue keyed to a frozen monotonic clock. */
function installClockedTimers(clock: {
  get(): number;
  set(value: number): void;
}): {
  fireEarly: () => void;
  advanceTo: (to: number) => void;
  restore: () => void;
} {
  type Arm = { readonly handle: object; fn: () => void; fireAt: number };
  const arms: Arm[] = [];
  const setSpy = vi.spyOn(globalThis, 'setTimeout').mockImplementation(((
    fn: TimerHandler,
    ms?: number,
  ) => {
    const handle = { id: arms.length + 1 };
    arms.push({
      handle,
      fn: () => {
        if (typeof fn === 'function') fn();
      },
      fireAt: clock.get() + Math.max(0, Number(ms) || 0),
    });
    return handle as unknown as NodeJS.Timeout;
  }) as unknown as typeof setTimeout);
  const clearSpy = vi.spyOn(globalThis, 'clearTimeout').mockImplementation(((
    handle: unknown,
  ) => {
    const index = arms.findIndex((arm) => arm.handle === handle);
    if (index >= 0) arms.splice(index, 1);
  }) as unknown as typeof clearTimeout);
  return {
    fireEarly: () => {
      const next = arms.sort((left, right) => left.fireAt - right.fireAt)[0];
      if (next === undefined) throw new Error('no armed timer to fire early');
      const index = arms.indexOf(next);
      arms.splice(index, 1);
      next.fn();
    },
    advanceTo: (to: number) => {
      clock.set(to);
      for (;;) {
        const due = arms
          .filter((arm) => arm.fireAt <= clock.get())
          .sort((left, right) => left.fireAt - right.fireAt);
        if (due.length === 0) break;
        for (const arm of due) {
          const index = arms.indexOf(arm);
          if (index >= 0) arms.splice(index, 1);
          arm.fn();
        }
      }
    },
    restore: () => {
      setSpy.mockRestore();
      clearSpy.mockRestore();
    },
  };
}

const nonceOf = (args: readonly string[]): string => {
  const index = args.indexOf('--ipc-nonce');
  return index === -1 ? '' : (args[index + 1] ?? '');
};

const identity = {
  hostId: owner.hostId,
  brokerInstance: owner.brokerInstance,
  sessionId: owner.sessionId,
  generation: owner.generation,
};

const controlHello = (
  nonce: string,
  overrides: Record<string, unknown> = {},
): string =>
  JSON.stringify({
    ...identity,
    nonce,
    workerIncarnation: INCARNATION,
    incarnationEpoch: EPOCH,
    protocolVersion: '1.0',
    cleanup: { scope: 'process-group' },
    ...overrides,
  });

const dataHello = (nonce: string, incarnation = INCARNATION): string =>
  JSON.stringify({
    nonce,
    workerIncarnation: incarnation,
    incarnationEpoch: EPOCH,
  });

/** The addon's finalize after it reaped a worker whose scope is unprovable. */
const reapedUnproved = (): OwnershipSnapshot => ({
  ...provedSnapshot(),
  cleanup: {
    termination: 'not-requested',
    jobEmptiness: 'unknown',
    pendingIo: 'none',
    finalization: 'complete',
    certainty: 'uncertain',
  },
});

/** The addon's report while the worker is still alive. */
const notReaped = (): OwnershipSnapshot => ({
  ...provedSnapshot(),
  state: 'closing',
  cleanup: {
    termination: 'requested',
    jobEmptiness: 'unknown',
    pendingIo: 'none',
    finalization: 'pending',
    certainty: 'uncertain',
  },
});

/** The owner observation, narrowed: this backend always reports it available. */
const ownerStatus = (backend: NativeProcessBackend): NativeOwnerObservation => {
  const observation = backend.diagnosticNativeOwner();
  if (!observation.available)
    throw new Error('the native owner observation is unavailable');
  return observation.value;
};

/** Completes both hellos for a worker that declares the given cleanup scope. */
const connecting = async (scripted: Run, scope: string): Promise<void> => {
  const nonce = nonceOf(scripted.claimArgs());
  scripted.pair(1).worker.write(frame(dataHello(nonce)));
  await tick();
  scripted
    .pair(0)
    .worker.write(frame(controlHello(nonce, { cleanup: { scope } })));
  await scripted.start();
};

describe('BU1 descriptor worker transport', () => {
  it('adopts the start descriptors and confirms once both connections name the worker', async () => {
    const scripted = await run();
    try {
      const args = scripted.claimArgs();
      expect(args).not.toContain('--ipc-control');
      expect(args).not.toContain('--ipc-data');
      const nonce = nonceOf(args);
      expect(nonce).not.toBe('');

      const text = controlHello(nonce);
      scripted.pair(1).worker.write(frame(dataHello(nonce)));
      await tick();
      expect(scripted.confirmed).toEqual([]);

      scripted.pair(0).worker.write(frame(text));
      await scripted.start();

      expect(scripted.confirmed).toEqual([{ token: TOKEN, line: text }]);
      expect(scripted.closed).toEqual([]);
      expect(scripted.backend.capabilities().ownership).toBe('process-group');
    } finally {
      scripted.close();
    }
  });

  it('never confirms when the data connection names another worker', async () => {
    const scripted = await run();
    try {
      const nonce = nonceOf(scripted.claimArgs());
      scripted.pair(1).worker.write(frame(dataHello(nonce, 'worker-other')));
      await tick();
      scripted.pair(0).worker.write(frame(controlHello(nonce)));

      await expect(scripted.start()).rejects.toMatchObject({
        code: 'PROTOCOL_VIOLATION',
      });
      expect(scripted.confirmed).toEqual([]);
      expect(scripted.closed).toEqual([TOKEN]);
      expect(scripted.pair(0).broker.destroyed).toBe(true);
    } finally {
      scripted.close();
    }
  });

  it('refuses a frame from a stale incarnation on the adopted data connection', async () => {
    const scripted = await run();
    try {
      const nonce = nonceOf(scripted.claimArgs());
      scripted.pair(1).worker.write(frame(dataHello(nonce)));
      await tick();
      scripted.pair(0).worker.write(frame(controlHello(nonce)));
      await scripted.start();
      expect(scripted.confirmed).toHaveLength(1);

      // A request is in flight, so the connection failure has a caller to report
      // to. The frame shares no chunk with the hello: the handshake loop consumes
      // every frame of the hello chunk, so only a later frame reaches the pump
      // where `requireEpoch` runs.
      const pending = scripted.backend.allocateStreams(
        scripted.claim,
        processConfig(),
      );
      await tick();
      scripted.pair(1).worker.write(frame('{}', 15, EPOCH + 1));

      await expect(pending).rejects.toMatchObject({
        code: 'STREAM_STALE_INCARNATION',
      });
      expect(scripted.confirmed).toHaveLength(1);
    } finally {
      scripted.close();
    }
  });

  it('delivers a status frame that shares the hello chunk', async () => {
    const scripted = await run();
    try {
      const nonce = nonceOf(scripted.claimArgs());
      scripted.pair(1).worker.write(frame(dataHello(nonce)));
      await tick();
      // One write on the control connection: its hello and a valid status frame.
      scripted
        .pair(0)
        .worker.write(
          Buffer.concat([
            frame(controlHello(nonce)),
            frame(JSON.stringify({ v: 1, kind: 'probe' }), 15),
          ]),
        );
      await scripted.start();
      await tick();
      expect(
        scripted.traces.some(
          (event) => event['t'] === 'status' && event['kind'] === 'probe',
        ),
      ).toBe(true);
    } finally {
      scripted.close();
    }
  });

  it('rejects a stale-epoch frame that shares the hello chunk', async () => {
    const scripted = await run();
    try {
      const nonce = nonceOf(scripted.claimArgs());
      scripted
        .pair(1)
        .worker.write(
          Buffer.concat([
            frame(dataHello(nonce)),
            frame(JSON.stringify({ v: 1, kind: 'probe' }), 15, EPOCH + 1),
          ]),
        );
      await tick();
      expect(
        scripted.traces.some(
          (event) =>
            event['t'] === 'failAll' &&
            event['code'] === 'STREAM_STALE_INCARNATION',
        ),
      ).toBe(true);
      expect(scripted.pair(1).broker.destroyed).toBe(true);
    } finally {
      scripted.close();
    }
  });

  it('narrows terminal and pipelines when the worker hello denies them', async () => {
    const scripted = await run({ terminal: true, pipeline: true });
    try {
      const nonce = nonceOf(scripted.claimArgs());
      scripted.pair(1).worker.write(frame(dataHello(nonce)));
      await tick();
      scripted.pair(0).worker.write(
        frame(
          controlHello(nonce, {
            capabilities: { terminal: false, pipelines: false },
          }),
        ),
      );
      await scripted.start();

      const caps = scripted.backend.capabilities();
      expect(caps.terminalProtocol).toBeUndefined();
      expect(caps.pipeline).toBe(false);
      expect(caps.detail).toContain(
        'declares terminal and pipelines unsupported',
      );
      await expect(
        scripted.backend.allocateTerminalStreams(
          scripted.claim,
          {} as unknown as CapturedTerminalConfig,
        ),
      ).rejects.toMatchObject({
        code: 'CAPABILITY_UNAVAILABLE',
        message: expect.stringContaining(
          'the worker hello declares terminal unsupported',
        ),
      });
      await expect(
        scripted.backend.allocatePipelineStreams(
          scripted.claim,
          {} as unknown as PipelineLaunchConfig,
        ),
      ).rejects.toMatchObject({
        code: 'CAPABILITY_UNAVAILABLE',
        message: expect.stringContaining(
          'the worker hello declares pipelines unsupported',
        ),
      });
    } finally {
      scripted.close();
    }
  });

  it('offers terminal and pipelines when the worker hello enables both', async () => {
    const scripted = await run({ terminal: true, pipeline: true });
    try {
      const nonce = nonceOf(scripted.claimArgs());
      scripted.pair(1).worker.write(frame(dataHello(nonce)));
      await tick();
      scripted.pair(0).worker.write(
        frame(
          controlHello(nonce, {
            capabilities: { terminal: true, pipelines: true },
          }),
        ),
      );
      await scripted.start();
      const caps = scripted.backend.capabilities();
      expect(caps.terminalProtocol).toBe(1);
      expect(caps.pipeline).toBe(true);
    } finally {
      scripted.close();
    }
  });

  it('keeps the manifest when the worker hello declares no capability block', async () => {
    const scripted = await run({ terminal: true, pipeline: true });
    try {
      const nonce = nonceOf(scripted.claimArgs());
      scripted.pair(1).worker.write(frame(dataHello(nonce)));
      await tick();
      scripted.pair(0).worker.write(frame(controlHello(nonce)));
      await scripted.start();
      const caps = scripted.backend.capabilities();
      expect(caps.terminalProtocol).toBe(1);
      expect(caps.pipeline).toBe(true);
      expect(caps.detail ?? '').not.toContain('worker hello declares');
    } finally {
      scripted.close();
    }
  });

  it('narrows the pipe transport when the worker hello denies user pipes', async () => {
    const scripted = await run({ nativePipes: true });
    try {
      const nonce = nonceOf(scripted.claimArgs());
      scripted.pair(1).worker.write(frame(dataHello(nonce)));
      await tick();
      scripted
        .pair(0)
        .worker.write(
          frame(controlHello(nonce, { capabilities: { userPipes: false } })),
        );
      await scripted.start();
      const caps = scripted.backend.pipeTransport.capabilities();
      expect(caps.listen).toBe(false);
      expect(caps.connect).toBe(false);
      expect(caps.detail).toBe(
        'the worker hello declares userPipes unsupported',
      );
    } finally {
      scripted.close();
    }
  });

  it('reports the one-way form only when the worker hello declares it', async () => {
    const scripted = await run({ nativePipes: true });
    try {
      const nonce = nonceOf(scripted.claimArgs());
      scripted.pair(1).worker.write(frame(dataHello(nonce)));
      await tick();
      scripted
        .pair(0)
        .worker.write(
          frame(controlHello(nonce, { capabilities: { oneWayPipes: true } })),
        );
      await scripted.start();
      expect(scripted.backend.pipeTransport.capabilities().oneWay).toBe(true);
    } finally {
      scripted.close();
    }
  });

  it('never assumes the one-way form from an absent declaration', async () => {
    const scripted = await run({ nativePipes: true });
    try {
      const nonce = nonceOf(scripted.claimArgs());
      scripted.pair(1).worker.write(frame(dataHello(nonce)));
      await tick();
      scripted.pair(0).worker.write(frame(controlHello(nonce)));
      await scripted.start();
      expect(scripted.backend.pipeTransport.capabilities().oneWay).toBe(false);
    } finally {
      scripted.close();
    }
  });

  it('keeps the pipe transport when the worker hello declares no userPipes key', async () => {
    const scripted = await run({ nativePipes: true });
    try {
      const nonce = nonceOf(scripted.claimArgs());
      scripted.pair(1).worker.write(frame(dataHello(nonce)));
      await tick();
      scripted
        .pair(0)
        .worker.write(
          frame(controlHello(nonce, { capabilities: { pipelines: true } })),
        );
      await scripted.start();
      expect(scripted.backend.pipeTransport.capabilities()).toMatchObject({
        listen: true,
        connect: true,
        detail: null,
      });
    } finally {
      scripted.close();
    }
  });

  it('answers a bounded accept with no peer as a retryable deadline', async () => {
    const scripted = await run({ nativePipes: true });
    try {
      const nonce = nonceOf(scripted.claimArgs());
      scripted.pair(1).worker.write(frame(dataHello(nonce)));
      await tick();
      scripted.pair(0).worker.write(frame(controlHello(nonce)));
      await scripted.start();
      const control = scripted.pair(0).worker;
      const transport = scripted.backend.pipeTransport;
      const signal = new AbortController().signal;
      const listenRequest = waitForRequest(control, 'pipe-listen');
      const listening = transport.listen({
        owner,
        requestId: 'r-listen',
        endpointId: 'ep.listen',
        listenerId: 'ls.accept',
        endpoint: {
          kind: 'windows-pipe',
          path: '\\\\.\\pipe\\descriptor-accept',
        },
        consumerMode: 'live',
        maxConnections: 1,
        deadlineNativeMs: Date.now() + 60_000,
        signal,
      });
      const listen = await listenRequest;
      control.write(
        frame(
          JSON.stringify({
            v: 1,
            epoch: EPOCH,
            transport: 'native-pipe',
            kind: 'pipe-listen-ack',
            requestId: listen['requestId'],
            endpointId: listen['endpointId'],
            accepted: true,
            listenerId: 'ls.accept',
            resolved: {
              kind: 'windows-pipe',
              path: '\\\\.\\pipe\\descriptor-accept',
            },
          }),
          15,
        ),
      );
      const listener = await listening;
      expect(listener.listenerId).toBe('ls.accept');
      // The worker holds the accept and no peer arrives before the deadline.
      const firstAccept = waitForRequest(control, 'pipe-accept');
      const accepting = transport.accept({
        owner,
        requestId: 'r-accept',
        endpointId: 'ep.accept',
        listenerId: 'ls.accept',
        consumerMode: 'live',
        deadlineNativeMs: Date.now() + 40,
        signal,
      });
      expect((await firstAccept)['kind']).toBe('pipe-accept');
      await expect(accepting).rejects.toMatchObject({
        code: 'DEADLINE_EXPIRED',
        phase: 'admission',
        retryable: true,
        certainty: 'uncertain',
      });
      // The listener is still ready: a fresh bounded wait reaches the worker.
      const secondAccept = waitForRequest(control, 'pipe-accept');
      await expect(
        transport.accept({
          owner,
          requestId: 'r-accept-again',
          endpointId: 'ep.accept-again',
          listenerId: 'ls.accept',
          consumerMode: 'live',
          deadlineNativeMs: Date.now() + 40,
          signal,
        }),
      ).rejects.toMatchObject({ code: 'DEADLINE_EXPIRED', retryable: true });
      expect((await secondAccept)['kind']).toBe('pipe-accept');
    } finally {
      scripted.close();
    }
  });

  it('keeps an early timer wake pending until an in-budget accept reply', async () => {
    const scripted = await run({ nativePipes: true, controlTimeoutMs: 10_000 });
    const timers = { restore: () => undefined } as {
      fireEarly: () => void;
      advanceTo: (to: number) => void;
      restore: () => void;
    };
    try {
      const nonce = nonceOf(scripted.claimArgs());
      scripted.pair(1).worker.write(frame(dataHello(nonce)));
      await tick();
      scripted.pair(0).worker.write(frame(controlHello(nonce)));
      await scripted.start();
      const control = scripted.pair(0).worker;
      const transport = scripted.backend.pipeTransport;
      const signal = new AbortController().signal;
      const listenRequest = waitForRequest(control, 'pipe-listen');
      const listening = transport.listen({
        owner,
        requestId: 'r-listen-early',
        endpointId: 'ep.listen-early',
        listenerId: 'ls.early',
        endpoint: {
          kind: 'windows-pipe',
          path: '\\\\.\\pipe\\descriptor-early',
        },
        consumerMode: 'live',
        maxConnections: 1,
        deadlineNativeMs: Date.now() + 60_000,
        signal,
      });
      const listen = await listenRequest;
      control.write(
        frame(
          JSON.stringify({
            v: 1,
            epoch: EPOCH,
            transport: 'native-pipe',
            kind: 'pipe-listen-ack',
            requestId: listen['requestId'],
            endpointId: listen['endpointId'],
            accepted: true,
            listenerId: 'ls.early',
            resolved: {
              kind: 'windows-pipe',
              path: '\\\\.\\pipe\\descriptor-early',
            },
          }),
          15,
        ),
      );
      await listening;
      scripted.freezeClock(5_000);
      Object.assign(
        timers,
        installClockedTimers({
          get: () => scripted.readClock(),
          set: (value) => scripted.freezeClock(value),
        }),
      );
      const acceptRequest = waitForRequest(control, 'pipe-accept');
      const accepting = transport.accept({
        owner,
        requestId: 'r-accept-early',
        endpointId: 'ep.accept-early',
        listenerId: 'ls.early',
        consumerMode: 'live',
        deadlineNativeMs: scripted.readClock() + 40,
        signal,
      });
      const accept = await acceptRequest;
      expect(accept['kind']).toBe('pipe-accept');
      timers.fireEarly();
      await expectStillPending(accepting);
      // Distinct native outcome: not the host's silent-deadline shape.
      control.write(
        frame(
          JSON.stringify({
            v: 1,
            epoch: EPOCH,
            transport: 'native-pipe',
            kind: 'pipe-accept-ack',
            requestId: accept['requestId'],
            endpointId: accept['endpointId'],
            accepted: false,
            error: {
              code: 'ENDPOINT_MISSING',
              message: 'fixture-early-reply-peer-absent',
              retryable: true,
            },
          }),
          15,
        ),
      );
      await expect(accepting).rejects.toMatchObject({
        code: 'ENDPOINT_MISSING',
        message: 'fixture-early-reply-peer-absent',
        retryable: true,
      });
    } finally {
      timers.restore();
      scripted.close();
    }
  });

  it('expires a silent accept only after the absolute deadline', async () => {
    const scripted = await run({ nativePipes: true, controlTimeoutMs: 10_000 });
    const timers = { restore: () => undefined } as {
      fireEarly: () => void;
      advanceTo: (to: number) => void;
      restore: () => void;
    };
    try {
      const nonce = nonceOf(scripted.claimArgs());
      scripted.pair(1).worker.write(frame(dataHello(nonce)));
      await tick();
      scripted.pair(0).worker.write(frame(controlHello(nonce)));
      await scripted.start();
      const control = scripted.pair(0).worker;
      const transport = scripted.backend.pipeTransport;
      const signal = new AbortController().signal;
      const listenRequest = waitForRequest(control, 'pipe-listen');
      const listening = transport.listen({
        owner,
        requestId: 'r-listen-silent',
        endpointId: 'ep.listen-silent',
        listenerId: 'ls.silent',
        endpoint: {
          kind: 'windows-pipe',
          path: '\\\\.\\pipe\\descriptor-silent',
        },
        consumerMode: 'live',
        maxConnections: 1,
        deadlineNativeMs: Date.now() + 60_000,
        signal,
      });
      const listen = await listenRequest;
      control.write(
        frame(
          JSON.stringify({
            v: 1,
            epoch: EPOCH,
            transport: 'native-pipe',
            kind: 'pipe-listen-ack',
            requestId: listen['requestId'],
            endpointId: listen['endpointId'],
            accepted: true,
            listenerId: 'ls.silent',
            resolved: {
              kind: 'windows-pipe',
              path: '\\\\.\\pipe\\descriptor-silent',
            },
          }),
          15,
        ),
      );
      await listening;
      scripted.freezeClock(8_000);
      Object.assign(
        timers,
        installClockedTimers({
          get: () => scripted.readClock(),
          set: (value) => scripted.freezeClock(value),
        }),
      );
      const deadline = scripted.readClock() + 40;
      const acceptRequest = waitForRequest(control, 'pipe-accept');
      const accepting = transport.accept({
        owner,
        requestId: 'r-accept-silent',
        endpointId: 'ep.accept-silent',
        listenerId: 'ls.silent',
        consumerMode: 'live',
        deadlineNativeMs: deadline,
        signal,
      });
      expect((await acceptRequest)['kind']).toBe('pipe-accept');
      timers.fireEarly();
      await expectStillPending(accepting);
      timers.advanceTo(deadline - 1);
      await expectStillPending(accepting);
      timers.advanceTo(deadline);
      await expect(accepting).rejects.toMatchObject({
        code: 'DEADLINE_EXPIRED',
        phase: 'admission',
        retryable: true,
        certainty: 'uncertain',
      });
    } finally {
      timers.restore();
      scripted.close();
    }
  });

  it('keeps a control-cap timeout typed when the caller deadline has also elapsed', async () => {
    const scripted = await run({ nativePipes: true, controlTimeoutMs: 50 });
    const timers = { restore: () => undefined } as {
      fireEarly: () => void;
      advanceTo: (to: number) => void;
      restore: () => void;
    };
    try {
      const nonce = nonceOf(scripted.claimArgs());
      scripted.pair(1).worker.write(frame(dataHello(nonce)));
      await tick();
      scripted.pair(0).worker.write(frame(controlHello(nonce)));
      await scripted.start();
      const control = scripted.pair(0).worker;
      const transport = scripted.backend.pipeTransport;
      const signal = new AbortController().signal;
      const listenRequest = waitForRequest(control, 'pipe-listen');
      const listening = transport.listen({
        owner,
        requestId: 'r-listen-cap',
        endpointId: 'ep.listen-cap',
        listenerId: 'ls.cap',
        endpoint: {
          kind: 'windows-pipe',
          path: '\\\\.\\pipe\\descriptor-cap',
        },
        consumerMode: 'live',
        maxConnections: 1,
        deadlineNativeMs: Date.now() + 60_000,
        signal,
      });
      const listen = await listenRequest;
      control.write(
        frame(
          JSON.stringify({
            v: 1,
            epoch: EPOCH,
            transport: 'native-pipe',
            kind: 'pipe-listen-ack',
            requestId: listen['requestId'],
            endpointId: listen['endpointId'],
            accepted: true,
            listenerId: 'ls.cap',
            resolved: {
              kind: 'windows-pipe',
              path: '\\\\.\\pipe\\descriptor-cap',
            },
          }),
          15,
        ),
      );
      await listening;
      scripted.freezeClock(20_000);
      Object.assign(
        timers,
        installClockedTimers({
          get: () => scripted.readClock(),
          set: (value) => scripted.freezeClock(value),
        }),
      );
      // Cap 50 ms wins; caller deadline is 51 ms out. Late resume past both.
      const acceptRequest = waitForRequest(control, 'pipe-accept');
      const accepting = transport.accept({
        owner,
        requestId: 'r-accept-cap',
        endpointId: 'ep.accept-cap',
        listenerId: 'ls.cap',
        consumerMode: 'live',
        deadlineNativeMs: scripted.readClock() + 51,
        signal,
      });
      expect((await acceptRequest)['kind']).toBe('pipe-accept');
      timers.advanceTo(scripted.readClock() + 100);
      await expect(accepting).rejects.toMatchObject({
        code: 'NATIVE_ERROR',
        phase: 'launch',
        retryable: false,
        nativeCode: CONTROL_CAP_TIMEOUT_NATIVE,
      });
    } finally {
      timers.restore();
      scripted.close();
    }
  });

  it('surfaces a control write failure before any wait timeout', async () => {
    const scripted = await run({ nativePipes: true });
    try {
      const nonce = nonceOf(scripted.claimArgs());
      scripted.pair(1).worker.write(frame(dataHello(nonce)));
      await tick();
      scripted.pair(0).worker.write(frame(controlHello(nonce)));
      await scripted.start();
      const control = scripted.pair(0).worker;
      const transport = scripted.backend.pipeTransport;
      const signal = new AbortController().signal;
      const listenRequest = waitForRequest(control, 'pipe-listen');
      const listening = transport.listen({
        owner,
        requestId: 'r-listen-fail',
        endpointId: 'ep.listen-fail',
        listenerId: 'ls.fail',
        endpoint: {
          kind: 'windows-pipe',
          path: '\\\\.\\pipe\\descriptor-fail',
        },
        consumerMode: 'live',
        maxConnections: 1,
        deadlineNativeMs: Date.now() + 60_000,
        signal,
      });
      const listen = await listenRequest;
      control.write(
        frame(
          JSON.stringify({
            v: 1,
            epoch: EPOCH,
            transport: 'native-pipe',
            kind: 'pipe-listen-ack',
            requestId: listen['requestId'],
            endpointId: listen['endpointId'],
            accepted: true,
            listenerId: 'ls.fail',
            resolved: {
              kind: 'windows-pipe',
              path: '\\\\.\\pipe\\descriptor-fail',
            },
          }),
          15,
        ),
      );
      await listening;
      // Arm the waiter first, then destroy control so the loss hits an armed request.
      const acceptRequest = waitForRequest(control, 'pipe-accept');
      const accepting = transport.accept({
        owner,
        requestId: 'r-accept-fail',
        endpointId: 'ep.accept-fail',
        listenerId: 'ls.fail',
        consumerMode: 'live',
        deadlineNativeMs: Date.now() + 60_000,
        signal,
      });
      expect((await acceptRequest)['kind']).toBe('pipe-accept');
      scripted.pair(0).broker.destroy();
      await expect(accepting).rejects.toMatchObject({
        code: 'NATIVE_HANDLE_STALE',
      });
    } finally {
      scripted.close();
    }
  });

  it('reclaims an accept whose deadline crossed before the control frame was sent', async () => {
    const scripted = await run({ nativePipes: true });
    try {
      const nonce = nonceOf(scripted.claimArgs());
      scripted.pair(1).worker.write(frame(dataHello(nonce)));
      await tick();
      scripted.pair(0).worker.write(frame(controlHello(nonce)));
      await scripted.start();
      const control = scripted.pair(0).worker;
      const transport = scripted.backend.pipeTransport;
      const signal = new AbortController().signal;
      const listenRequest = waitForRequest(control, 'pipe-listen');
      const listening = transport.listen({
        owner,
        requestId: 'r-listen-unsent',
        endpointId: 'ep.listen-unsent',
        listenerId: 'ls.unsent',
        endpoint: {
          kind: 'windows-pipe',
          path: '\\\\.\\pipe\\descriptor-unsent',
        },
        consumerMode: 'live',
        maxConnections: 1,
        deadlineNativeMs: Date.now() + 60_000,
        signal,
      });
      const listen = await listenRequest;
      control.write(
        frame(
          JSON.stringify({
            v: 1,
            epoch: EPOCH,
            transport: 'native-pipe',
            kind: 'pipe-listen-ack',
            requestId: listen['requestId'],
            endpointId: listen['endpointId'],
            accepted: true,
            listenerId: 'ls.unsent',
            resolved: {
              kind: 'windows-pipe',
              path: '\\\\.\\pipe\\descriptor-unsent',
            },
          }),
          15,
        ),
      );
      await listening;
      scripted.freezeClock(30_000);
      // checkLive still sees 30_000; request() entry bumps past the deadline.
      scripted.bumpClockOnNextRequest(30_040);
      let acceptFrames = 0;
      let releaseFrames = 0;
      const onControl = (chunk: Buffer) => {
        const payload = JSON.parse(
          chunk.subarray(40).toString('utf8'),
        ) as Record<string, unknown>;
        if (payload['kind'] === 'pipe-accept') acceptFrames += 1;
        if (
          payload['kind'] === 'pipe-cancel' ||
          payload['kind'] === 'pipe-release' ||
          payload['kind'] === 'RELEASE'
        ) {
          releaseFrames += 1;
        }
      };
      control.on('data', onControl);
      await expect(
        transport.accept({
          owner,
          requestId: 'r-accept-unsent',
          endpointId: 'ep.accept-unsent',
          listenerId: 'ls.unsent',
          consumerMode: 'live',
          deadlineNativeMs: 30_020,
          signal,
        }),
      ).rejects.toMatchObject({
        code: 'DEADLINE_EXPIRED',
        phase: 'admission',
        retryable: true,
        certainty: 'proved',
        nativeCode: CONTROL_NOT_SENT_NATIVE,
      });
      await tick();
      control.off('data', onControl);
      expect(acceptFrames).toBe(0);
      expect(releaseFrames).toBe(0);
      // Listener remains usable: a fresh accept reaches the wire.
      const freshRequest = waitForRequest(control, 'pipe-accept');
      const fresh = transport.accept({
        owner,
        requestId: 'r-accept-fresh',
        endpointId: 'ep.accept-fresh',
        listenerId: 'ls.unsent',
        consumerMode: 'live',
        deadlineNativeMs: scripted.readClock() + 60_000,
        signal,
      });
      expect((await freshRequest)['kind']).toBe('pipe-accept');
      // Leave the fresh accept unsettled; closing the fixture tears it down.
      void fresh.catch(() => undefined);
    } finally {
      scripted.close();
    }
  });

  it('refuses a spawn whose streams disagree with the reservation', async () => {
    const scripted = await run();
    try {
      const nonce = nonceOf(scripted.claimArgs());
      scripted.pair(1).worker.write(frame(dataHello(nonce)));
      await tick();
      scripted.pair(0).worker.write(frame(controlHello(nonce)));
      await scripted.start();

      const config = processConfig();
      const control = scripted.pair(0).worker;
      const reserveRequest = waitForRequest(control, 'reserve');
      const reserving = scripted.backend.allocateStreams(
        scripted.claim,
        config,
      );
      const reserve = await reserveRequest;
      expect(reserve['kind']).toBe('reserve');
      expect(typeof reserve['requestId']).toBe('string');
      control.write(
        frame(
          JSON.stringify({
            v: 1,
            kind: 'reserve-ack',
            operationId: scripted.claim.operationId,
            requestId: reserve['requestId'],
            reservationId: 7,
            workerIncarnation: INCARNATION,
            streams: { stdin: null, stdout: 1, stderr: 2 },
            outputCredit: {
              stdout: { producerBufferedBytes: 65_536, maxBatchBytes: 65_536 },
              stderr: { producerBufferedBytes: 65_536, maxBatchBytes: 65_536 },
            },
          }),
          15,
        ),
      );
      const allocation = await reserving;

      // The reservation owns streams 1 and 2; naming 9 must be refused before
      // anything is dispatched.
      await expect(
        scripted.backend.spawn({
          claim: scripted.claim,
          config,
          streams: {
            ...allocation,
            stdout: { ...allocation.stdout, streamNumber: 9 },
          },
          input: {
            maxWriteBytes: 65_536,
            highWaterMark: 65_536,
            overshoot: 0,
          },
          deadlineNativeMs: 10_000,
          onOutput: async () => ({ acceptedBytes: 0, error: null }),
          onProducerEnd: () => undefined,
          onExit: () => undefined,
          onDeadline: () => undefined,
          onCleanup: () => undefined,
          onFailure: () => undefined,
        }),
      ).rejects.toMatchObject({ code: 'STREAM_OPEN_CONFLICT' });
    } finally {
      scripted.close();
    }
  });

  it('never confirms when the control hello fails validation', async () => {
    const scripted = await run();
    try {
      const nonce = nonceOf(scripted.claimArgs());
      scripted.pair(1).worker.write(frame(dataHello(nonce)));
      await tick();
      scripted
        .pair(0)
        .worker.write(frame(controlHello(nonce, { protocolVersion: '2.0' })));

      await expect(scripted.start()).rejects.toMatchObject({
        code: 'CONTRACT_VERSION_UNSUPPORTED',
      });
      expect(scripted.confirmed).toEqual([]);
      expect(scripted.closed).toEqual([TOKEN]);
    } finally {
      scripted.close();
    }
  });

  it('fails a launch whose hello the addon refuses', async () => {
    const scripted = await run({
      confirm: () => ({
        ok: false,
        code: 'HANDSHAKE_MISMATCH',
        message: 'the hello names another worker',
      }),
    });
    try {
      const nonce = nonceOf(scripted.claimArgs());
      scripted.pair(1).worker.write(frame(dataHello(nonce)));
      await tick();
      scripted.pair(0).worker.write(frame(controlHello(nonce)));

      await expect(scripted.start()).rejects.toMatchObject({
        code: 'NATIVE_ERROR',
        nativeCode: 'HANDSHAKE_MISMATCH',
      });
      expect(scripted.confirmed).toHaveLength(1);
      expect(scripted.closed).toEqual([TOKEN]);
    } finally {
      scripted.close();
    }
  });

  it('refuses one descriptor returned twice without adopting it', async () => {
    const scripted = await run({
      start: () => {
        const descriptor = openOwned();
        return { ok: true, controlFd: descriptor, dataFd: descriptor };
      },
    });
    try {
      await expect(scripted.start()).rejects.toMatchObject({
        code: 'NATIVE_ERROR',
        message: expect.stringContaining('one descriptor twice'),
      });
      expect(scripted.closed).toEqual([TOKEN]);
      expect(scripted.pair(0).broker.destroyed).toBe(false);
      expect(scripted.pair(1).broker.destroyed).toBe(false);
    } finally {
      scripted.close();
    }
  });

  it('refuses a start that returns no descriptor', async () => {
    const scripted = await run({ start: () => ({ ok: true }) });
    try {
      await expect(scripted.start()).rejects.toMatchObject({
        code: 'NATIVE_ERROR',
        message: expect.stringContaining('no broker descriptors'),
      });
      expect(scripted.closed).toEqual([TOKEN]);
    } finally {
      scripted.close();
    }
  });

  it('closes what it adopted when a later descriptor cannot be wrapped', async () => {
    const scripted = await run({
      adopt: (pair, index) => {
        if (index === 1) throw new Error('the descriptor is not a socket');
        return pair.broker;
      },
    });
    try {
      await expect(scripted.start()).rejects.toMatchObject({
        code: 'NATIVE_ERROR',
        message: expect.stringContaining('could not be adopted'),
      });
      expect(scripted.closed).toEqual([TOKEN]);
      expect(scripted.pair(0).broker.destroyed).toBe(true);
      expect(scripted.confirmed).toEqual([]);
    } finally {
      scripted.close();
    }
  });
});

describe('BU1b process-group retirement', () => {
  it('retires a reaped process-group worker without claiming a proof', async () => {
    const scripted = await run({ observed: reapedUnproved() });
    try {
      await connecting(scripted, 'process-group');
      const facts = await scripted.release();

      expect(facts).toEqual({
        scope: 'process-group',
        complete: false,
        certainty: 'uncertain',
        pending: ['process-group-descendants'],
      });
      const status = ownerStatus(scripted.backend);
      expect(status.state).toBe('not-started');
      expect(status.cleanupProved).toBe(false);
      expect(status.incarnation).toBe(INCARNATION);
    } finally {
      scripted.close();
    }
  });

  it('lets a restart proceed after an unproved process-group retirement', async () => {
    const scripted = await run({ observed: reapedUnproved() });
    try {
      await connecting(scripted, 'process-group');
      await scripted.release();
      expect(scripted.claimCount()).toBe(1);

      scripted.claimAgain('bu1-restart');
      await expect(scripted.restart()).rejects.toMatchObject({
        message: expect.stringContaining('could not be adopted'),
      });
      expect(scripted.claimCount()).toBe(2);
    } finally {
      scripted.close();
    }
  });

  // A job scope names a Windows kernel object; a Unix host has neither the
  // object nor a way to observe its emptiness, so this case is Windows-only.
  if (process.platform === 'win32') {
    it('keeps a job-scoped owner reachable even when the worker is reaped', async () => {
      const scripted = await run({ observed: reapedUnproved() });
      try {
        await connecting(scripted, 'job');
        scripted.setClockJump(true);

        const facts = await scripted.release();
        expect(facts).toEqual({
          scope: 'job',
          complete: false,
          certainty: 'uncertain',
          pending: [INCARNATION],
        });
        const status = ownerStatus(scripted.backend);
        expect(status.state).toBe('owned');
        expect(status.cleanupProved).toBe(false);
      } finally {
        scripted.close();
      }
    });
  }

  it("reports the host's cleanup family before a worker declares one", () => {
    // The fallback family is a host fact, not a handshake fact: a backend that
    // never met a worker still reports what this platform can back.
    const backend = new NativeProcessBackend({
      owner,
      bootstrap: {
        kind: 'native',
        manifest: scriptedManifest(),
        workerPath: 'node-repl-io-worker',
      } as unknown as OwnershipBootstrap,
    });
    expect(backend.capabilities().ownership).toBe(
      process.platform === 'win32' ? 'job' : 'process-group',
    );
  });

  it('keeps a cgroup-scoped owner reachable even when the worker is reaped', async () => {
    const scripted = await run({ observed: reapedUnproved() });
    try {
      await connecting(scripted, 'cgroup');
      scripted.setClockJump(true);

      const facts = await scripted.release();
      expect(facts).toEqual({
        scope: 'cgroup',
        complete: false,
        certainty: 'uncertain',
        pending: [INCARNATION],
      });
      expect(ownerStatus(scripted.backend).state).toBe('owned');
    } finally {
      scripted.close();
    }
  });

  it('retains a process-group worker that has not been reaped', async () => {
    const scripted = await run({ observed: notReaped() });
    try {
      await connecting(scripted, 'process-group');
      scripted.setClockJump(true);

      const facts = await scripted.release();
      expect(facts).toEqual({
        scope: 'process-group',
        complete: false,
        certainty: 'uncertain',
        pending: [INCARNATION],
      });
      const status = ownerStatus(scripted.backend);
      expect(status.state).toBe('owned');
      expect(status.cleanupProved).toBe(false);
    } finally {
      scripted.close();
    }
  });

  it('never reads a remembered unproved retirement as proof by absence', async () => {
    const scripted = await run({ observed: reapedUnproved() });
    try {
      await connecting(scripted, 'process-group');
      const first = await scripted.release();
      const second = await scripted.release();

      expect(second).toEqual(first);
      expect(second.pending).toEqual(['process-group-descendants']);
      expect(ownerStatus(scripted.backend).cleanupProved).toBe(false);
    } finally {
      scripted.close();
    }
  });
});
