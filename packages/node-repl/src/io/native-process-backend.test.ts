import { describe, expect, it, vi } from 'vitest';
import path from 'node:path';

import {
  NativeProcessBackend,
  CONTROL_CAP_TIMEOUT_NATIVE,
  CONTROL_NOT_SENT_NATIVE,
  nativeLaunchCommand,
  planControlWait,
  silentControlCapError,
  silentControlDeadlineError,
  silentControlNotSentError,
  OutputFence,
  interruptedOutput,
  mapCleanupFacts,
  productWorkerEligible,
  provedOuterCleanup,
  sameOwner,
  validateReserveAck,
} from './native-process-backend.js';
import type {
  OwnershipBootstrap,
  OwnershipSnapshot,
} from './native-ownership.js';
import type {
  CapturedProcessConfig,
  LaunchClaim,
  ProcessExitFact,
} from './process-contract.js';
import type {
  PipelineDeadlineFact,
  PipelineLaunchConfig,
  PipelineStageExitFact,
} from './pipeline-contract.js';
import type { PipelineConsumerFact } from './pipeline-consumer-contract.js';
import { createDefaultLimits } from './limits.js';
import type { OperationError, Owner } from './types.js';
import { FRAME_TYPE, type Frame } from './frame-codec.js';
import { TerminalLedger } from './native-terminal-state.js';
import { parseTerminalSnapshot } from './native-terminal-protocol.js';

const owner: Owner = {
  hostId: 'host',
  brokerInstance: 'broker',
  sessionId: 'session',
  generation: 3,
};

// Before a worker declares its scope, a release reports the host's family: a
// Windows job object, a POSIX process group.
const hostScope = process.platform === 'win32' ? 'job' : 'process-group';

describe('control wait plan', () => {
  it('arms the caller deadline when it is inside the control cap', () => {
    expect(
      planControlWait({ now: 1_000, deadlineNativeMs: 1_040, capMs: 10_000 }),
    ).toEqual({ wakeAt: 1_040, bound: 'caller-deadline' });
    expect(silentControlDeadlineError()).toMatchObject({
      code: 'DEADLINE_EXPIRED',
      phase: 'admission',
      retryable: true,
      certainty: 'uncertain',
    });
    expect(silentControlNotSentError()).toMatchObject({
      code: 'DEADLINE_EXPIRED',
      phase: 'admission',
      retryable: true,
      certainty: 'proved',
      nativeCode: CONTROL_NOT_SENT_NATIVE,
    });
  });

  it('arms the control cap when the caller deadline is farther', () => {
    expect(
      planControlWait({ now: 1_000, deadlineNativeMs: 20_000, capMs: 10_000 }),
    ).toEqual({ wakeAt: 11_000, bound: 'control-cap' });
    expect(silentControlCapError('pipe-accept')).toMatchObject({
      code: 'NATIVE_ERROR',
      phase: 'launch',
      retryable: false,
      certainty: 'proved',
      nativeCode: CONTROL_CAP_TIMEOUT_NATIVE,
    });
  });
});

describe('native launch command representation', () => {
  it('preserves argv launches and transmits raw text without an argv fallback', () => {
    const argv = ['', 'a b', '%x%', 'quote"', 'tail\\'];
    const encoded = nativeLaunchCommand({ argv }, 'win32');
    expect(encoded).toEqual({ argv });
    expect('argv' in encoded && encoded.argv).not.toBe(argv);
    const commandLine =
      '"fixture.exe" /d /s /v:off /c ""target.cmd" %value% & ! ^ "';
    expect(nativeLaunchCommand({ argv: [], commandLine }, 'win32')).toEqual({
      commandLine,
    });
    expect(
      nativeLaunchCommand(
        { argv: [], commandLine: 'fixture.exe\r\nargument' },
        'win32',
      ),
    ).toEqual({ commandLine: 'fixture.exe\r\nargument' });
  });

  it('checks UTF-16 capacity, NUL and exclusive representation without guessing a shell parser', () => {
    expect(
      nativeLaunchCommand(
        { argv: [], commandLine: 'x'.repeat(32_766) },
        'win32',
      ),
    ).toHaveProperty('commandLine');
    for (const [config, code] of [
      [{ argv: [], commandLine: '😀'.repeat(16_384) }, 'ARGUMENT_TOO_LONG'],
      [{ argv: [], commandLine: '' }, 'ARGUMENT_INVALID'],
      [{ argv: ['x'], commandLine: 'fixture.exe' }, 'ARGUMENT_INVALID'],
      [{ argv: [], commandLine: 'fixture.exe\0' }, 'ARGUMENT_NUL'],
    ] as const) {
      expect(() => nativeLaunchCommand(config, 'win32')).toThrow(
        expect.objectContaining({ code }),
      );
    }
    expect(() =>
      nativeLaunchCommand({ argv: [], commandLine: 'fixture.exe' }, 'linux'),
    ).toThrow(expect.objectContaining({ code: 'CAPABILITY_UNAVAILABLE' }));
  });
});

describe('I45 cached native owner observation', () => {
  it('reads detached owner and endpoint observations without loading or invoking native services', () => {
    const effects = vi.fn(() => {
      throw new Error('diagnostic read invoked a native service');
    });
    const backend = new NativeProcessBackend({
      owner,
      root: path.resolve('unavailable-diagnostic-bundle'),
      bootstrap: fakeBootstrap('native-worker', {
        claim: effects,
        start: effects,
        revoke: effects,
        snapshot: effects,
        close: effects,
        subscribe: effects,
        monotonicMillis: effects,
      }),
    });
    const expected = {
      available: true,
      value: {
        owner: { sessionId: owner.sessionId, generation: owner.generation },
        state: 'not-started',
        incarnation: null,
        cleanupScope: null,
        cleanupCertainty: null,
        cleanupRequested: false,
        cleanupProved: false,
      },
    };
    const row = backend.diagnosticNativeOwner();
    expect(row).toEqual(expected);
    if (!row.available) throw new Error('cached observation unavailable');
    (row.value.owner as { generation: number }).generation = 99;
    expect(backend.endpointIdentity.diagnosticNativeOwner?.()).toEqual(
      expected,
    );
    expect(
      backend.endpointIdentity.diagnosticNativeEndpoint?.({
        endpointId: 'unknown',
        scope: 'identity',
      }),
    ).toEqual({ available: false, reason: 'proof-unavailable' });
    expect(effects).not.toHaveBeenCalled();
    expect((backend as unknown as { bootstrap: unknown }).bootstrap).toBeNull();
  });

  it('stamps a valid release before an unsettled startup and retains exact late proof', async () => {
    const closedTokens: string[] = [];
    let releaseStart: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      releaseStart = resolve;
    });
    const bootstrap = fakeBootstrap('native-worker', {
      close: async (token) => {
        closedTokens.push(token);
        return ownershipSnapshot(PROVED_CLEANUP);
      },
      snapshot: () => ownershipSnapshot(PROVED_CLEANUP),
    });
    const backend = new NativeProcessBackend({ owner, bootstrap });
    const claim = backend.claim(
      owner,
      'diagnostic-start',
      'request',
      new AbortController().signal,
    );
    const internals = backend as unknown as {
      starting: boolean;
      workerToken: string | null;
      workerIncarnation: string | null;
      startPromise: Promise<void> | null;
    };
    internals.starting = true;
    internals.startPromise = gate.then(() => {
      internals.workerToken = 'diagnostic-token';
      internals.workerIncarnation = 'observed-incarnation';
      internals.starting = false;
    });
    const pending = backend.release(claim);
    expect(backend.diagnosticNativeOwner()).toMatchObject({
      available: true,
      value: {
        state: 'starting',
        cleanupRequested: true,
        cleanupProved: false,
      },
    });
    expect(closedTokens).toEqual([]);
    releaseStart();
    await expect(pending).resolves.toMatchObject({
      complete: true,
      certainty: 'proved',
    });
    expect(closedTokens).toEqual(['diagnostic-token']);
    expect(backend.diagnosticNativeOwner()).toMatchObject({
      available: true,
      value: {
        state: 'retired',
        incarnation: 'observed-incarnation',
        cleanupRequested: true,
        cleanupProved: true,
      },
    });
    await backend.release(claim);
    expect(closedTokens).toEqual(['diagnostic-token']);
  });
});

it('routes a pipe error carried in the control payload without failing other owners', () => {
  const backend = new NativeProcessBackend({ owner });
  const routed: Frame[] = [];
  let failed = 0;
  const internal = backend as unknown as {
    pipeAdapter: {
      ownsNumber(number: number): boolean;
      onControl(frame: Frame): void;
      workerFailed(): void;
    };
    onControlFrame(frame: Frame): void;
  };
  internal.pipeAdapter = {
    ownsNumber: (number) => number === 7,
    onControl: (frame) => {
      routed.push(frame);
    },
    workerFailed: () => {
      failed++;
    },
  };
  const payload = Buffer.from(
    JSON.stringify({
      code: 'STREAM_OFFSET_MISMATCH',
      message: 'bad offset',
      streamNumber: 7,
    }),
  );
  const frame: Frame = {
    header: {
      frameType: FRAME_TYPE.ERROR,
      direction: 'out',
      streamNumber: 0,
      byteOffset: 0,
      payloadLength: payload.length,
      incarnationEpoch: 1,
    },
    payload,
  };
  internal.onControlFrame(frame);
  expect(routed).toEqual([frame]);
  expect(failed).toBe(0);
});

const reserveAck = (overrides: Record<string, unknown> = {}) => ({
  operationId: 'op',
  reservationId: 7,
  workerIncarnation: 'inc',
  streams: { stdin: 3, stdout: 1, stderr: 2 },
  outputCredit: {
    stdout: { producerBufferedBytes: 65_536, maxBatchBytes: 65_536 },
    stderr: { producerBufferedBytes: 65_536, maxBatchBytes: 65_536 },
  },
  ...overrides,
});

const reserveInput = {
  operationId: 'op',
  workerIncarnation: 'inc',
  wantsStdin: true,
  dataFrameMax: 262_144,
  socketHighWaterMark: 16_384,
};

const fakeBootstrap = (
  kind: string,
  overrides: Partial<OwnershipBootstrap> = {},
): OwnershipBootstrap =>
  ({
    kind: 'native',
    build: {
      version: '0.26.0',
      target: 'win32',
      arch: 'x64',
      targetTriple: 'x86_64-pc-windows-msvc',
      nodeApiFloor: 8,
    },
    manifest: {
      target: 'win32',
      arch: 'x64',
      nodeApiFloor: 8,
      buildVersion: '0.26.0',
      protocolVersion: '1.0',
      addon: { file: 'ownership.node', sha256: 'a'.repeat(64) },
      worker: { file: 'node-repl-io-worker.exe', sha256: 'b'.repeat(64), kind },
      runtime: { msvc: 'dynamic' },
    },
    workerPath: path.resolve('missing-worker.exe'),
    claim: () => ({ ok: false, code: 'NATIVE_ERROR', message: 'unused' }),
    start: () => ({ ok: false, code: 'NATIVE_ERROR', message: 'unused' }),
    revoke: () => null,
    snapshot: () => null,
    close: () => null,
    subscribe: () => () => undefined,
    stats: () => ({
      activeEntries: 0,
      pendingLaunches: 0,
      nativeUsers: 0,
      intake: true,
    }),
    monotonicMillis: () => 1,
    ...overrides,
  }) as unknown as OwnershipBootstrap;

const ownershipSnapshot = (
  cleanup: OwnershipSnapshot['cleanup'],
): OwnershipSnapshot => ({
  token: 'token',
  version: 1,
  state: 'closed',
  revoked: false,
  closing: false,
  transition: 'closed',
  owner: {
    hostId: 'host',
    brokerInstance: 'broker',
    sessionId: 'session',
    generation: 3,
  },
  workerIncarnation: 'inc',
  incarnationEpoch: 1,
  workerPid: 10,
  outerJobActiveProcesses: 0,
  operationChildPid: null,
  contained: true,
  handshake: null,
  error: null,
  cleanup,
});

const PROVED_CLEANUP = {
  termination: 'observed' as const,
  jobEmptiness: 'empty' as const,
  pendingIo: 'none' as const,
  finalization: 'complete' as const,
  certainty: 'proved' as const,
};

it('requires an explicit raw-line feature on the provisioned bundle before starting a worker', async () => {
  const bootstrap = fakeBootstrap('native-worker');
  const backend = new NativeProcessBackend({ owner, bootstrap });
  expect(backend.capabilities().rawCommandLine).toBe(false);
  const controller = new AbortController();
  const claim = backend.claim(owner, 'op', 'request', controller.signal);
  const config: CapturedProcessConfig = {
    owner,
    configVersion: 1,
    program: process.execPath,
    argv: [],
    commandLine: 'fixture.exe',
    cwd: process.cwd(),
    env: {},
    stdin: 'closed',
    output: { capture: 'discard' },
    limits: createDefaultLimits(),
  };
  await expect(backend.allocateStreams(claim, config)).rejects.toMatchObject({
    code: 'CAPABILITY_UNAVAILABLE',
  });
  expect(bootstrap.stats().activeEntries).toBe(0);
  const capable = fakeBootstrap('native-worker');
  capable.manifest.worker.rawCommandLine = true;
  expect(
    new NativeProcessBackend({ owner, bootstrap: capable }).capabilities()
      .rawCommandLine,
  ).toBe(true);
});

async function waitUntil(
  predicate: () => boolean,
  timeoutMs = 1_000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) {
      throw new Error('condition was not met in time');
    }
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

describe('native process backend adapter', () => {
  it('claims byte spawn only from a product worker manifest', () => {
    expect(productWorkerEligible({ worker: { kind: 'native-worker' } })).toBe(
      true,
    );
    expect(productWorkerEligible({ worker: { kind: 'dev-fixture' } })).toBe(
      false,
    );
    expect(productWorkerEligible({ worker: {} })).toBe(false);
    expect(productWorkerEligible({})).toBe(false);
  });

  it('requires the exact captured owner', () => {
    expect(sameOwner(owner, { ...owner })).toBe(true);
    expect(sameOwner(owner, { ...owner, generation: 4 })).toBe(false);
    expect(sameOwner(owner, { ...owner, sessionId: 'other' })).toBe(false);
    expect(sameOwner(owner, { ...owner, brokerInstance: 'other' })).toBe(false);
    expect(sameOwner(owner, { ...owner, hostId: 'other' })).toBe(false);
  });

  it('validates a reserve acknowledgement exactly', () => {
    const good = validateReserveAck(reserveAck(), reserveInput);
    expect(good.ok).toBe(true);
    if (good.ok) {
      expect(good.value.reservationId).toBe(7);
      expect(good.value.streamIds).toEqual({ stdin: 3, stdout: 1, stderr: 2 });
      // The socket readable buffer and one in-flight frame are charged too.
      expect(good.value.outputCredit.stdout.producerBufferedBytes).toBe(
        65_536 + 16_384 + 65_536,
      );
      expect(good.value.outputCredit.stdout.maxBatchBytes).toBe(65_536);
    }
  });

  it('preserves a refused reference capability before requiring stream fields', () => {
    expect(
      validateReserveAck(
        {
          accepted: false,
          error: {
            code: 'CAPABILITY_UNAVAILABLE',
            message: 'Reference transport unavailable.',
          },
        },
        { ...reserveInput, referenceBufferBytes: 4096 },
      ),
    ).toMatchObject({
      ok: false,
      error: { code: 'CAPABILITY_UNAVAILABLE', phase: 'launch' },
    });
  });

  it('preserves the retryable flag of a worker rejection', () => {
    const refused = validateReserveAck(
      {
        accepted: false,
        error: {
          code: 'NATIVE_ERROR',
          phase: 'launch',
          message: 'the worker is draining',
          retryable: true,
          certainty: 'uncertain',
        },
      },
      reserveInput,
    );
    expect(refused.ok).toBe(false);
    if (!refused.ok) {
      expect(refused.error).toMatchObject({
        code: 'NATIVE_ERROR',
        phase: 'launch',
        message: 'the worker is draining',
        retryable: true,
      });
    }
    const malformed = validateReserveAck(
      {
        accepted: false,
        error: {
          code: 'NATIVE_ERROR',
          message: 'retryable must be a boolean',
          retryable: 'yes',
        },
      },
      reserveInput,
    );
    expect(malformed.ok).toBe(false);
    if (!malformed.ok) expect(malformed.error.retryable).toBe(false);
  });

  it('requires reference support in the paired worker manifest', () => {
    const bootstrap = fakeBootstrap('native-worker');
    expect(
      new NativeProcessBackend({
        owner,
        bootstrap,
        bytePath: 'node-reference',
      }).capabilities().byteSpawn,
    ).toBe(false);
    const supported = {
      ...bootstrap,
      manifest: {
        ...bootstrap.manifest,
        worker: {
          ...bootstrap.manifest.worker,
          bytePaths: ['rust', 'node-reference'] as Array<
            'rust' | 'node-reference'
          >,
        },
      },
    };
    expect(
      new NativeProcessBackend({
        owner,
        bootstrap: supported,
        bytePath: 'node-reference',
      }).capabilities().byteSpawn,
    ).toBe(true);
  });

  it('rejects a mismatched operation, incarnation or stdin shape', () => {
    for (const ack of [
      reserveAck({ operationId: 'other' }),
      reserveAck({ workerIncarnation: 'other' }),
      reserveAck({ streams: { stdin: null, stdout: 1, stderr: 2 } }),
      reserveAck({ streams: { stdin: 0, stdout: 1, stderr: 2 } }),
    ]) {
      const result = validateReserveAck(ack, reserveInput);
      expect(result.ok).toBe(false);
    }
    const noStdinWanted = validateReserveAck(
      reserveAck({ streams: { stdin: null, stdout: 1, stderr: 2 } }),
      { ...reserveInput, wantsStdin: false },
    );
    expect(noStdinWanted.ok).toBe(true);
  });

  it('charges the reference read buffer once and rejects a transport mismatch', () => {
    const ack = reserveAck({
      transport: 'named-pipe',
      outputCredit: undefined,
      stdio: {
        stdin: String.raw`\\.\pipe\ref-in`,
        stdout: String.raw`\\.\pipe\ref-out`,
        stderr: String.raw`\\.\pipe\ref-err`,
      },
    });
    const selected = validateReserveAck(ack, {
      ...reserveInput,
      referenceBufferBytes: 4096,
    });
    expect(selected.ok).toBe(true);
    if (selected.ok) {
      expect(selected.value.outputCredit.stdout).toEqual({
        producerBufferedBytes: 0,
        maxBatchBytes: 4096,
      });
      expect(selected.value.referencePipes?.stdin).toBe(
        String.raw`\\.\pipe\ref-in`,
      );
    }
    expect(validateReserveAck(ack, reserveInput).ok).toBe(false);
    expect(
      validateReserveAck(reserveAck(), {
        ...reserveInput,
        referenceBufferBytes: 4096,
      }).ok,
    ).toBe(false);
  });

  it('rejects duplicate stream numbers and invalid output credit', () => {
    for (const ack of [
      reserveAck({ streams: { stdin: 1, stdout: 1, stderr: 2 } }),
      reserveAck({ streams: { stdin: 3, stdout: 2, stderr: 2 } }),
      reserveAck({ reservationId: 0 }),
      reserveAck({ reservationId: 1.5 }),
      reserveAck({ outputCredit: undefined }),
      reserveAck({
        outputCredit: {
          stdout: { producerBufferedBytes: 65_536, maxBatchBytes: 0 },
          stderr: { producerBufferedBytes: 65_536, maxBatchBytes: 65_536 },
        },
      }),
      reserveAck({
        outputCredit: {
          stdout: { producerBufferedBytes: 65_536, maxBatchBytes: 300_000 },
          stderr: { producerBufferedBytes: 65_536, maxBatchBytes: 65_536 },
        },
      }),
    ]) {
      expect(validateReserveAck(ack, reserveInput).ok).toBe(false);
    }
  });

  it('maps cleanup facts without fabricating proof', () => {
    expect(
      mapCleanupFacts(
        { jobEmptiness: 'empty', finalization: 'complete', pendingIo: 'none' },
        'op',
        'job',
      ),
    ).toEqual({
      scope: 'job',
      complete: true,
      certainty: 'proved',
      pending: [],
    });
    for (const cleanup of [
      null,
      undefined,
      {},
      { jobEmptiness: 'active', finalization: 'complete', pendingIo: 'none' },
      { jobEmptiness: 'empty', finalization: 'pending', pendingIo: 'none' },
      { jobEmptiness: 'empty', finalization: 'complete', pendingIo: 'pending' },
    ]) {
      const facts = mapCleanupFacts(cleanup, 'op', 'job');
      expect(facts.complete).toBe(false);
      expect(facts.certainty).toBe('uncertain');
      expect(facts.pending).toEqual(['op']);
    }
  });

  it('reports the cleanup scope the producer or worker declared, never a fixed Job', () => {
    const proved = {
      jobEmptiness: 'empty',
      finalization: 'complete',
      pendingIo: 'none',
    };
    expect(mapCleanupFacts(proved, 'op', 'process-group').scope).toBe(
      'process-group',
    );
    expect(
      mapCleanupFacts({ ...proved, scope: 'cgroup' }, 'op', 'process-group')
        .scope,
    ).toBe('cgroup');
    expect(
      mapCleanupFacts(
        { ...proved, certainty: 'uncertain', scope: 'process-group' },
        'op',
        'job',
      ),
    ).toEqual({
      scope: 'process-group',
      complete: false,
      certainty: 'uncertain',
      pending: ['op'],
    });
    expect(mapCleanupFacts(null, 'op', 'process-group').scope).toBe(
      'process-group',
    );
    // An unknown declared scope is not adopted.
    expect(
      mapCleanupFacts({ ...proved, scope: 'container' }, 'op', 'job').scope,
    ).toBe('job');
  });

  it('accepts an injected binding without loading artifacts and keeps the product rule', () => {
    // The nonexistent root proves the injected binding is never re-loaded or
    // hashed; only the manifest rule is consulted.
    const product = new NativeProcessBackend({
      owner,
      root: path.resolve('nonexistent-native-root'),
      bootstrap: fakeBootstrap('native-worker'),
    });
    expect(product.capabilities().byteSpawn).toBe(true);
    expect(product.clock().nowMs()).toBe(1);
    const fixture = new NativeProcessBackend({
      owner,
      bootstrap: fakeBootstrap('worker-fixture'),
    });
    const refused = fixture.capabilities();
    expect(refused.byteSpawn).toBe(false);
    expect(String(refused.detail)).toContain('not a product worker');
    expect(() => fixture.clock()).toThrow();
  });

  it('releases a claim that never allocated without touching a worker', async () => {
    const backend = new NativeProcessBackend({
      owner,
      bootstrap: fakeBootstrap('native-worker'),
    });
    const claim = backend.claim(
      owner,
      'unallocated-1',
      'req-unallocated-1',
      new AbortController().signal,
    );
    // No worker was ever started; a control round trip here would throw.
    const facts = await backend.release(claim);
    expect(facts).toEqual({
      scope: hostScope,
      complete: true,
      certainty: 'proved',
      pending: [],
    });
  });

  it('keeps the native owner until cleanup is proved and retries the close', async () => {
    let mode: 'pending' | 'proved' = 'pending';
    let polls = 0;
    const bootstrap = fakeBootstrap('native-worker', {
      close: async () =>
        ownershipSnapshot(mode === 'proved' ? PROVED_CLEANUP : null),
      snapshot: () => {
        polls += 1;
        if (mode === 'pending') {
          throw new Error('outer cleanup is not confirmed yet');
        }
        return ownershipSnapshot(PROVED_CLEANUP);
      },
    });
    const backend = new NativeProcessBackend({ owner, bootstrap });
    const claim = backend.claim(
      owner,
      'retain-1',
      'req-retain-1',
      new AbortController().signal,
    );
    const internals = backend as unknown as {
      workerToken: string | null;
      epoch: number;
      workerIncarnation: string | null;
    };
    internals.workerToken = 'token-1';
    internals.epoch = 1;
    internals.workerIncarnation = 'inc-1';

    const first = await backend.release(claim);
    expect(first.complete).toBe(false);
    expect(first.certainty).toBe('uncertain');
    expect(first.pending).toEqual(['inc-1']);
    expect(internals.workerToken).toBe('token-1');
    expect(polls).toBeGreaterThan(0);

    // A different claim for the same operation cannot release this owner.
    const foreign = { ...claim };
    await expect(backend.release(foreign)).rejects.toMatchObject({
      code: 'OPERATION_NOT_OWNED',
    });

    mode = 'proved';
    const second = await backend.release(claim);
    expect(second).toEqual({
      scope: hostScope,
      complete: true,
      certainty: 'proved',
      pending: [],
    });
    expect(internals.workerToken).toBeNull();

    // Proved release is idempotent.
    await expect(backend.release(claim)).resolves.toEqual({
      scope: hostScope,
      complete: true,
      certainty: 'proved',
      pending: [],
    });
    // Only the exact completed object is idempotent; a copy is a foreign claim.
    await expect(backend.release({ ...claim })).rejects.toMatchObject({
      code: 'OPERATION_NOT_OWNED',
    });
  });

  it('proves a late close snapshot after a prune and never closes twice', async () => {
    let closeCalls = 0;
    let subscribes = 0;
    let unsubscribes = 0;
    let deliver: ((token: string, snapshot: OwnershipSnapshot) => void) | null =
      null;
    let resolveClose: (snapshot: OwnershipSnapshot) => void = () => undefined;
    let clock = 1_000;
    const closePromise = new Promise<OwnershipSnapshot>((resolve) => {
      resolveClose = resolve;
    });
    const bootstrap = fakeBootstrap('native-worker', {
      close: () => {
        closeCalls += 1;
        return closePromise;
      },
      // The token was pruned before the proof could be observed.
      snapshot: () => null,
      // Zero stats are not proof either.
      stats: () => ({
        activeEntries: 0,
        pendingLaunches: 0,
        nativeUsers: 0,
        intake: true,
      }),
      subscribe: (
        listener: (token: string, snapshot: OwnershipSnapshot) => void,
      ) => {
        subscribes += 1;
        deliver = listener;
        return () => {
          unsubscribes += 1;
        };
      },
      monotonicMillis: () => clock,
    });
    const backend = new NativeProcessBackend({ owner, bootstrap });
    const claim = backend.claim(
      owner,
      'prune-1',
      'req-prune-1',
      new AbortController().signal,
    );
    const internals = backend as unknown as {
      workerToken: string | null;
      epoch: number;
      workerIncarnation: string | null;
    };
    internals.workerToken = 'token-1';
    internals.epoch = 1;
    internals.workerIncarnation = 'inc-1';

    const firstRelease = backend.release(claim);
    await waitUntil(() => deliver !== null, 1_000);
    // Move past the observation deadline and resolve the immediate, non-proved
    // close snapshot: the poll must end without inferring anything from it.
    clock += 10_001;
    resolveClose(ownershipSnapshot(null));
    const first = await firstRelease;
    expect(first).toMatchObject({ complete: false, certainty: 'uncertain' });
    expect(internals.workerToken).toBe('token-1');
    expect(closeCalls).toBe(1);
    expect(subscribes).toBe(1);

    // The native side settles the same close later; the retained subscription
    // carries the proved snapshot even though the token is prunable now.
    deliver!('token-1', ownershipSnapshot(PROVED_CLEANUP));
    const second = await backend.release(claim);
    expect(second).toEqual({
      scope: hostScope,
      complete: true,
      certainty: 'proved',
      pending: [],
    });
    expect(closeCalls).toBe(1);
    expect(subscribes).toBe(1);
    expect(unsubscribes).toBe(1);
    expect(internals.workerToken).toBeNull();
  });

  it('retries a settled unproved close instead of caching its promise', async () => {
    let closeCalls = 0;
    let subscribes = 0;
    let clock = 1_000;
    const bootstrap = fakeBootstrap('native-worker', {
      close: async () => {
        closeCalls += 1;
        return closeCalls === 1
          ? ownershipSnapshot(null)
          : ownershipSnapshot(PROVED_CLEANUP);
      },
      snapshot: () => null,
      subscribe: () => {
        subscribes += 1;
        return () => undefined;
      },
      monotonicMillis: () => clock,
    });
    const backend = new NativeProcessBackend({ owner, bootstrap });
    const claim = backend.claim(
      owner,
      'settled-1',
      'req-settled-1',
      new AbortController().signal,
    );
    const internals = backend as unknown as {
      workerToken: string | null;
      epoch: number;
      workerIncarnation: string | null;
    };
    internals.workerToken = 'token-1';
    internals.epoch = 1;
    internals.workerIncarnation = 'inc-1';

    const firstRelease = backend.release(claim);
    await waitUntil(() => subscribes > 0, 1_000);
    // The first close settles without proof; end its observation window so the
    // attempt is not held open for the full deadline.
    clock += 10_001;
    const first = await firstRelease;
    expect(first).toMatchObject({ complete: false, certainty: 'uncertain' });

    // The settled attempt is discarded, so the retry asks the native side again.
    const second = await backend.release(claim);
    expect(second).toEqual({
      scope: hostScope,
      complete: true,
      certainty: 'proved',
      pending: [],
    });
    expect(closeCalls).toBe(2);
    expect(internals.workerToken).toBeNull();
  });

  it('retains a refused-start claim until its late close proof, within a bound', async () => {
    let closeCalls = 0;
    let subscribes = 0;
    let unsubscribes = 0;
    let deliver: ((token: string, snapshot: OwnershipSnapshot) => void) | null =
      null;
    let resolveClose: (snapshot: OwnershipSnapshot) => void = () => undefined;
    let clock = 1_000;
    const closePromise = new Promise<OwnershipSnapshot>((resolve) => {
      resolveClose = resolve;
    });
    const bootstrap = fakeBootstrap('native-worker', {
      claim: () => ({ ok: true, token: 'token-start-fail' }),
      start: () => ({
        ok: false,
        code: 'NATIVE_ERROR',
        message: 'start refused',
      }),
      close: () => {
        closeCalls += 1;
        return closePromise;
      },
      snapshot: () => null,
      subscribe: (
        listener: (token: string, snapshot: OwnershipSnapshot) => void,
      ) => {
        subscribes += 1;
        deliver = listener;
        return () => {
          unsubscribes += 1;
        };
      },
      monotonicMillis: () => clock,
    });
    const backend = new NativeProcessBackend({ owner, bootstrap });
    expect(backend.diagnosticNativeOwner()).toMatchObject({
      available: true,
      value: {
        state: 'not-started',
        cleanupRequested: false,
        cleanupProved: false,
      },
    });
    const claim = backend.claim(
      owner,
      'start-fail-1',
      'req-start-fail-1',
      new AbortController().signal,
    );
    const config: CapturedProcessConfig = {
      owner,
      configVersion: 1,
      program: process.execPath,
      argv: [],
      cwd: process.cwd(),
      env: {},
      stdin: 'closed',
      output: {},
      limits: createDefaultLimits(),
    };

    const startedAt = Date.now();
    const attempt = backend.allocateStreams(claim, config);
    await waitUntil(() => closeCalls > 0, 1_000);
    expect(backend.diagnosticNativeOwner()).toMatchObject({
      available: true,
      value: {
        state: 'starting',
        incarnation: null,
        cleanupRequested: true,
        cleanupProved: false,
      },
    });
    // A refused start must not hang on an unbounded raw close.
    clock += 10_001;
    resolveClose(ownershipSnapshot(null));
    await expect(attempt).rejects.toMatchObject({
      code: 'BACKEND_UNAVAILABLE',
    });
    expect(Date.now() - startedAt).toBeLessThan(2_000);

    const internals = backend as unknown as {
      workerToken: string | null;
      epoch: number;
      workerIncarnation: string | null;
    };
    expect(internals.workerToken).toBe('token-start-fail');
    expect(subscribes).toBe(1);
    expect(closeCalls).toBe(1);
    expect(backend.diagnosticNativeOwner()).toMatchObject({
      available: true,
      value: {
        state: 'owned',
        incarnation: null,
        cleanupRequested: true,
        cleanupProved: false,
      },
    });

    // The late proof reconciles the retained owner without a second close.
    deliver!('token-start-fail', ownershipSnapshot(PROVED_CLEANUP));
    expect(backend.diagnosticNativeOwner()).toMatchObject({
      available: true,
      value: { state: 'retired', cleanupRequested: true, cleanupProved: true },
    });
    const released = await backend.release(claim);
    expect(released).toEqual({
      scope: hostScope,
      complete: true,
      certainty: 'proved',
      pending: [],
    });
    expect(internals.workerToken).toBeNull();
    expect(closeCalls).toBe(1);
    expect(unsubscribes).toBe(1);
    expect(backend.diagnosticNativeOwner()).toMatchObject({
      available: true,
      value: { state: 'retired', cleanupRequested: true, cleanupProved: true },
    });
  });

  it('refuses a foreign claim on a backend that owns nothing', async () => {
    const backend = new NativeProcessBackend({
      owner,
      bootstrap: fakeBootstrap('native-worker'),
    });
    const foreign: LaunchClaim = {
      operationId: 'ghost-1',
      requestId: 'req-ghost-1',
      signal: new AbortController().signal,
      revoked: false,
      revoke: () => undefined,
    };
    await expect(backend.release(foreign)).rejects.toMatchObject({
      code: 'OPERATION_NOT_OWNED',
    });
    await expect(backend.cleanup(foreign)).resolves.toMatchObject({
      complete: false,
      certainty: 'uncertain',
    });
  });

  it('keeps one live claim per backend', () => {
    const backend = new NativeProcessBackend({
      owner,
      bootstrap: fakeBootstrap('native-worker'),
    });
    backend.claim(owner, 'only-1', 'req-only-1', new AbortController().signal);
    expect(() =>
      backend.claim(
        owner,
        'second-1',
        'req-second-1',
        new AbortController().signal,
      ),
    ).toThrowError(/already owns a live claim/);
  });

  it('waits for a blocked start before deciding it owns no native entry', async () => {
    const closedTokens: string[] = [];
    let releaseStart: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      releaseStart = resolve;
    });
    const bootstrap = fakeBootstrap('native-worker', {
      close: async (token) => {
        closedTokens.push(token);
        return ownershipSnapshot(PROVED_CLEANUP);
      },
      snapshot: () => ownershipSnapshot(PROVED_CLEANUP),
    });
    const backend = new NativeProcessBackend({ owner, bootstrap });
    const claim = backend.claim(
      owner,
      'blocked-start-1',
      'req-blocked-start-1',
      new AbortController().signal,
    );
    const internals = backend as unknown as {
      workerToken: string | null;
      startPromise: Promise<void> | null;
    };
    internals.startPromise = gate.then(() => {
      internals.workerToken = 'token-late';
    });
    const pending = backend.release(claim);
    releaseStart();
    const facts = await pending;
    // The start created an owner after release began; it must be closed, not
    // mistaken for an empty backend.
    expect(closedTokens).toEqual(['token-late']);
    expect(facts).toEqual({
      scope: hostScope,
      complete: true,
      certainty: 'proved',
      pending: [],
    });
  });

  it('finishes an allocated claim whose spawn never happened', async () => {
    const closedTokens: string[] = [];
    const bootstrap = fakeBootstrap('native-worker', {
      close: async (token) => {
        closedTokens.push(token);
        return ownershipSnapshot(PROVED_CLEANUP);
      },
      snapshot: () => ownershipSnapshot(PROVED_CLEANUP),
    });
    const backend = new NativeProcessBackend({ owner, bootstrap });
    const claim = backend.claim(
      owner,
      'allocated-1',
      'req-allocated-1',
      new AbortController().signal,
    );
    const internals = backend as unknown as {
      workerToken: string | null;
      workerIncarnation: string | null;
      reservations: Map<string, unknown>;
      operations: Map<string, unknown>;
    };
    internals.workerToken = 'token-alloc';
    internals.workerIncarnation = 'inc-alloc';
    internals.reservations.set('allocated-1', {
      reservationId: 1,
      streamIds: { stdin: null, stdout: 1, stderr: 2 },
    });
    (claim as unknown as { stage: string }).stage = 'allocated';

    const facts = await backend.release(claim);
    expect(facts).toEqual({
      scope: hostScope,
      complete: true,
      certainty: 'proved',
      pending: [],
    });
    expect(closedTokens).toEqual(['token-alloc']);
    expect(internals.reservations.size).toBe(0);
  });

  it('proves outer cleanup only from a complete ownership snapshot', () => {
    const snapshot = ownershipSnapshot;
    const proved = PROVED_CLEANUP;
    expect(provedOuterCleanup(snapshot(proved))).toBe(true);
    expect(provedOuterCleanup(null)).toBe(false);
    expect(provedOuterCleanup(snapshot(null))).toBe(false);
    for (const cleanup of [
      { ...proved, certainty: 'pending' as const },
      { ...proved, certainty: 'uncertain' as const },
      { ...proved, jobEmptiness: 'active' as const },
      { ...proved, pendingIo: 'pending' as const },
      { ...proved, finalization: 'pending' as const },
    ]) {
      expect(provedOuterCleanup(snapshot(cleanup))).toBe(false);
    }
  });

  it('reports an interrupted end at the acknowledged prefix, never a guessed tail', () => {
    const fence = new OutputFence(1);
    fence.begin();
    expect(fence.settle(40, 100, null, 0)).toEqual([]);
    expect(interruptedOutput(fence, false)).toEqual([
      { kind: 'forced-close', observedOffset: 40, cause: 'stream-reset' },
    ]);
    // A direction that already reported its end is never closed twice.
    expect(interruptedOutput(fence, true)).toEqual([]);
  });

  it('advances only the accepted prefix and acknowledges partial frames', () => {
    const fence = new OutputFence(1);
    fence.begin();
    // A partial acceptance advances by exactly the accepted prefix.
    const events = fence.settle(40, 100, null, 0);
    expect(fence.acknowledged).toBe(40);
    expect(events).toEqual([]);
    fence.begin();
    fence.settle(60, 60, null, 0);
    expect(fence.acknowledged).toBe(100);
  });

  it('holds EOF that arrives before any DATA on the second connection', () => {
    const fence = new OutputFence(1);
    // Control EOF may beat the data connection; hold it, do not infer loss.
    expect(fence.eof(100, 0, 1_000)).toEqual([]);
    expect(fence.settled).toBe(false);
    fence.begin();
    expect(fence.settle(100, 100, null, 10)).toEqual([
      { kind: 'eof', finalOffset: 100 },
    ]);
    expect(fence.settled).toBe(true);
  });

  it('holds EOF until accepted callbacks settle', () => {
    const fence = new OutputFence(1);
    fence.begin();
    expect(fence.eof(100, 0, 1_000)).toEqual([]);
    // Data arrives and is fully accepted, but the callback is still in flight.
    const settled = fence.settle(100, 100, null, 0);
    expect(settled).toEqual([{ kind: 'eof', finalOffset: 100 }]);
  });

  it('completes EOF after a partial ACK and the exact suffix', () => {
    const fence = new OutputFence(1);
    expect(fence.eof(100, 0, 1_000)).toEqual([]);
    fence.begin();
    expect(fence.settle(40, 100, null, 0)).toEqual([]);
    fence.begin();
    expect(fence.settle(60, 60, null, 10)).toEqual([
      { kind: 'eof', finalOffset: 100 },
    ]);
  });

  it('decides a pending EOF at the explicit drain deadline only', () => {
    const fence = new OutputFence(1);
    fence.begin();
    expect(fence.eof(100, 0, 1_000)).toEqual([]);
    // Half the bytes accepted; an empty callback queue must not imply loss.
    expect(fence.settle(40, 100, null, 0)).toEqual([]);
    expect(fence.maybeEmitEof(999)).toEqual([]);
    const events = fence.maybeEmitEof(1_000);
    expect(events[0]).toMatchObject({ kind: 'failure' });
    expect(events[1]).toEqual({
      kind: 'forced-close',
      observedOffset: 40,
      cause: 'stream-reset',
    });
  });

  it('decides a pending EOF when the data channel actually closes', () => {
    const fence = new OutputFence(1);
    fence.begin();
    expect(fence.eof(100, 0, 1_000)).toEqual([]);
    fence.settle(40, 100, null, 0);
    const events = fence.noteDataClosed(10);
    expect(events[1]).toEqual({
      kind: 'forced-close',
      observedOffset: 40,
      cause: 'stream-reset',
    });
  });

  it('reports a rejected suffix explicitly at EOF', () => {
    const fence = new OutputFence(1);
    fence.begin();
    const failure = fence.settle(
      0,
      100,
      {
        code: 'STREAM_GAP',
        phase: 'read',
        message: 'sink refused the frame',
        retryable: false,
      },
      0,
    );
    expect(failure.map((event) => event.kind)).toEqual(['failure', 'failure']);
    expect(fence.acknowledged).toBe(0);
    expect(fence.eof(0, 0, 1_000)).toEqual([{ kind: 'eof', finalOffset: 0 }]);
  });

  it('rejects EOF behind the acknowledged prefix', () => {
    const fence = new OutputFence(1);
    fence.begin();
    fence.settle(50, 50, null, 0);
    expect(fence.eof(40, 0, 1_000)[0]).toMatchObject({ kind: 'failure' });
  });
});

// ---- I34 pipeline adapter (simulated worker frames; no native launch) ------

const pipelineConfig = (
  overrides: Partial<PipelineLaunchConfig> = {},
): PipelineLaunchConfig => ({
  owner,
  configVersion: 1,
  stages: [
    {
      index: 0,
      program: 'stage-a.exe',
      argv: ['--one'],
      cwd: 'C:\\one',
      env: { A: '1' },
      stderr: {},
      deadlineNativeMs: null,
    },
    {
      index: 1,
      program: 'stage-b.exe',
      argv: [],
      cwd: 'C:\\two',
      env: { B: '2' },
      stderr: {},
      deadlineNativeMs: null,
    },
  ],
  stdin: 'pipe',
  output: {},
  limits: createDefaultLimits(),
  ...overrides,
});

const pipelineReserveAck = (
  stageDeadlines = false,
  consumer = false,
  stageCount = 2,
) => {
  const stages = Array.from({ length: stageCount }, (_unused, index) => ({
    index,
    stdin: 10 + 3 * index,
    stdout: 11 + 3 * index,
    stderr: 12 + 3 * index,
  }));
  const first = stages[0]!;
  const last = stages[stageCount - 1]!;
  return {
    accepted: true,
    operationId: 'op',
    reservationId: 7,
    workerIncarnation: 'inc',
    ...(stageDeadlines ? { pipelineStageDeadlines: 1 } : {}),
    ...(consumer ? { pipelineConsumerRelay: 1 } : {}),
    graph: { kind: 'pipeline', stages },
    streams: { stdin: first.stdin, stdout: last.stdout, stderr: first.stderr },
    outputCredit: {
      stdout: { producerBufferedBytes: 65_536, maxBatchBytes: 65_536 },
      stderr: stages.map((stage) => ({
        stageIndex: stage.index,
        producerBufferedBytes: 65_536,
        maxBatchBytes: 65_536,
      })),
    },
  };
};

const cleanupMessage = (requestId: string) => ({
  v: 1,
  epoch: 1,
  kind: 'cleanup',
  requestId,
  operationId: 'op',
  cleanup: {
    termination: 'observed',
    jobEmptiness: 'empty',
    pendingIo: 'none',
    finalization: 'complete',
    certainty: 'proved',
  },
});

function pipelineHarness(
  clock: () => number = () => 1,
  stageDeadlines = false,
  consumer = false,
  stageCount = 2,
) {
  const bootstrap = fakeBootstrap('native-worker', { monotonicMillis: clock });
  bootstrap.manifest.worker.pipeline = true;
  if (stageDeadlines) bootstrap.manifest.worker.pipelineStageDeadlines = 1;
  if (consumer) bootstrap.manifest.worker.pipelineConsumerRelay = 1;
  const backend = new NativeProcessBackend({ owner, bootstrap });
  const sent: Array<{ kind: string; payload: Record<string, unknown> }> = [];
  const internals = backend as unknown as {
    startPromise: Promise<void> | null;
    workerIncarnation: string | null;
    epoch: number;
    control: unknown;
    data: unknown;
    onStatus(payload: Buffer): void;
    onControlFrame(frame: Frame): void;
    onDataFrame(frame: Frame): void;
    operations: Map<string, unknown>;
    reservations: Map<string, unknown>;
    settle(id: string, message: Record<string, unknown>): void;
    failAll(reason: Record<string, unknown>, role?: 'control' | 'data'): void;
    reservationOwnsNumber(number: number): boolean;
  };
  internals.startPromise = Promise.resolve();
  internals.workerIncarnation = 'inc';
  internals.epoch = 1;
  internals.data = { readableHighWaterMark: 16_384, close() {} };
  let syncReplies = false;
  let failSpawnWrites = false;
  let queryReply: Record<string, unknown> | null = null;
  let releaseReply: Record<string, unknown> | null = null;
  const replies = new Map<string, Record<string, unknown>>([
    ['reserve', pipelineReserveAck(stageDeadlines, consumer, stageCount)],
    [
      'spawn-pipeline',
      {
        accepted: true,
        stages: Array.from({ length: stageCount }, (_unused, index) => ({
          index,
          state: 'launched',
          error: null,
        })),
      },
    ],
  ]);
  internals.control = {
    readableHighWaterMark: 16_384,
    writableLength: 0,
    close() {},
    write: (
      _type: number,
      _direction: string,
      _stream: number,
      _offset: number,
      payload: Buffer,
    ) => {
      const message = JSON.parse(payload.toString('utf8')) as Record<
        string,
        unknown
      > & {
        kind?: string;
        requestId?: string;
      };
      sent.push({ kind: String(message.kind), payload: message });
      if (message.kind === 'spawn-pipeline' && failSpawnWrites) {
        throw new Error('control transport lost');
      }
      if (message.kind === 'release' && typeof message.requestId === 'string') {
        const requestId = message.requestId;
        const reply = releaseReply ?? cleanupMessage(requestId);
        queueMicrotask(() =>
          internals.onStatus(
            Buffer.from(
              JSON.stringify({ ...reply, operationId: 'op', requestId }),
            ),
          ),
        );
        return;
      }
      if (message.kind === 'cleanup-query') {
        const reply = queryReply ?? {
          ...cleanupMessage('query'),
          requestId: undefined,
        };
        queueMicrotask(() =>
          internals.onStatus(
            Buffer.from(JSON.stringify({ ...reply, operationId: 'op' })),
          ),
        );
        return;
      }
      const reply = replies.get(String(message.kind));
      if (reply !== undefined && typeof message.requestId === 'string') {
        const requestId = message.requestId;
        const send = () =>
          internals.settle(requestId, {
            ...reply,
            operationId: 'op',
            requestId,
          });
        if (syncReplies) send();
        else queueMicrotask(send);
      }
    },
  };
  return {
    backend,
    sent,
    replies,
    internals,
    setSyncReplies(value: boolean) {
      syncReplies = value;
    },
    setFailSpawnWrites(value: boolean) {
      failSpawnWrites = value;
    },
    setQueryReply(reply: Record<string, unknown> | null) {
      queryReply = reply;
    },
    setReleaseReply(reply: Record<string, unknown> | null) {
      releaseReply = reply;
    },
  };
}

// A byte launch rides the same control plumbing: any reply is settled by its
// request id. Only the two acknowledgements the byte path needs differ.
function byteHarness() {
  const harness = pipelineHarness();
  harness.replies.set('reserve', reserveAck());
  harness.replies.set('spawn', {
    accepted: true,
    streams: { stdin: 3, stdout: 1, stderr: 2 },
  });
  return harness;
}

function byteConfig(): CapturedProcessConfig {
  return {
    owner,
    configVersion: 1,
    program: process.execPath,
    argv: [],
    cwd: process.cwd(),
    env: {},
    stdin: 'pipe',
    output: { capture: 'discard' },
    limits: createDefaultLimits(),
  };
}

async function spawnedByte(hello?: Record<string, unknown>) {
  const harness = byteHarness();
  if (hello !== undefined) {
    (
      harness.backend as unknown as { validateHello(row: unknown): void }
    ).validateHello(hello);
  }
  const claim = harness.backend.claim(
    owner,
    'op',
    'request',
    new AbortController().signal,
  );
  const config = byteConfig();
  const allocation = await harness.backend.allocateStreams(claim, config);
  const exits: ProcessExitFact[] = [];
  const failures: OperationError[] = [];
  await harness.backend.spawn({
    claim,
    config,
    streams: allocation,
    input: { maxWriteBytes: 65_536, highWaterMark: 65_536, overshoot: 0 },
    deadlineNativeMs: 10_000,
    onOutput: async () => ({ acceptedBytes: 0, error: null }),
    onProducerEnd: () => undefined,
    onExit: (fact) => exits.push(fact),
    onDeadline: () => undefined,
    onCleanup: () => undefined,
    onFailure: (reason) => failures.push(reason),
  });
  return { harness, claim, exits, failures };
}

describe('byte exit facts from the native worker', () => {
  it.each(['job', 'process-group'])(
    'retains a started byte channel until its exact release proof (%s)',
    async (scope) => {
      const run = await spawnedByte({
        ...owner,
        incarnationEpoch: 1,
        protocolVersion: '1.0',
        cleanup: { scope },
      });
      run.harness.setReleaseReply({
        v: 1,
        epoch: 1,
        kind: 'cleanup',
        operationId: 'op',
        found: true,
        cleanup: {
          termination: 'requested',
          jobEmptiness: 'active',
          pendingIo: 'pending',
          finalization: 'pending',
          certainty: 'uncertain',
        },
      });
      const pending = await run.harness.backend.release(run.claim);
      expect(pending).toMatchObject({
        scope,
        complete: false,
        certainty: 'uncertain',
        pending: ['op'],
      });
      expect(run.harness.internals.operations.has('op')).toBe(true);
      expect(run.harness.internals.reservations.has('op')).toBe(true);

      run.harness.setReleaseReply({
        v: 1,
        epoch: 1,
        kind: 'cleanup',
        operationId: 'op',
        cleanup: {
          termination: 'observed',
          jobEmptiness: 'empty',
          pendingIo: 'none',
          finalization: 'complete',
          certainty: 'proved',
        },
      });
      const released = await run.harness.backend.release(run.claim);
      expect(released).toMatchObject({
        scope,
        complete: true,
        certainty: 'proved',
      });
      expect(run.harness.internals.operations.has('op')).toBe(false);
      expect(run.harness.internals.reservations.has('op')).toBe(false);
    },
  );

  it('reports a signalled exit with its POSIX name and core bit', async () => {
    const run = await spawnedByte();
    run.harness.internals.onStatus(
      Buffer.from(
        JSON.stringify({
          v: 1,
          kind: 'exit',
          operationId: 'op',
          exitCode: null,
          signal: 'SIGKILL',
          coreDump: true,
          atNativeMs: 20,
        }),
      ),
    );
    expect(run.failures).toEqual([]);
    expect(run.exits).toEqual([
      {
        exitCode: null,
        signal: 'SIGKILL',
        coreDump: true,
        atNativeMs: 20,
        certainty: 'proved',
      },
    ]);
  });

  it('keeps a Windows exit frame as a clean fact with no core bit', async () => {
    const run = await spawnedByte();
    run.harness.internals.onStatus(
      Buffer.from(
        JSON.stringify({
          v: 1,
          epoch: 1,
          kind: 'exit',
          operationId: 'op',
          exitCode: 0,
          terminated: false,
          atNativeMs: 20,
        }),
      ),
    );
    expect(run.failures).toEqual([]);
    expect(run.exits).toHaveLength(1);
    expect(run.exits[0]).toEqual({
      exitCode: 0,
      signal: null,
      atNativeMs: 20,
      certainty: 'proved',
    });
    expect('coreDump' in run.exits[0]!).toBe(false);
  });

  it('bounds the spawn frame by the limits the worker declared', async () => {
    const run = await spawnedByte({
      hostId: owner.hostId,
      brokerInstance: owner.brokerInstance,
      sessionId: owner.sessionId,
      generation: owner.generation,
      incarnationEpoch: 1,
      protocolVersion: '1.0',
      platform: { os: 'windows', arch: 'x64', osBuild: '' },
      build: { version: '0.26.0', targetTriple: 'x86_64-pc-windows-msvc' },
      limits: {
        bytes: { dataFrameMax: 1024, dataChunk: 2048, queuedPerStream: 4096 },
      },
    });
    const spawn = run.harness.sent.find((frame) => frame.kind === 'spawn');
    // The broker never asks the worker for a bound the worker did not declare.
    expect(spawn?.payload['limits']).toEqual({
      dataFrameMax: 1024,
      chunkBytes: 2048,
      queuedBytesPerStream: 4096,
      control: { queueMaxBytes: 4_194_304, priorityReserveBytes: 262_144 },
    });
  });

  it('carries the worker-declared control-queue bounds in the spawn frame', async () => {
    const run = await spawnedByte({
      hostId: owner.hostId,
      brokerInstance: owner.brokerInstance,
      sessionId: owner.sessionId,
      generation: owner.generation,
      incarnationEpoch: 1,
      protocolVersion: '1.0',
      platform: { os: 'windows', arch: 'x64', osBuild: '' },
      build: { version: '0.26.0', targetTriple: 'x86_64-pc-windows-msvc' },
      limits: {
        control: { queueMaxBytes: 589_824, priorityReserveBytes: 65_536 },
      },
    });
    const spawn = run.harness.sent.find((frame) => frame.kind === 'spawn');
    // The writer enforces exactly this pair; the broker never widens past it.
    expect(spawn?.payload['limits']).toEqual({
      dataFrameMax: 262_144,
      chunkBytes: 65_536,
      queuedBytesPerStream: 4_194_304,
      control: { queueMaxBytes: 589_824, priorityReserveBytes: 65_536 },
    });
  });

  it('fails the channel on a pre-migration exit frame', async () => {
    const run = await spawnedByte();
    run.harness.internals.onStatus(
      Buffer.from(
        JSON.stringify({
          v: 1,
          kind: 'exit',
          operationId: 'op',
          exited: { code: 0 },
        }),
      ),
    );
    expect(run.exits).toEqual([]);
    expect(run.failures.map((failure) => failure.code)).toEqual([
      'PROTOCOL_VIOLATION',
    ]);
  });
});

const dataFrame = (
  streamNumber: number,
  byteOffset: number,
  text: string,
): Frame => ({
  header: {
    frameType: FRAME_TYPE.DATA,
    direction: 'out',
    streamNumber,
    byteOffset,
    payloadLength: Buffer.byteLength(text),
    incarnationEpoch: 1,
  },
  payload: Buffer.from(text),
});

const eofFrame = (streamNumber: number, byteOffset: number): Frame => ({
  header: {
    frameType: FRAME_TYPE.EOF,
    direction: 'out',
    streamNumber,
    byteOffset,
    payloadLength: 0,
    incarnationEpoch: 1,
  },
  payload: Buffer.alloc(0),
});

const gapFrame = (
  streamNumber: number,
  direction: 'in' | 'out',
  from: number,
  to: number,
  cause: string,
): Frame => ({
  header: {
    frameType: FRAME_TYPE.GAP,
    direction: 'out',
    streamNumber,
    byteOffset: 0,
    payloadLength: 0,
    incarnationEpoch: 1,
  },
  payload: Buffer.from(
    JSON.stringify({
      v: 1,
      epoch: 1,
      kind: 'gap',
      operationId: 'op',
      streamNumber,
      direction,
      from,
      to,
      cause,
    }),
  ),
});

async function allocatePipeline(
  harness: ReturnType<typeof pipelineHarness>,
  config: PipelineLaunchConfig = pipelineConfig(),
): Promise<{
  claim: LaunchClaim;
  allocation: Awaited<
    ReturnType<NativeProcessBackend['allocatePipelineStreams']>
  >;
}> {
  const claim = harness.backend.claim(
    owner,
    'op',
    'request',
    new AbortController().signal,
  );
  const allocation = await harness.backend.allocatePipelineStreams!(
    claim,
    config,
  );
  return { claim, allocation };
}

async function spawned(
  harness: ReturnType<typeof pipelineHarness>,
  onOutput: (
    stream: number,
    batch: {
      bytes: Uint8Array;
      observation: {
        utcMilliseconds: number;
        utcOffsetMinutes: number;
      } | null;
    },
  ) => Promise<{ acceptedBytes: number; error: null }>,
  config: PipelineLaunchConfig = pipelineConfig(),
) {
  const { claim, allocation } = await allocatePipeline(harness, config);
  const ends: Array<{ stream: number; offset: number; kind: string }> = [];
  const failures: string[] = [];
  const deadlines: PipelineDeadlineFact[] = [];
  const exits: PipelineStageExitFact[] = [];
  const cleanups: unknown[] = [];
  const consumer: PipelineConsumerFact[] = [];
  const finalExits: Array<{ exitCode: number | null; atNativeMs: number }> = [];
  await harness.backend.spawnPipeline!({
    claim,
    config,
    streams: allocation,
    input: { maxWriteBytes: 65_536, highWaterMark: 65_536, overshoot: 0 },
    deadlineNativeMs: 10_000,
    onOutput,
    onProducerEnd: (streamNumber, end) =>
      ends.push({
        stream: streamNumber,
        kind: end.kind,
        offset: end.kind === 'eof' ? end.finalOffset : end.observedOffset,
      }),
    onStageExit: (fact) => exits.push(fact),
    onExit: (fact) =>
      finalExits.push({ exitCode: fact.exitCode, atNativeMs: fact.atNativeMs }),
    onDeadline: (fact) => deadlines.push(fact),
    onCleanup: (facts) => cleanups.push(facts),
    onFailure: (reason) => failures.push(reason.code),
    onConsumerFact: (fact) => consumer.push(fact),
  });
  return {
    claim,
    allocation,
    ends,
    failures,
    deadlines,
    exits,
    cleanups,
    consumer,
    finalExits,
  };
}

it('enables pipeline only for an exact bundle opt-in on the rust byte path', () => {
  const plain = new NativeProcessBackend({
    owner,
    bootstrap: fakeBootstrap('native-worker'),
  });
  expect(plain.capabilities().pipeline).toBe(false);
  const enabled = fakeBootstrap('native-worker');
  enabled.manifest.worker.pipeline = true;
  expect(
    new NativeProcessBackend({ owner, bootstrap: enabled }).capabilities()
      .pipeline,
  ).toBe(true);
  expect(
    new NativeProcessBackend({
      owner,
      bootstrap: enabled,
      bytePath: 'node-reference',
    }).capabilities().pipeline,
  ).toBe(false);

  const stageOnly = fakeBootstrap('native-worker');
  stageOnly.manifest.worker.pipelineStageDeadlines = 1;
  const stageOnlyCaps = new NativeProcessBackend({
    owner,
    bootstrap: stageOnly,
  }).capabilities();
  expect(stageOnlyCaps.pipeline).toBe(false);
  expect(stageOnlyCaps.pipelineStageDeadlines).toBeUndefined();

  const both = fakeBootstrap('native-worker');
  both.manifest.worker.pipeline = true;
  both.manifest.worker.pipelineStageDeadlines = 1;
  expect(
    new NativeProcessBackend({ owner, bootstrap: both }).capabilities(),
  ).toMatchObject({ pipeline: true, pipelineStageDeadlines: 1 });
});

it('reserves the exact graph matrix and exposes only final stdout and N stderr', async () => {
  const harness = pipelineHarness();
  const { allocation } = await allocatePipeline(harness);
  const reserve = harness.sent[0];
  expect(reserve?.kind).toBe('reserve');
  expect(reserve?.payload).toMatchObject({
    v: 1,
    epoch: 1,
    kind: 'reserve',
    operationId: 'op',
    graph: {
      kind: 'pipeline',
      stages: [
        { index: 0, stdin: 'pipe' },
        { index: 1, stdin: 'pipe' },
      ],
    },
  });
  expect('streams' in (reserve?.payload ?? {})).toBe(false);
  expect('referenceBytes' in (reserve?.payload ?? {})).toBe(false);
  expect(allocation.reservationId).toBe(7);
  expect(allocation.exposed.stdout.streamNumber).toBe(14);
  expect(
    allocation.exposed.stderr.map((item) => item.stream.streamNumber),
  ).toEqual([12, 15]);
  expect(allocation.exposed.stdin?.streamNumber).toBe(10);
  expect(allocation.stages.map((row) => row.stdout)).toEqual([11, 14]);
  // Interior numbers are reserved and never exposed.
  expect(harness.internals.reservationOwnsNumber(11)).toBe(true);
  expect(harness.internals.reservationOwnsNumber(13)).toBe(true);
  expect(harness.internals.reservationOwnsNumber(12)).toBe(true);
});

it('spawns the graph with the exact stage envelope and per-reader bindings', async () => {
  const harness = pipelineHarness();
  const { claim, allocation } = await allocatePipeline(harness);
  const outputs: Array<{ stream: number; text: string }> = [];
  const ends: Array<{ stream: number; kind: string }> = [];
  const exits: unknown[] = [];
  const stageExits: unknown[] = [];
  await harness.backend.spawnPipeline!({
    claim,
    config: pipelineConfig(),
    streams: allocation,
    input: { maxWriteBytes: 65_536, highWaterMark: 65_536, overshoot: 0 },
    deadlineNativeMs: 1_000,
    onOutput: async (streamNumber, batch) => {
      outputs.push({
        stream: streamNumber,
        text: Buffer.from(batch.bytes).toString('utf8'),
      });
      return { acceptedBytes: batch.bytes.length, error: null };
    },
    onProducerEnd: (streamNumber, end) =>
      ends.push({ stream: streamNumber, kind: end.kind }),
    onStageExit: (fact) => stageExits.push(fact),
    onExit: (fact) => exits.push(fact),
    onDeadline: () => undefined,
    onCleanup: () => undefined,
    onFailure: () => undefined,
  });
  const spawn = harness.sent[1];
  expect(spawn?.kind).toBe('spawn-pipeline');
  expect(spawn?.payload).toMatchObject({
    kind: 'spawn-pipeline',
    operationId: 'op',
    reservationId: 7,
    stdin: { mode: 'pipe' },
    stages: [
      {
        index: 0,
        executable: 'stage-a.exe',
        argv: ['--one'],
        cwd: 'C:\\one',
        env: { A: '1' },
      },
      {
        index: 1,
        executable: 'stage-b.exe',
        argv: [],
        cwd: 'C:\\two',
        env: { B: '2' },
      },
    ],
  });
  const stages = spawn?.payload['stages'] as Array<Record<string, unknown>>;
  expect(stages.some((row) => 'commandLine' in row || 'stdin' in row)).toBe(
    false,
  );

  const channel = harness.internals.operations.get('op') as unknown as {
    pipeline: { readers: Map<number, unknown> } | null;
  };
  expect(channel.pipeline?.readers.size).toBe(3);

  // Two stderr readers and the final stdout are independent by stream number.
  harness.internals.onDataFrame(dataFrame(12, 0, 'a'));
  harness.internals.onDataFrame(dataFrame(15, 0, 'b'));
  harness.internals.onDataFrame(dataFrame(14, 0, 'c'));
  await waitUntil(() => outputs.length === 3);
  expect(outputs.sort((left, right) => left.stream - right.stream)).toEqual([
    { stream: 12, text: 'a' },
    { stream: 14, text: 'c' },
    { stream: 15, text: 'b' },
  ]);
  // An offset mismatch fails that reader only; the others are untouched.
  harness.internals.onDataFrame(dataFrame(15, 9, 'bad'));
  await waitUntil(() => stageExits.length >= 0 && outputs.length === 3);
  harness.internals.onControlFrame(eofFrame(12, 1));
  harness.internals.onControlFrame(eofFrame(15, 1));
  harness.internals.onControlFrame(eofFrame(14, 1));
  harness.internals.onControlFrame(eofFrame(12, 1));
  await waitUntil(() => ends.length === 3);
  expect(ends).toHaveLength(3);
});

it('ends a byte output as a stream reset when the worker reports a read failure', async () => {
  const harness = byteHarness();
  const claim = harness.backend.claim(
    owner,
    'op',
    'request',
    new AbortController().signal,
  );
  const config = byteConfig();
  const allocation = await harness.backend.allocateStreams(claim, config);
  const ends: unknown[] = [];
  await harness.backend.spawn({
    claim,
    config,
    streams: allocation,
    input: { maxWriteBytes: 65_536, highWaterMark: 65_536, overshoot: 0 },
    deadlineNativeMs: 10_000,
    onOutput: async () => ({ acceptedBytes: 3, error: null }),
    onProducerEnd: (_direction: string, end: unknown) => {
      ends.push(end);
    },
    onExit: () => undefined,
    onDeadline: () => undefined,
    onCleanup: () => undefined,
    onFailure: () => undefined,
  });
  harness.internals.onDataFrame(dataFrame(1, 0, 'abc'));
  await waitUntil(() => harness.sent.some((x) => x.kind === 'output-ack'));
  harness.internals.onControlFrame(gapFrame(1, 'out', 3, 3, 'read-failure'));
  await waitUntil(() => ends.length === 1);
  expect(ends).toEqual([
    { kind: 'forced-close', observedOffset: 3, cause: 'stream-reset' },
  ]);
});

it('keeps a cancellation gap labelled cancel-discard on the byte path', async () => {
  const harness = byteHarness();
  const claim = harness.backend.claim(
    owner,
    'op',
    'request',
    new AbortController().signal,
  );
  const config = byteConfig();
  const allocation = await harness.backend.allocateStreams(claim, config);
  const ends: unknown[] = [];
  await harness.backend.spawn({
    claim,
    config,
    streams: allocation,
    input: { maxWriteBytes: 65_536, highWaterMark: 65_536, overshoot: 0 },
    deadlineNativeMs: 10_000,
    onOutput: async () => ({ acceptedBytes: 3, error: null }),
    onProducerEnd: (_direction: string, end: unknown) => {
      ends.push(end);
    },
    onExit: () => undefined,
    onDeadline: () => undefined,
    onCleanup: () => undefined,
    onFailure: () => undefined,
  });
  harness.internals.onDataFrame(dataFrame(1, 0, 'abc'));
  await waitUntil(() => harness.sent.some((x) => x.kind === 'output-ack'));
  harness.internals.onControlFrame(gapFrame(1, 'out', 3, 3, 'cancel-discard'));
  await waitUntil(() => ends.length === 1);
  expect(ends).toEqual([
    { kind: 'forced-close', observedOffset: 3, cause: 'cancel-discard' },
  ]);
});

it('ends the faulted pipeline reader at its framed offset on a read failure', async () => {
  const harness = pipelineHarness();
  const outputs: Array<{ stream: number; text: string }> = [];
  const run = await spawned(harness, async (stream, batch) => {
    outputs.push({ stream, text: Buffer.from(batch.bytes).toString('utf8') });
    return { acceptedBytes: batch.bytes.length, error: null };
  });
  void run;
  harness.internals.onDataFrame(dataFrame(12, 0, 'a'));
  await waitUntil(() => outputs.length === 1);
  const channel = harness.internals.operations.get('op') as unknown as {
    pipeline: { readers: Map<number, { ended: boolean }> } | null;
  };
  harness.internals.onControlFrame(gapFrame(12, 'out', 1, 1, 'read-failure'));
  await waitUntil(() => channel.pipeline?.readers.get(12)?.ended === true);
  expect(channel.pipeline?.readers.get(12)?.ended).toBe(true);
  expect(channel.pipeline?.readers.get(15)?.ended).toBe(false);
  expect(channel.pipeline?.readers.get(14)?.ended).toBe(false);
});

it('retains partial launch ownership and releases once, and drops a zero-launch refusal', async () => {
  const harness = pipelineHarness();
  const { claim, allocation } = await allocatePipeline(harness);
  const base = {
    claim,
    config: pipelineConfig(),
    streams: allocation,
    input: { maxWriteBytes: 65_536, highWaterMark: 65_536, overshoot: 0 },
    deadlineNativeMs: 1_000,
    onOutput: async () => ({ acceptedBytes: 0, error: null }),
    onProducerEnd: () => undefined,
    onStageExit: () => undefined,
    onExit: () => undefined,
    onDeadline: () => undefined,
    onCleanup: () => undefined,
    onFailure: () => undefined,
  };
  harness.replies.set('spawn-pipeline', {
    accepted: false,
    error: {
      code: 'NATIVE_ERROR',
      phase: 'launch',
      message: 'partial launch',
      retryable: false,
    },
    stages: [
      { index: 0, state: 'launched', error: null },
      {
        index: 1,
        state: 'failed',
        error: {
          code: 'NATIVE_ERROR',
          phase: 'launch',
          message: 'stage launch failed',
          retryable: false,
        },
      },
    ],
  });
  await expect(harness.backend.spawnPipeline!(base)).rejects.toMatchObject({
    code: 'NATIVE_ERROR',
  });
  expect(harness.internals.operations.has('op')).toBe(true);
  expect(harness.internals.reservations.has('op')).toBe(true);
  expect((claim as unknown as { stage: string }).stage).toBe('started');
  const facts = await harness.backend.release(claim);
  expect(facts).toMatchObject({ complete: true, certainty: 'proved' });
  expect(harness.internals.reservations.has('op')).toBe(false);

  const second = pipelineHarness();
  const again = await allocatePipeline(second);
  second.replies.set('spawn-pipeline', {
    accepted: false,
    error: {
      code: 'NATIVE_ERROR',
      phase: 'launch',
      message: 'nothing launched',
      retryable: false,
    },
    stages: [
      { index: 0, state: 'not-launched', error: null },
      { index: 1, state: 'not-launched', error: null },
    ],
  });
  await expect(
    second.backend.spawnPipeline!({
      ...base,
      claim: again.claim,
      streams: again.allocation,
    }),
  ).rejects.toMatchObject({ code: 'NATIVE_ERROR' });
  expect(second.internals.operations.has('op')).toBe(false);
  expect(second.internals.reservations.has('op')).toBe(false);
});

it('merges stage exits idempotently and delivers the final exit only after every stage', async () => {
  const harness = pipelineHarness();
  const { claim, allocation } = await allocatePipeline(harness);
  const exits: unknown[] = [];
  const failures: Array<{ code: string }> = [];
  const stageExits: number[] = [];
  await harness.backend.spawnPipeline!({
    claim,
    config: pipelineConfig(),
    streams: allocation,
    input: { maxWriteBytes: 65_536, highWaterMark: 65_536, overshoot: 0 },
    deadlineNativeMs: 1_000,
    onOutput: async () => ({ acceptedBytes: 0, error: null }),
    onProducerEnd: () => undefined,
    onStageExit: (fact) => stageExits.push(fact.stageIndex),
    onExit: (fact) => exits.push(fact),
    onDeadline: () => undefined,
    onCleanup: () => undefined,
    onFailure: (reason) => failures.push({ code: reason.code }),
  });
  const early = {
    kind: 'stage-exit',
    operationId: 'op',
    stageIndex: 0,
    exitCode: 1,
    signal: null,
    atNativeMs: 10,
    certainty: 'proved',
    terminated: false,
  };
  harness.internals.onStatus(Buffer.from(JSON.stringify(early)));
  harness.internals.onStatus(Buffer.from(JSON.stringify(early)));
  expect(stageExits).toEqual([0]);
  harness.internals.onStatus(
    Buffer.from(
      JSON.stringify({
        kind: 'exit',
        operationId: 'op',
        stagesComplete: true,
        exitCode: 0,
        signal: null,
        atNativeMs: 20,
      }),
    ),
  );
  // The final stage has not been observed yet: protocol violation, no exit.
  expect(failures.length).toBe(1);
  expect(failures[0]?.code).toBe('PROTOCOL_VIOLATION');
  expect(exits).toHaveLength(0);
  harness.internals.onStatus(
    Buffer.from(
      JSON.stringify({
        kind: 'stage-exit',
        operationId: 'op',
        stageIndex: 1,
        exitCode: 0,
        signal: null,
        atNativeMs: 20,
        certainty: 'proved',
        terminated: false,
      }),
    ),
  );
  harness.internals.onStatus(
    Buffer.from(
      JSON.stringify({
        kind: 'exit',
        operationId: 'op',
        stagesComplete: true,
        exitCode: 0,
        signal: null,
        atNativeMs: 20,
      }),
    ),
  );
  expect(exits).toEqual([
    { exitCode: 0, signal: null, atNativeMs: 20, certainty: 'proved' },
  ]);
  // A changed duplicate is a protocol failure and never overwrites the fact.
  // The channel reports the first protocol failure once, so the count stays 1.
  harness.internals.onStatus(
    Buffer.from(JSON.stringify({ ...early, exitCode: 7 })),
  );
  expect(failures.length).toBe(1);
  expect(stageExits).toEqual([0, 1]);
  expect(exits).toHaveLength(1);
});

it('reports an interrupted end for every unended reader on release', async () => {
  const harness = pipelineHarness();
  const { claim, allocation } = await allocatePipeline(harness);
  const ends: Array<{ stream: number; kind: string }> = [];
  await harness.backend.spawnPipeline!({
    claim,
    config: pipelineConfig(),
    streams: allocation,
    input: { maxWriteBytes: 65_536, highWaterMark: 65_536, overshoot: 0 },
    deadlineNativeMs: 1_000,
    onOutput: async (_stream, batch) => ({
      acceptedBytes: batch.bytes.length,
      error: null,
    }),
    onProducerEnd: (streamNumber, end) =>
      ends.push({ stream: streamNumber, kind: end.kind }),
    onStageExit: () => undefined,
    onExit: () => undefined,
    onDeadline: () => undefined,
    onCleanup: () => undefined,
    onFailure: () => undefined,
  });
  harness.internals.onDataFrame(dataFrame(14, 0, 'final'));
  await waitUntil(() => ends.length === 0);
  const facts = await harness.backend.release(claim);
  expect(facts).toMatchObject({ complete: true, certainty: 'proved' });
  expect(ends).toEqual([
    { stream: 12, kind: 'forced-close' },
    { stream: 15, kind: 'forced-close' },
    { stream: 14, kind: 'forced-close' },
  ]);
});

it('accepts only exposed pipeline OPEN bindings with per-stage kinds', async () => {
  const harness = pipelineHarness();
  const { claim, allocation } = await allocatePipeline(harness);
  const failures: string[] = [];
  await harness.backend.spawnPipeline!({
    claim,
    config: pipelineConfig(),
    streams: allocation,
    input: { maxWriteBytes: 65_536, highWaterMark: 65_536, overshoot: 0 },
    deadlineNativeMs: 1_000,
    onOutput: async () => ({ acceptedBytes: 0, error: null }),
    onProducerEnd: () => undefined,
    onStageExit: () => undefined,
    onExit: () => undefined,
    onDeadline: () => undefined,
    onCleanup: () => undefined,
    onFailure: (reason) => failures.push(reason.code),
  });
  const open = (
    streamNumber: number,
    direction: string,
    kindName: string,
  ): Frame => {
    const payload = Buffer.from(
      JSON.stringify({
        streamNumber,
        operationId: 'op',
        direction,
        media: 'bytes',
        owner,
        workerIncarnation: 'inc',
        kindName,
      }),
    );
    return {
      header: {
        frameType: FRAME_TYPE.OPEN,
        direction: 'out',
        streamNumber,
        byteOffset: 0,
        payloadLength: payload.length,
        incarnationEpoch: 1,
      },
      payload,
    };
  };
  harness.internals.onControlFrame(open(12, 'out', 'process-stderr'));
  harness.internals.onControlFrame(open(15, 'out', 'process-stderr'));
  harness.internals.onControlFrame(open(14, 'out', 'process-stdout'));
  harness.internals.onControlFrame(open(10, 'in', 'process-stdin'));
  expect(failures).toEqual([]);
  // A legacy combined kind, and an interior number, are not public handles.
  harness.internals.onControlFrame(open(12, 'out', 'process-output'));
  harness.internals.onControlFrame(open(11, 'out', 'process-stdout'));
  expect(failures).toEqual(['PROTOCOL_VIOLATION', 'PROTOCOL_VIOLATION']);
});

it('retains the channel and reservation when the spawn request is uncertain', async () => {
  const harness = pipelineHarness();
  const { claim, allocation } = await allocatePipeline(harness);
  harness.setFailSpawnWrites(true);
  const stageExits: number[] = [];
  await expect(
    harness.backend.spawnPipeline!({
      claim,
      config: pipelineConfig(),
      streams: allocation,
      input: { maxWriteBytes: 65_536, highWaterMark: 65_536, overshoot: 0 },
      deadlineNativeMs: 1_000,
      onOutput: async () => ({ acceptedBytes: 0, error: null }),
      onProducerEnd: () => undefined,
      onStageExit: (fact) => stageExits.push(fact.stageIndex),
      onExit: () => undefined,
      onDeadline: () => undefined,
      onCleanup: () => undefined,
      onFailure: () => undefined,
    }),
  ).rejects.toThrow('control transport lost');
  // No ack is not proof that no child exists.
  expect(harness.internals.operations.has('op')).toBe(true);
  expect(harness.internals.reservations.has('op')).toBe(true);
  expect((claim as unknown as { stage: string }).stage).toBe('started');
  // A timely stage fact after the uncertain request is still delivered.
  harness.internals.onStatus(
    Buffer.from(
      JSON.stringify({
        kind: 'stage-exit',
        operationId: 'op',
        stageIndex: 0,
        exitCode: 1,
        signal: null,
        atNativeMs: 10,
        certainty: 'proved',
        terminated: false,
      }),
    ),
  );
  await waitUntil(() => stageExits.length === 1);
  const facts = await harness.backend.release(claim);
  expect(facts).toMatchObject({ complete: true, certainty: 'proved' });
});

it('never unwinds on malformed refused rows and reports launch facts on both decisions', async () => {
  const harness = pipelineHarness();
  const { claim, allocation } = await allocatePipeline(harness);
  const launches: Array<{
    stageIndex: number;
    state: string;
    error: string | null;
  }> = [];
  const base = {
    claim,
    config: pipelineConfig(),
    streams: allocation,
    input: { maxWriteBytes: 65_536, highWaterMark: 65_536, overshoot: 0 },
    deadlineNativeMs: 1_000,
    onOutput: async () => ({ acceptedBytes: 0, error: null }),
    onProducerEnd: () => undefined,
    onStageExit: () => undefined,
    onStageLaunch: (fact: {
      stageIndex: number;
      state: string;
      error: { code: string } | null;
    }) =>
      launches.push({
        stageIndex: fact.stageIndex,
        state: fact.state,
        error: fact.error?.code ?? null,
      }),
    onExit: () => undefined,
    onDeadline: () => undefined,
    onCleanup: () => undefined,
    onFailure: () => undefined,
  };
  harness.replies.set('spawn-pipeline', {
    accepted: false,
    error: {
      code: 'NATIVE_ERROR',
      phase: 'launch',
      message: 'refused',
      retryable: false,
    },
    stages: [null, null],
  });
  await expect(harness.backend.spawnPipeline!(base)).rejects.toMatchObject({
    code: 'PROTOCOL_VIOLATION',
  });
  expect(harness.internals.operations.has('op')).toBe(true);
  expect(harness.internals.reservations.has('op')).toBe(true);
  expect(launches).toEqual([]);

  const second = pipelineHarness();
  const again = await allocatePipeline(second);
  const secondLaunches: Array<{
    stageIndex: number;
    state: string;
    error: string | null;
  }> = [];
  second.replies.set('spawn-pipeline', {
    accepted: true,
    stages: [
      { index: 0, state: 'launched', error: null },
      {
        index: 1,
        state: 'failed',
        error: {
          code: 'NATIVE_ERROR',
          phase: 'launch',
          message: 'stage launch failed',
          retryable: false,
        },
      },
    ],
  });
  await expect(
    second.backend.spawnPipeline!({
      ...base,
      claim: again.claim,
      streams: again.allocation,
      onStageLaunch: (fact) =>
        secondLaunches.push({
          stageIndex: fact.stageIndex,
          state: fact.state,
          error: fact.error?.code ?? null,
        }),
    }),
  ).rejects.toMatchObject({ code: 'NATIVE_ERROR' });
  expect(secondLaunches).toEqual([
    { stageIndex: 0, state: 'launched', error: null },
    { stageIndex: 1, state: 'failed', error: 'NATIVE_ERROR' },
  ]);
  expect(second.internals.operations.has('op')).toBe(true);
  expect(second.internals.reservations.has('op')).toBe(true);
});

it('holds a timely exit until the launch decision and keeps the final fact certainty', async () => {
  const harness = pipelineHarness();
  harness.setSyncReplies(true);
  const { claim, allocation } = await allocatePipeline(harness);
  const stageExits: number[] = [];
  const exits: Array<{
    exitCode: number | null;
    atNativeMs: number;
    certainty: string;
  }> = [];
  const pending = harness.backend.spawnPipeline!({
    claim,
    config: pipelineConfig(),
    streams: allocation,
    input: { maxWriteBytes: 65_536, highWaterMark: 65_536, overshoot: 0 },
    deadlineNativeMs: 1_000,
    onOutput: async () => ({ acceptedBytes: 0, error: null }),
    onProducerEnd: () => undefined,
    onStageExit: (fact) => stageExits.push(fact.stageIndex),
    onExit: (fact) =>
      exits.push({
        exitCode: fact.exitCode,
        atNativeMs: fact.atNativeMs,
        certainty: fact.certainty,
      }),
    onDeadline: () => undefined,
    onCleanup: () => undefined,
    onFailure: () => undefined,
  });
  // The acknowledgement was settled synchronously, but the spawn continuation
  // has not run yet: these facts arrive while launch facts are still unknown.
  const stageFact = (stageIndex: number, certainty: string) => ({
    kind: 'stage-exit',
    operationId: 'op',
    stageIndex,
    exitCode: 0,
    signal: null,
    atNativeMs: 20,
    certainty,
    terminated: false,
  });
  harness.internals.onStatus(
    Buffer.from(JSON.stringify(stageFact(0, 'proved'))),
  );
  harness.internals.onStatus(
    Buffer.from(JSON.stringify(stageFact(1, 'uncertain'))),
  );
  harness.internals.onStatus(
    Buffer.from(
      JSON.stringify({
        kind: 'exit',
        operationId: 'op',
        stagesComplete: true,
        exitCode: 0,
        signal: null,
        atNativeMs: 20,
      }),
    ),
  );
  await pending;
  await waitUntil(() => exits.length === 1);
  expect(stageExits).toEqual([0, 1]);
  expect(exits).toEqual([
    { exitCode: 0, atNativeMs: 20, certainty: 'uncertain' },
  ]);
});

it('refuses a final exit whose timestamp differs from the final stage fact', async () => {
  const harness = pipelineHarness();
  const { claim, allocation } = await allocatePipeline(harness);
  const exits: unknown[] = [];
  const failures: string[] = [];
  await harness.backend.spawnPipeline!({
    claim,
    config: pipelineConfig(),
    streams: allocation,
    input: { maxWriteBytes: 65_536, highWaterMark: 65_536, overshoot: 0 },
    deadlineNativeMs: 1_000,
    onOutput: async () => ({ acceptedBytes: 0, error: null }),
    onProducerEnd: () => undefined,
    onStageExit: () => undefined,
    onExit: (fact) => exits.push(fact),
    onDeadline: () => undefined,
    onCleanup: () => undefined,
    onFailure: (reason) => failures.push(reason.code),
  });
  for (const stageIndex of [0, 1]) {
    harness.internals.onStatus(
      Buffer.from(
        JSON.stringify({
          kind: 'stage-exit',
          operationId: 'op',
          stageIndex,
          exitCode: 0,
          signal: null,
          atNativeMs: 20,
          certainty: 'proved',
          terminated: false,
        }),
      ),
    );
  }
  harness.internals.onStatus(
    Buffer.from(
      JSON.stringify({
        kind: 'exit',
        operationId: 'op',
        stagesComplete: true,
        exitCode: 0,
        signal: null,
        atNativeMs: 21,
      }),
    ),
  );
  expect(failures).toEqual(['PROTOCOL_VIOLATION']);
  expect(exits).toEqual([]);
});

describe('I37 adapter hostile regressions', () => {
  function deferred(): { promise: Promise<void>; open: () => void } {
    let open: () => void = () => undefined;
    const promise = new Promise<void>((resolve) => {
      open = resolve;
    });
    return { promise, open };
  }

  async function settleMicrotasks(): Promise<void> {
    for (let index = 0; index < 20; index += 1) await Promise.resolve();
  }

  it('settles a spawn-pipeline request from the spawn-pipeline-ack status frame', async () => {
    const harness = pipelineHarness();
    const { claim, allocation } = await allocatePipeline(harness);
    harness.replies.delete('spawn-pipeline');
    const pending = harness.backend.spawnPipeline!({
      claim,
      config: pipelineConfig(),
      streams: allocation,
      input: { maxWriteBytes: 65_536, highWaterMark: 65_536, overshoot: 0 },
      deadlineNativeMs: 10_000,
      onOutput: async () => ({ acceptedBytes: 0, error: null }),
      onProducerEnd: () => undefined,
      onStageExit: () => undefined,
      onExit: () => undefined,
      onDeadline: () => undefined,
      onCleanup: () => undefined,
      onFailure: () => undefined,
    });
    await waitUntil(() =>
      harness.sent.some((item) => item.kind === 'spawn-pipeline'),
    );
    const request = harness.sent.find((item) => item.kind === 'spawn-pipeline');
    const requestId = request?.payload['requestId'];
    expect(typeof requestId).toBe('string');
    harness.internals.onStatus(
      Buffer.from(
        JSON.stringify({
          kind: 'spawn-pipeline-ack',
          requestId,
          operationId: 'op',
          accepted: true,
          stages: [
            { index: 0, state: 'launched', error: null },
            { index: 1, state: 'launched', error: null },
          ],
        }),
      ),
    );
    await expect(pending).resolves.toBeUndefined();
    expect(harness.internals.operations.has('op')).toBe(true);
  });

  it('never queues duplicate DATA while a callback is held and keeps the frontier exact', async () => {
    const harness = pipelineHarness();
    const gate = deferred();
    let calls = 0;
    const produced = await spawned(harness, async () => {
      calls += 1;
      await gate.promise;
      return { acceptedBytes: 1, error: null };
    });
    harness.internals.onDataFrame(dataFrame(14, 0, 'a'));
    harness.internals.onDataFrame(dataFrame(14, 0, 'b'));
    await waitUntil(() => calls === 1);
    expect(produced.failures).toContain('PROTOCOL_VIOLATION');
    gate.open();
    await waitUntil(() =>
      harness.sent.some(
        (item) =>
          item.kind === 'output-ack' && item.payload['acceptedBytes'] === 1,
      ),
    );
    harness.internals.onDataFrame(dataFrame(14, 1, 'c'));
    await waitUntil(() => calls === 2);
    expect(calls).toBe(2);
  });

  it('samples a wall-clock observation for each delivered DATA batch', async () => {
    const harness = pipelineHarness();
    const observations: Array<{
      utcMilliseconds: number;
      utcOffsetMinutes: number;
    } | null> = [];
    await spawned(harness, async (_stream, batch) => {
      observations.push(batch.observation);
      return { acceptedBytes: batch.bytes.length, error: null };
    });
    harness.internals.onDataFrame(dataFrame(14, 0, 'abc'));
    await waitUntil(() => observations.length === 1);

    expect(observations).toHaveLength(1);
    for (const observation of observations) {
      expect(observation).not.toBeNull();
      expect(Number.isSafeInteger(observation!.utcMilliseconds)).toBe(true);
      expect(observation!.utcMilliseconds).toBeGreaterThan(0);
      expect(Math.abs(observation!.utcOffsetMinutes)).toBeLessThanOrEqual(
        14 * 60,
      );
    }
  });

  it('holds a producer EOF until every borrowed callback settles', async () => {
    const harness = pipelineHarness();
    const gate = deferred();
    const produced = await spawned(harness, async () => {
      await gate.promise;
      return { acceptedBytes: 1, error: null };
    });
    harness.internals.onDataFrame(dataFrame(14, 0, 'a'));
    harness.internals.onControlFrame(eofFrame(14, 1));
    await waitUntil(() => produced.ends.length >= 0);
    expect(produced.ends).toEqual([]);
    gate.open();
    await waitUntil(() => produced.ends.length === 1);
    expect(produced.ends).toEqual([{ stream: 14, kind: 'eof', offset: 1 }]);
    expect(produced.failures).toEqual([]);
  });

  it('refuses DATA after the delivered producer end without a callback or ACK', async () => {
    const harness = pipelineHarness();
    let calls = 0;
    const produced = await spawned(harness, async () => {
      calls += 1;
      return { acceptedBytes: 1, error: null };
    });
    harness.internals.onDataFrame(dataFrame(14, 0, 'a'));
    harness.internals.onControlFrame(eofFrame(14, 1));
    await waitUntil(() => produced.ends.length === 1);
    harness.internals.onDataFrame(dataFrame(14, 1, 'b'));
    await waitUntil(() => produced.failures.length > 0);
    expect(produced.failures).toContain('PROTOCOL_VIOLATION');
    expect(calls).toBe(1);
    expect(produced.ends).toEqual([{ stream: 14, kind: 'eof', offset: 1 }]);
  });

  it('keeps the original drain decision while a borrowed callback settles', async () => {
    let clock = 1_000;
    const harness = pipelineHarness(() => clock);
    const gate = deferred();
    const produced = await spawned(harness, async () => {
      await gate.promise;
      return { acceptedBytes: 1, error: null };
    });
    vi.useFakeTimers();
    try {
      harness.internals.onControlFrame(eofFrame(14, 1));
      harness.internals.onDataFrame(dataFrame(14, 0, 'a'));
      clock = 6_001;
      vi.advanceTimersByTime(5_000);
      expect(produced.ends).toEqual([]);
    } finally {
      vi.useRealTimers();
    }
    gate.open();
    await waitUntil(() => produced.ends.length === 1);
    expect(produced.ends).toEqual([{ stream: 14, kind: 'eof', offset: 1 }]);
    expect(produced.failures).toEqual([]);
  });

  it('decides a closed data connection only after the borrowed callback settles', async () => {
    const harness = pipelineHarness();
    const gate = deferred();
    const produced = await spawned(harness, async () => {
      await gate.promise;
      return { acceptedBytes: 1, error: null };
    });
    harness.internals.onControlFrame(eofFrame(14, 1));
    harness.internals.onDataFrame(dataFrame(14, 0, 'a'));
    harness.internals.failAll(
      {
        code: 'NATIVE_ERROR',
        phase: 'read',
        message: 'data transport lost',
        retryable: false,
      },
      'data',
    );
    expect(produced.ends).toEqual([]);
    gate.open();
    await waitUntil(() => produced.ends.length === 1);
    expect(produced.ends).toEqual([{ stream: 14, kind: 'eof', offset: 1 }]);
    expect(produced.failures).toContain('NATIVE_ERROR');
  });

  it('settles a live pipeline on worker death without inventing an end or exit', async () => {
    const harness = pipelineHarness();
    const produced = await spawned(harness, async () => ({
      acceptedBytes: 0,
      error: null,
    }));
    const death = {
      code: 'NATIVE_HANDLE_STALE',
      phase: 'running',
      message: 'worker connection closed',
      retryable: false,
    };
    harness.internals.failAll(death, 'control');
    await waitUntil(() => produced.failures.length > 0);
    expect(
      produced.failures.every((code) => code === 'NATIVE_HANDLE_STALE'),
    ).toBe(true);
    // A control loss is not an output end and never claims a stage exit.
    expect(produced.ends).toEqual([]);
    expect(produced.finalExits).toEqual([]);
    // The data connection loss may decide a forced end at the acknowledged
    // prefix, but never invents one beyond it.
    harness.internals.failAll(death, 'data');
    await waitUntil(() => produced.ends.length > 0).catch(() => undefined);
    for (const end of produced.ends) {
      expect(end.kind).toBe('forced-close');
      expect(end.offset).toBe(0);
    }
    expect(produced.finalExits).toEqual([]);
  });

  it('borrows at most one frame while its callback is held', async () => {
    const harness = pipelineHarness();
    const gate = deferred();
    let calls = 0;
    const produced = await spawned(harness, async () => {
      calls += 1;
      await gate.promise;
      return { acceptedBytes: 1, error: null };
    });
    harness.internals.onDataFrame(dataFrame(14, 0, 'a'));
    harness.internals.onDataFrame(dataFrame(14, 1, 'b'));
    harness.internals.onDataFrame(dataFrame(14, 2, 'c'));
    await waitUntil(() => calls === 1);
    expect(calls).toBe(1);
    expect(produced.failures).toContain('PROTOCOL_VIOLATION');
    gate.open();
    await waitUntil(() =>
      harness.sent.some(
        (item) =>
          item.kind === 'output-ack' && item.payload['acceptedBytes'] === 1,
      ),
    );
    harness.internals.onDataFrame(dataFrame(14, 1, 'b'));
    await waitUntil(() => calls === 2);
    expect(produced.failures).toContain('PROTOCOL_VIOLATION');
  });

  it('accepts the exact suffix after a positive partial ACK', async () => {
    const harness = pipelineHarness();
    let calls = 0;
    const produced = await spawned(harness, async () => {
      calls += 1;
      return { acceptedBytes: 1, error: null };
    });
    harness.internals.onDataFrame(dataFrame(14, 0, 'xy'));
    await waitUntil(() =>
      harness.sent.some(
        (item) =>
          item.kind === 'output-ack' && item.payload['acceptedBytes'] === 1,
      ),
    );
    harness.internals.onDataFrame(dataFrame(14, 1, 'y'));
    await waitUntil(() => calls === 2);
    const acknowledgements = harness.sent
      .filter((item) => item.kind === 'output-ack')
      .map((item) => item.payload['acceptedBytes']);
    expect(acknowledgements).toEqual([1, 1]);
    expect(produced.failures).toEqual([]);
  });

  it('spends the remaining original drain budget after a deferred producer end', async () => {
    let clock = 1_000;
    const harness = pipelineHarness(() => clock);
    const gate = deferred();
    let calls = 0;
    const produced = await spawned(harness, async () => {
      calls += 1;
      await gate.promise;
      return { acceptedBytes: 1, error: null };
    });
    vi.useFakeTimers();
    try {
      harness.internals.onDataFrame(dataFrame(14, 0, 'a'));
      harness.internals.onControlFrame(eofFrame(14, 2));
      await settleMicrotasks();
      expect(calls).toBe(1);
      clock = 2_000;
      gate.open();
      await settleMicrotasks();
      expect(produced.ends).toEqual([]);
      clock = 5_999;
      vi.advanceTimersByTime(3_999);
      expect(produced.ends).toEqual([]);
      clock = 6_000;
      vi.advanceTimersByTime(1);
      expect(produced.ends).toEqual([
        { stream: 14, kind: 'forced-close', offset: 1 },
      ]);
      expect(produced.failures).toEqual(['STREAM_GAP']);
    } finally {
      vi.useRealTimers();
    }
  });

  it('keeps reservation numbers while an allocated graph has unproved outer cleanup', async () => {
    const harness = pipelineHarness();
    const { claim } = await allocatePipeline(harness);
    const internals = harness.internals as unknown as {
      workerToken: string | null;
    };
    internals.workerToken = 'token';
    // A live channel defers worker retirement, so closeOwner cannot prove.
    harness.internals.operations.set('other', {});
    const allocated = harness.sent.find((item) => item.kind === 'reserve');
    expect(allocated).toBeDefined();
    const facts = await harness.backend.release(claim);
    expect(facts).toMatchObject({ complete: false, certainty: 'uncertain' });
    expect(harness.internals.reservations.has('op')).toBe(true);
    expect(harness.internals.reservationOwnsNumber(11)).toBe(true);
    harness.internals.operations.delete('other');
    internals.workerToken = null;
  });

  it('never upgrades an explicitly uncertain cleanup view', () => {
    const explicit = mapCleanupFacts(
      {
        termination: 'observed',
        jobEmptiness: 'empty',
        pendingIo: 'none',
        finalization: 'complete',
        certainty: 'uncertain',
      },
      'op',
      'job',
    );
    expect(explicit).toEqual({
      scope: 'job',
      complete: false,
      certainty: 'uncertain',
      pending: ['op'],
      predicates: {
        termination: 'observed',
        ownedScope: 'empty',
        pendingIo: 'none',
        finalization: 'complete',
      },
    });
    // A legacy producer that omits certainty still proves by its dimensions.
    expect(
      mapCleanupFacts(
        {
          termination: 'observed',
          jobEmptiness: 'empty',
          pendingIo: 'none',
          finalization: 'complete',
        },
        'op',
        'job',
      ),
    ).toEqual({
      scope: 'job',
      complete: true,
      certainty: 'proved',
      pending: [],
      predicates: {
        termination: 'observed',
        ownedScope: 'empty',
        pendingIo: 'none',
        finalization: 'complete',
      },
    });
  });
});

describe('I41 pipeline stage deadlines', () => {
  const accept = async () => ({ acceptedBytes: 0, error: null as null });
  const cappedConfig = (caps: Array<number | null>) =>
    pipelineConfig({
      stages: caps.map((deadlineNativeMs, index) => ({
        index,
        program: `stage-${index}.exe`,
        argv: [],
        cwd: `C:\\stage-${index}`,
        env: {},
        stderr: {},
        deadlineNativeMs,
      })),
    });

  it('refuses explicit caps before reserve without the stage-deadline feature', async () => {
    const harness = pipelineHarness();
    const claim = harness.backend.claim(
      owner,
      'op',
      'request',
      new AbortController().signal,
    );
    const config = pipelineConfig({
      stages: [
        {
          index: 0,
          program: 'stage-a.exe',
          argv: [],
          cwd: 'C:\\one',
          env: {},
          stderr: {},
          deadlineNativeMs: 5_000,
        },
        {
          index: 1,
          program: 'stage-b.exe',
          argv: [],
          cwd: 'C:\\two',
          env: {},
          stderr: {},
          deadlineNativeMs: null,
        },
      ],
    });
    await expect(
      harness.backend.allocatePipelineStreams!(claim, config),
    ).rejects.toMatchObject({ code: 'CAPABILITY_UNAVAILABLE' });
    expect(harness.sent.some((item) => item.kind === 'reserve')).toBe(false);
  });

  it('requires the reserve feature echo before publishing an allocation', async () => {
    const harness = pipelineHarness(() => 1, true);
    harness.replies.set('reserve', pipelineReserveAck(false));
    await expect(allocatePipeline(harness)).rejects.toMatchObject({
      code: 'PROTOCOL_VIOLATION',
    });
  });

  it('serializes null and explicit caps only for the negotiated feature', async () => {
    const capped = pipelineConfig({
      stages: [
        {
          index: 0,
          program: 'stage-a.exe',
          argv: ['--one'],
          cwd: 'C:\\one',
          env: { A: '1' },
          stderr: {},
          deadlineNativeMs: 5_000,
        },
        {
          index: 1,
          program: 'stage-b.exe',
          argv: [],
          cwd: 'C:\\two',
          env: { B: '2' },
          stderr: {},
          deadlineNativeMs: null,
        },
      ],
    });
    const enabled = pipelineHarness(() => 1, true);
    await spawned(enabled, accept, capped);
    const enabledRequest = enabled.sent.find(
      (item) => item.kind === 'spawn-pipeline',
    );
    expect(enabledRequest?.payload['stages']).toEqual([
      {
        index: 0,
        executable: 'stage-a.exe',
        argv: ['--one'],
        cwd: 'C:\\one',
        env: { A: '1' },
        deadlineNativeMs: 5_000,
      },
      {
        index: 1,
        executable: 'stage-b.exe',
        argv: [],
        cwd: 'C:\\two',
        env: { B: '2' },
        deadlineNativeMs: null,
      },
    ]);

    const legacy = pipelineHarness();
    await spawned(legacy, accept);
    const legacyRequest = legacy.sent.find(
      (item) => item.kind === 'spawn-pipeline',
    );
    expect(legacyRequest?.payload['stages']).toEqual([
      {
        index: 0,
        executable: 'stage-a.exe',
        argv: ['--one'],
        cwd: 'C:\\one',
        env: { A: '1' },
      },
      {
        index: 1,
        executable: 'stage-b.exe',
        argv: [],
        cwd: 'C:\\two',
        env: { B: '2' },
      },
    ]);
  });

  it('validates typed deadline statuses and ignores identical duplicates', async () => {
    const harness = pipelineHarness(() => 1, true);
    const produced = await spawned(
      harness,
      accept,
      cappedConfig([5_000, 5_000]),
    );
    const tied = {
      kind: 'deadline',
      operationId: 'op',
      source: 'stage',
      stageIndices: [0, 1],
      deadlineNativeMs: 5_000,
      atNativeMs: 5_100,
    };
    harness.internals.onStatus(Buffer.from(JSON.stringify(tied)));
    expect(produced.deadlines).toEqual([
      {
        source: 'stage',
        stageIndices: [0, 1],
        deadlineNativeMs: 5_000,
        atNativeMs: 5_100,
      },
    ]);
    harness.internals.onStatus(Buffer.from(JSON.stringify(tied)));
    expect(produced.deadlines).toHaveLength(1);
    harness.internals.onStatus(
      Buffer.from(JSON.stringify({ ...tied, atNativeMs: 5_200 })),
    );
    expect(produced.failures).toContain('PROTOCOL_VIOLATION');
    expect(produced.deadlines).toHaveLength(1);

    const legacy = pipelineHarness();
    const legacyProduced = await spawned(legacy, accept);
    legacy.internals.onStatus(
      Buffer.from(
        JSON.stringify({
          kind: 'deadline',
          operationId: 'op',
          atNativeMs: 5_100,
        }),
      ),
    );
    expect(legacyProduced.deadlines).toEqual([
      {
        source: 'graph',
        stageIndices: [],
        deadlineNativeMs: 10_000,
        atNativeMs: 5_100,
      },
    ]);
  });

  it('refuses impossible chronology and caps that do not own the named stage', async () => {
    const fact = {
      kind: 'deadline',
      operationId: 'op',
      source: 'stage',
      stageIndices: [0],
      deadlineNativeMs: 5_000,
      atNativeMs: 5_100,
    };
    const send = (
      harness: ReturnType<typeof pipelineHarness>,
      value: Record<string, unknown>,
    ) => harness.internals.onStatus(Buffer.from(JSON.stringify(value)));

    const earlyHarness = pipelineHarness(() => 1, true);
    const early = await spawned(
      earlyHarness,
      accept,
      cappedConfig([5_000, null]),
    );
    send(earlyHarness, { ...fact, atNativeMs: 4_999 });
    expect(early.deadlines).toEqual([]);
    expect(early.failures).toContain('PROTOCOL_VIOLATION');

    const inheritedHarness = pipelineHarness(() => 1, true);
    const inherited = await spawned(inheritedHarness, accept);
    send(inheritedHarness, fact);
    expect(inherited.deadlines).toEqual([]);
    expect(inherited.failures).toContain('PROTOCOL_VIOLATION');

    const mismatchedHarness = pipelineHarness(() => 1, true);
    const mismatched = await spawned(
      mismatchedHarness,
      accept,
      cappedConfig([4_000, null]),
    );
    send(mismatchedHarness, fact);
    expect(mismatched.deadlines).toEqual([]);
    expect(mismatched.failures).toContain('PROTOCOL_VIOLATION');

    const validHarness = pipelineHarness(() => 1, true);
    const valid = await spawned(
      validHarness,
      accept,
      cappedConfig([5_000, 5_000]),
    );
    send(validHarness, { ...fact, stageIndices: [1] });
    expect(valid.deadlines).toEqual([
      {
        source: 'stage',
        stageIndices: [1],
        deadlineNativeMs: 5_000,
        atNativeMs: 5_100,
      },
    ]);
    expect(valid.failures).toEqual([]);

    const terminalHarness = pipelineHarness(() => 1, true);
    const terminal = await spawned(terminalHarness, accept);
    const payload = Buffer.from(
      JSON.stringify({
        operationId: 'op',
        cleanup: {
          jobEmptiness: 'empty',
          pendingIo: 'none',
          finalization: 'complete',
        },
        deadline: {
          source: 'stage',
          stageIndices: [0],
          deadlineNativeMs: 5_000,
          atNativeMs: 5_100,
        },
      }),
    );
    terminalHarness.internals.onControlFrame({
      header: {
        frameType: FRAME_TYPE.TERMINAL_RECORD,
        direction: 'out',
        streamNumber: 0,
        byteOffset: 0,
        payloadLength: payload.length,
        incarnationEpoch: 1,
      },
      payload,
    } as never);
    expect(terminal.deadlines).toEqual([]);
    expect(terminal.failures).toContain('PROTOCOL_VIOLATION');
    expect(terminal.cleanups).toEqual([]);
  });

  it('consumes the refused-spawn deadline before the rejection continuation', async () => {
    const deadline = {
      source: 'graph',
      stageIndices: [],
      deadlineNativeMs: 5_000,
      atNativeMs: 5_100,
    };
    const refusal = {
      accepted: false,
      error: {
        code: 'NATIVE_ERROR',
        phase: 'launch',
        message: 'the graph deadline expired',
        retryable: false,
      },
      deadline,
    };
    const spawn = async (
      harness: ReturnType<typeof pipelineHarness>,
      stages: Array<Record<string, unknown>>,
    ) => {
      harness.replies.set('spawn-pipeline', { ...refusal, stages });
      const { claim, allocation } = await allocatePipeline(harness);
      const deadlines: PipelineDeadlineFact[] = [];
      const failures: string[] = [];
      const failure = await harness.backend.spawnPipeline!({
        claim,
        config: pipelineConfig(),
        streams: allocation,
        input: {
          maxWriteBytes: 65_536,
          highWaterMark: 65_536,
          overshoot: 0,
        },
        deadlineNativeMs: 10_000,
        onOutput: accept,
        onProducerEnd: () => undefined,
        onStageExit: () => undefined,
        onExit: () => undefined,
        onDeadline: (fact) => deadlines.push(fact),
        onCleanup: () => undefined,
        onFailure: (reason) => failures.push(reason.code),
      }).then(
        () => null,
        (reason: unknown) => reason as { code: string },
      );
      return { failure, deadlines, failures };
    };

    const allHarness = pipelineHarness(() => 1, true);
    const allNotLaunched = await spawn(allHarness, [
      { index: 0, state: 'not-launched', error: null },
      { index: 1, state: 'not-launched', error: null },
    ]);
    expect(allNotLaunched.failure).toMatchObject({ code: 'NATIVE_ERROR' });
    expect(allNotLaunched.deadlines).toEqual([deadline]);

    const retainedHarness = pipelineHarness(() => 1, true);
    const retained = await spawn(retainedHarness, [
      {
        index: 0,
        state: 'failed',
        error: {
          code: 'NATIVE_ERROR',
          phase: 'launch',
          message: 'x',
          retryable: false,
        },
      },
      { index: 1, state: 'not-launched', error: null },
    ]);
    expect(retained.failure).toMatchObject({ code: 'NATIVE_ERROR' });
    expect(retained.deadlines).toEqual([deadline]);
    retainedHarness.internals.onStatus(
      Buffer.from(
        JSON.stringify({ kind: 'deadline', operationId: 'op', ...deadline }),
      ),
    );
    expect(retained.deadlines).toHaveLength(1);
    retainedHarness.internals.onStatus(
      Buffer.from(
        JSON.stringify({
          kind: 'deadline',
          operationId: 'op',
          ...deadline,
          atNativeMs: 5_200,
        }),
      ),
    );
    expect(retained.failures).toContain('PROTOCOL_VIOLATION');
    expect(retained.deadlines).toHaveLength(1);
  });

  it('accepts an ack-carried deadline that fired after every stage launched', async () => {
    const deadline = {
      source: 'stage',
      stageIndices: [1],
      deadlineNativeMs: 9_000,
      atNativeMs: 9_100,
    };
    const harness = pipelineHarness(() => 1, true);
    harness.replies.set('spawn-pipeline', {
      accepted: true,
      stages: [
        { index: 0, state: 'launched', error: null },
        { index: 1, state: 'launched', error: null },
      ],
      deadline,
    });
    const produced = await spawned(
      harness,
      accept,
      cappedConfig([null, 9_000]),
    );
    expect(produced.deadlines).toEqual([deadline]);
    expect(harness.internals.operations.has('op')).toBe(true);
  });

  it('accepts the deadline status before a refused ack in a separate chunk', async () => {
    const deadline = {
      source: 'graph',
      stageIndices: [],
      deadlineNativeMs: 5_000,
      atNativeMs: 5_100,
    };
    const harness = pipelineHarness(() => 1, true);
    harness.replies.delete('spawn-pipeline');
    const { claim, allocation } = await allocatePipeline(harness);
    const deadlines: PipelineDeadlineFact[] = [];
    const pending = harness.backend.spawnPipeline!({
      claim,
      config: pipelineConfig(),
      streams: allocation,
      input: { maxWriteBytes: 65_536, highWaterMark: 65_536, overshoot: 0 },
      deadlineNativeMs: 10_000,
      onOutput: accept,
      onProducerEnd: () => undefined,
      onStageExit: () => undefined,
      onExit: () => undefined,
      onDeadline: (fact) => deadlines.push(fact),
      onCleanup: () => undefined,
      onFailure: () => undefined,
    });
    await waitUntil(() =>
      harness.sent.some((item) => item.kind === 'spawn-pipeline'),
    );
    const request = harness.sent.find((item) => item.kind === 'spawn-pipeline');
    const requestId = String(request?.payload['requestId']);
    harness.internals.onStatus(
      Buffer.from(
        JSON.stringify({ kind: 'deadline', operationId: 'op', ...deadline }),
      ),
    );
    expect(deadlines).toHaveLength(1);
    harness.internals.settle(requestId, {
      accepted: false,
      operationId: 'op',
      requestId,
      error: {
        code: 'NATIVE_ERROR',
        phase: 'launch',
        message: 'the graph deadline expired',
        retryable: false,
      },
      deadline,
      stages: [
        { index: 0, state: 'not-launched', error: null },
        { index: 1, state: 'not-launched', error: null },
      ],
    });
    const failure = await pending.then(
      () => null,
      (reason: unknown) => reason as { code: string },
    );
    expect(failure).toMatchObject({ code: 'NATIVE_ERROR' });
    expect(deadlines).toHaveLength(1);
  });

  it('reconciles a terminal-record deadline through the same decision', async () => {
    const harness = pipelineHarness(() => 1, true);
    const produced = await spawned(
      harness,
      accept,
      cappedConfig([null, 5_000]),
    );
    const deadline = {
      source: 'stage',
      stageIndices: [1],
      deadlineNativeMs: 5_000,
      atNativeMs: 5_100,
    };
    const record = {
      kind: 'terminal-record',
      operationId: 'op',
      cleanup: cleanupMessage('record').cleanup,
      deadline,
    };
    const frame = {
      header: {
        frameType: FRAME_TYPE.TERMINAL_RECORD,
        direction: 'out',
        streamNumber: 0,
        byteOffset: 0,
        payloadLength: 0,
        incarnationEpoch: 1,
      },
      payload: Buffer.from(JSON.stringify(record)),
    };
    harness.internals.onControlFrame(frame as never);
    expect(produced.deadlines).toEqual([deadline]);
    harness.internals.onControlFrame(frame as never);
    expect(produced.deadlines).toHaveLength(1);
    harness.internals.onControlFrame({
      ...frame,
      payload: Buffer.from(
        JSON.stringify({
          ...record,
          deadline: { ...deadline, atNativeMs: 5_200 },
        }),
      ),
    } as never);
    expect(produced.failures).toContain('PROTOCOL_VIOLATION');
    expect(produced.deadlines).toHaveLength(1);
  });

  it('requires timedOut stage exits for the feature and detects changed duplicates', async () => {
    const harness = pipelineHarness(() => 1, true);
    const produced = await spawned(harness, accept);
    const exit = {
      kind: 'stage-exit',
      operationId: 'op',
      stageIndex: 0,
      exitCode: null,
      signal: null,
      atNativeMs: 5_200,
      certainty: 'proved',
      terminated: true,
      timedOut: true,
    };
    harness.internals.onStatus(Buffer.from(JSON.stringify(exit)));
    expect(produced.exits).toEqual([
      {
        stageIndex: 0,
        exitCode: null,
        signal: null,
        atNativeMs: 5_200,
        certainty: 'proved',
        terminated: true,
        timedOut: true,
      },
    ]);
    harness.internals.onStatus(Buffer.from(JSON.stringify(exit)));
    expect(produced.exits).toHaveLength(1);
    harness.internals.onStatus(
      Buffer.from(JSON.stringify({ ...exit, timedOut: false })),
    );
    expect(produced.failures).toContain('PROTOCOL_VIOLATION');

    const missing = pipelineHarness(() => 1, true);
    const missingProduced = await spawned(missing, accept);
    missing.internals.onStatus(
      Buffer.from(JSON.stringify({ ...exit, timedOut: undefined })),
    );
    expect(missingProduced.failures).toContain('PROTOCOL_VIOLATION');
    expect(missingProduced.exits).toEqual([]);

    const legacy = pipelineHarness();
    const legacyProduced = await spawned(legacy, accept);
    legacy.internals.onStatus(
      Buffer.from(JSON.stringify({ ...exit, timedOut: undefined })),
    );
    expect(legacyProduced.exits).toHaveLength(1);
    expect(legacyProduced.exits[0]?.timedOut).toBeUndefined();
    expect(legacyProduced.failures).toEqual([]);
  });

  it('validates extension acknowledgements and preserves the legacy shape', async () => {
    const harness = pipelineHarness(() => 1, true);
    const produced = await spawned(
      harness,
      accept,
      cappedConfig([5_000, null]),
    );
    const extension = (reply: Record<string, unknown>, requested = 20_000) => {
      harness.replies.set('extend-deadline', {
        kind: 'deadline-ack',
        ...reply,
      });
      return harness.backend.extendDeadline!(produced.claim, requested).then(
        (value) => value,
        (reason: unknown) => reason as { code: string },
      );
    };
    const accepted = await extension({
      accepted: true,
      nativeDeadlineMs: 20_000,
      effectiveDeadlineNativeMs: 5_000,
      limitingStageIndices: [0],
    });
    expect(accepted).toEqual({
      accepted: true,
      nativeDeadlineMs: 20_000,
      effectiveDeadlineNativeMs: 5_000,
      limitingStageIndices: [0],
    });
    expect(
      await extension({
        accepted: false,
        nativeDeadlineMs: 10_000,
      }),
    ).toEqual({ accepted: false, nativeDeadlineMs: 10_000 });
    expect(
      await extension({
        accepted: false,
        nativeDeadlineMs: 10_000,
        effectiveDeadlineNativeMs: 5_000,
        limitingStageIndices: [0],
      }),
    ).toEqual({ accepted: false, nativeDeadlineMs: 10_000 });
    for (const reply of [
      {
        accepted: true,
        nativeDeadlineMs: 20_000,
        effectiveDeadlineNativeMs: 5_000,
        limitingStageIndices: [1, 0],
      },
      {
        accepted: true,
        nativeDeadlineMs: 20_000,
        effectiveDeadlineNativeMs: 20_000,
        limitingStageIndices: [0],
      },
      {
        accepted: true,
        nativeDeadlineMs: 19_000,
        effectiveDeadlineNativeMs: 5_000,
        limitingStageIndices: [0],
      },
      {
        accepted: true,
        nativeDeadlineMs: 20_000,
        effectiveDeadlineNativeMs: 25_000,
        limitingStageIndices: [0],
      },
      {
        accepted: true,
        nativeDeadlineMs: 20_000,
      },
      {
        accepted: true,
        nativeDeadlineMs: 20_000,
        effectiveDeadlineNativeMs: 4_000,
        limitingStageIndices: [0],
      },
      {
        accepted: true,
        nativeDeadlineMs: 20_000,
        effectiveDeadlineNativeMs: 5_000,
        limitingStageIndices: [1],
      },
      {
        accepted: false,
        nativeDeadlineMs: 10_000,
        effectiveDeadlineNativeMs: -1,
        limitingStageIndices: [77],
      },
      {
        accepted: false,
        nativeDeadlineMs: 10_000,
        effectiveDeadlineNativeMs: 5_000,
      },
    ]) {
      expect(await extension(reply)).toMatchObject({
        code: 'PROTOCOL_VIOLATION',
      });
    }
    harness.replies.set('extend-deadline', {
      kind: 'spawn-pipeline-ack',
      accepted: true,
      nativeDeadlineMs: 20_000,
      effectiveDeadlineNativeMs: 5_000,
      limitingStageIndices: [0],
    });
    expect(
      await harness.backend.extendDeadline!(produced.claim, 20_000).catch(
        (reason: { code: string }) => reason,
      ),
    ).toMatchObject({ code: 'PROTOCOL_VIOLATION' });

    const legacy = pipelineHarness();
    const legacyProduced = await spawned(legacy, accept);
    legacy.replies.set('extend-deadline', {
      kind: 'deadline-ack',
      accepted: true,
      nativeDeadlineMs: 20_000,
    });
    expect(
      await legacy.backend.extendDeadline!(legacyProduced.claim, 20_000),
    ).toEqual({ accepted: true, nativeDeadlineMs: 20_000 });
    legacy.internals.onStatus(
      Buffer.from(
        JSON.stringify({
          kind: 'deadline',
          operationId: 'op',
          atNativeMs: 20_100,
        }),
      ),
    );
    expect(legacyProduced.deadlines).toEqual([
      {
        source: 'graph',
        stageIndices: [],
        deadlineNativeMs: 20_000,
        atNativeMs: 20_100,
      },
    ]);
  });

  it('reports the effective pair only while the launch decision is pending', async () => {
    const config = cappedConfig([5_000, null]);
    const harness = pipelineHarness(() => 1, true);
    harness.replies.delete('spawn-pipeline');
    const produced = await allocatePipeline(harness, config);
    const spawn = harness.backend.spawnPipeline!({
      claim: produced.claim,
      config,
      streams: produced.allocation,
      input: { maxWriteBytes: 65_536, highWaterMark: 65_536, overshoot: 0 },
      deadlineNativeMs: 10_000,
      onOutput: accept,
      onProducerEnd: () => {},
      onStageExit: () => {},
      onExit: () => {},
      onDeadline: () => {},
      onCleanup: () => {},
      onFailure: () => {},
    });
    await Promise.resolve();
    harness.replies.set('extend-deadline', {
      kind: 'deadline-ack',
      accepted: true,
      nativeDeadlineMs: 20_000,
    });
    expect(
      await harness.backend.extendDeadline!(produced.claim, 20_000),
    ).toEqual({
      accepted: true,
      nativeDeadlineMs: 20_000,
      effectiveDeadlineNativeMs: 5_000,
      limitingStageIndices: [0],
    });

    const spawnFrame = harness.sent.find(
      (frame) => frame.kind === 'spawn-pipeline',
    );
    const requestId = String(spawnFrame?.payload['requestId']);
    harness.internals.settle(requestId, {
      accepted: true,
      operationId: 'op',
      requestId,
      stages: [
        { index: 0, state: 'launched', error: null },
        { index: 1, state: 'launched', error: null },
      ],
    });
    await spawn;
    harness.replies.set('extend-deadline', {
      kind: 'deadline-ack',
      accepted: true,
      nativeDeadlineMs: 30_000,
    });
    await expect(
      harness.backend.extendDeadline!(produced.claim, 30_000),
    ).rejects.toMatchObject({ code: 'PROTOCOL_VIOLATION' });
  });
});

const consumerPipelineConfig = (
  stageCount = 3,
  overrides: Partial<PipelineLaunchConfig> = {},
): PipelineLaunchConfig =>
  pipelineConfig({
    stages: Array.from({ length: stageCount }, (_unused, index) => ({
      index,
      program: `stage-${index}.exe`,
      argv: [],
      cwd: `C:\\stage${index}`,
      env: {},
      stderr: {},
      deadlineNativeMs: null,
    })),
    completion: 'consumer',
    ...overrides,
  });

const consumerEof = (edgeIndex: number) => ({
  kind: 'producer-eof',
  operationId: 'op',
  atNativeMs: 10,
  edgeIndex,
  readPrefix: 5,
  retainedBytes: 0,
});

const consumerClosure = (edgeIndex: number) => ({
  kind: 'consumer-closure',
  operationId: 'op',
  atNativeMs: 11,
  edgeIndex,
  closure: 'write-refused',
  readPrefix: 5,
  writtenPrefix: 5,
});

const consumerSettlement = (edgeIndex: number) => ({
  kind: 'relay-settlement',
  operationId: 'op',
  atNativeMs: 12,
  edgeIndex,
  state: 'settled',
  readPrefix: 5,
  writtenPrefix: 5,
  retainedBytes: 0,
  discarded: [],
  error: null,
});

const consumerDecision = (sequence: number, cut: number) => ({
  kind: 'retirement',
  operationId: 'op',
  atNativeMs: 20 + sequence,
  sequence,
  cutConsumerStageIndex: cut,
  edgeIndex: cut - 1,
  reason: 'consumer-success',
  affectedPrefix: Array.from({ length: cut }, (_unused, index) => index),
  targets: [
    {
      stageIndex: sequence - 1,
      root: sequence === 1 ? ('live' as const) : ('exited' as const),
    },
  ],
  consumerExit: { exitCode: 0, atNativeMs: 9 - sequence, certainty: 'proved' },
});

const consumerStop = (
  decisionSequence: number,
  stageIndex: number,
  revision: number,
  overrides: Record<string, unknown> = {},
) => ({
  kind: 'retirement-stop',
  operationId: 'op',
  atNativeMs: 25 + revision,
  decisionSequence,
  stageIndex,
  scope: 'stage-job',
  method: 'terminate-job',
  revision,
  status: 'completed',
  error: null,
  ...overrides,
});

const terminalRow = (
  index: number,
  atNativeMs: number,
  overrides: Record<string, unknown> = {},
) => ({
  index,
  launched: true,
  exitCode: 0,
  signal: null,
  atNativeMs,
  certainty: 'proved',
  terminated: false,
  timedOut: false,
  counters: { stdin: null, stdout: null, stderr: null },
  ...overrides,
});

const sendConsumer = (
  harness: ReturnType<typeof pipelineHarness>,
  fact: Record<string, unknown>,
) => harness.internals.onStatus(Buffer.from(JSON.stringify(fact)));

const sendTerminal = (
  harness: ReturnType<typeof pipelineHarness>,
  record: Record<string, unknown>,
) => {
  const payload = Buffer.from(
    JSON.stringify({
      v: 1,
      epoch: 1,
      kind: 'terminal-record',
      operationId: 'op',
      ...record,
    }),
  );
  harness.internals.onControlFrame({
    header: {
      frameType: FRAME_TYPE.TERMINAL_RECORD,
      direction: 'out',
      streamNumber: 0,
      byteOffset: 0,
      payloadLength: payload.length,
      incarnationEpoch: 1,
    },
    payload,
  } as never);
};

const acceptOutput = async () => ({ acceptedBytes: 0, error: null });

const consumerTerminalRecord = (
  stopStatus: 'requested' | 'completed' = 'completed',
) => ({
  cause: 'exited',
  stagesComplete: true,
  exitCode: 0,
  stages: [terminalRow(0, 30), terminalRow(1, 6), terminalRow(2, 7)],
  cleanup: {
    jobEmptiness: 'empty',
    pendingIo: 'none',
    finalization: 'complete',
  },
  consumer: {
    producerEofs: [consumerEof(0), consumerEof(1)],
    closures: [consumerClosure(0), consumerClosure(1)],
    settlements: [consumerSettlement(0), consumerSettlement(1)],
    retirements: [consumerDecision(1, 1), consumerDecision(2, 2)],
    stops: [
      consumerStop(1, 0, 1, { status: stopStatus }),
      consumerStop(2, 1, 1, { status: stopStatus }),
    ],
  },
});

describe('I42 consumer relay adapter', () => {
  it('gates consumer mode on the relay capability and thread demand before effects', async () => {
    const unavailable = pipelineHarness();
    const claim = unavailable.backend.claim(
      owner,
      'op',
      'request',
      new AbortController().signal,
    );
    await expect(
      unavailable.backend.allocatePipelineStreams!(
        claim,
        consumerPipelineConfig(),
      ),
    ).rejects.toMatchObject({ code: 'CAPABILITY_UNAVAILABLE' });
    expect(unavailable.sent).toEqual([]);

    const limits = createDefaultLimits();
    const tight = pipelineHarness(() => 1, false, true, 3);
    await expect(
      tight.backend.allocatePipelineStreams!(
        tight.backend.claim(
          owner,
          'op',
          'request',
          new AbortController().signal,
        ),
        consumerPipelineConfig(3, {
          limits: {
            ...limits,
            threads: { ...limits.threads, blockingPoolPerWorker: 1 },
          },
        }),
      ),
    ).rejects.toMatchObject({ code: 'CAPACITY_EXCEEDED' });
    expect(tight.sent).toEqual([]);

    const strict = pipelineHarness();
    await allocatePipeline(strict);
    expect('completion' in strict.sent[0]!.payload).toBe(false);
  });

  it('reserves and spawns consumer mode with an exact echoed version', async () => {
    const harness = pipelineHarness(() => 1, false, true, 3);
    const config = consumerPipelineConfig();
    const produced = await spawned(harness, acceptOutput, config);
    const reserve = harness.sent.find((item) => item.kind === 'reserve');
    const spawn = harness.sent.find((item) => item.kind === 'spawn-pipeline');
    expect(reserve?.payload['completion']).toBe('consumer');
    expect(spawn?.payload['completion']).toBe('consumer');
    expect(produced.failures).toEqual([]);

    const noEcho = pipelineHarness(() => 1, false, true, 3);
    noEcho.replies.set('reserve', pipelineReserveAck(false, false, 3));
    await expect(allocatePipeline(noEcho, config)).rejects.toMatchObject({
      code: 'PROTOCOL_VIOLATION',
    });

    const mismatch = pipelineHarness(() => 1, false, true, 3);
    const { claim, allocation } = await allocatePipeline(mismatch, config);
    const before = mismatch.sent.length;
    await expect(
      mismatch.backend.spawnPipeline!({
        claim,
        config: consumerPipelineConfig(3, { completion: 'strict' }),
        streams: allocation,
        input: { maxWriteBytes: 65_536, highWaterMark: 65_536, overshoot: 0 },
        deadlineNativeMs: 1_000,
        onOutput: acceptOutput,
        onProducerEnd: () => undefined,
        onStageExit: () => undefined,
        onExit: () => undefined,
        onDeadline: () => undefined,
        onCleanup: () => undefined,
        onFailure: () => undefined,
        onConsumerFact: () => undefined,
      }),
    ).rejects.toMatchObject({ code: 'REQUEST_CONFLICT' });
    expect(
      mismatch.sent
        .slice(before)
        .some((item) => item.kind === 'spawn-pipeline'),
    ).toBe(false);
  });

  it('routes live consumer facts once and rejects changed immutable facts', async () => {
    const harness = pipelineHarness(() => 1, false, true);
    const produced = await spawned(
      harness,
      acceptOutput,
      consumerPipelineConfig(2),
    );
    for (const fact of [
      consumerEof(0),
      consumerClosure(0),
      consumerSettlement(0),
      {
        kind: 'stage-exit',
        operationId: 'op',
        stageIndex: 1,
        exitCode: 0,
        signal: null,
        atNativeMs: 13,
        certainty: 'proved',
        terminated: false,
        timedOut: false,
      },
      consumerDecision(1, 1),
    ])
      sendConsumer(harness, fact);
    expect(produced.consumer.map((fact) => fact.kind)).toEqual([
      'producer-eof',
      'consumer-closure',
      'relay-settlement',
      'retirement',
    ]);
    expect(produced.failures).toEqual([]);
    sendConsumer(harness, consumerEof(0));
    sendConsumer(harness, consumerClosure(0));
    expect(produced.consumer).toHaveLength(4);
    sendConsumer(harness, { ...consumerClosure(0), readPrefix: 9 });
    expect(produced.failures).toContain('PROTOCOL_VIOLATION');
    expect(produced.consumer).toHaveLength(4);
  });

  it('rejects consumer facts on a strict channel and maps native errors', async () => {
    const strict = pipelineHarness();
    const strictProduced = await spawned(strict, acceptOutput);
    sendConsumer(strict, consumerEof(0));
    expect(strictProduced.failures).toContain('PROTOCOL_VIOLATION');
    expect(strictProduced.consumer).toEqual([]);

    const harness = pipelineHarness(() => 1, false, true);
    const produced = await spawned(
      harness,
      acceptOutput,
      consumerPipelineConfig(2),
    );
    sendConsumer(harness, {
      ...consumerSettlement(0),
      state: 'failed',
      writtenPrefix: 4,
      discarded: [{ from: 4, to: 5 }],
      error: {
        code: 'NATIVE_BROKEN',
        phase: 'read',
        message: 'relay broke',
        retryable: false,
      },
    });
    expect(produced.failures).toEqual([]);
    expect(produced.consumer).toHaveLength(1);
    const fact = produced.consumer[0]!;
    expect(fact.kind).toBe('relay-settlement');
    if (fact.kind === 'relay-settlement')
      expect(fact.error).toMatchObject({
        code: 'NATIVE_ERROR',
        nativeCode: 'NATIVE_BROKEN',
      });
  });

  it('recovers a dropped STATUS stream transactionally in dependency order', async () => {
    const harness = pipelineHarness(() => 1, false, true, 3);
    const produced = await spawned(
      harness,
      acceptOutput,
      consumerPipelineConfig(),
    );
    const record = consumerTerminalRecord();
    sendTerminal(harness, record);
    expect(produced.failures).toEqual([]);
    expect(produced.exits.map((fact) => fact.stageIndex)).toEqual([1, 2, 0]);
    expect(produced.consumer.map((fact) => fact.kind)).toEqual([
      'producer-eof',
      'producer-eof',
      'consumer-closure',
      'consumer-closure',
      'relay-settlement',
      'relay-settlement',
      'retirement',
      'retirement',
      'retirement-stop',
      'retirement-stop',
    ]);
    expect(produced.consumer.at(-1)).toMatchObject({
      kind: 'retirement-stop',
      decisionSequence: 2,
      stageIndex: 1,
      revision: 1,
    });
    expect(produced.finalExits).toEqual([{ exitCode: 0, atNativeMs: 7 }]);
    expect(produced.cleanups).toHaveLength(1);
    expect(produced.cleanups[0]).toMatchObject({ complete: true });

    sendTerminal(harness, record);
    expect(produced.failures).toEqual([]);
    expect(produced.exits).toHaveLength(3);
    expect(produced.consumer).toHaveLength(10);
    expect(produced.finalExits).toHaveLength(1);
  });

  it('leaves ownership uncertain when a complete record carries malformed proof', async () => {
    const harness = pipelineHarness(() => 1, false, true);
    const produced = await spawned(
      harness,
      acceptOutput,
      consumerPipelineConfig(2),
    );
    sendTerminal(harness, {
      stagesComplete: true,
      exitCode: 0,
      stages: [terminalRow(0, 30), terminalRow(1, 7)],
      cleanup: {
        jobEmptiness: 'empty',
        pendingIo: 'none',
        finalization: 'complete',
      },
      consumer: {
        producerEofs: [consumerEof(0)],
        closures: [],
        settlements: [{ ...consumerSettlement(0), writtenPrefix: 9 }],
        retirements: [],
        stops: [],
      },
    });
    expect(produced.failures).toContain('PROTOCOL_VIOLATION');
    expect(produced.consumer).toEqual([]);
    expect(produced.exits).toEqual([]);
    expect(produced.finalExits).toEqual([]);
    expect(produced.cleanups).toEqual([]);
    const channel = harness.internals.operations.get('op') as unknown as {
      pipeline: { consumerLedger: { snapshot(): { settlements: unknown[] } } };
    };
    expect(channel.pipeline.consumerLedger.snapshot().settlements).toEqual([]);
  });

  it('coalesces pending stop revisions behind the launch barrier', async () => {
    const harness = pipelineHarness(() => 1, false, true);
    const config = consumerPipelineConfig(2);
    const { claim, allocation } = await allocatePipeline(harness, config);
    harness.replies.delete('spawn-pipeline');
    const consumer: PipelineConsumerFact[] = [];
    const pending = harness.backend.spawnPipeline!({
      claim,
      config,
      streams: allocation,
      input: { maxWriteBytes: 65_536, highWaterMark: 65_536, overshoot: 0 },
      deadlineNativeMs: 1_000,
      onOutput: acceptOutput,
      onProducerEnd: () => undefined,
      onStageExit: () => undefined,
      onExit: () => undefined,
      onDeadline: () => undefined,
      onCleanup: () => undefined,
      onFailure: () => undefined,
      onConsumerFact: (fact) => consumer.push(fact),
    });
    await waitUntil(() =>
      harness.sent.some((item) => item.kind === 'spawn-pipeline'),
    );
    for (const fact of [
      consumerEof(0),
      consumerClosure(0),
      consumerSettlement(0),
      {
        kind: 'stage-exit',
        operationId: 'op',
        stageIndex: 1,
        exitCode: 0,
        signal: null,
        atNativeMs: 13,
        certainty: 'proved',
        terminated: false,
        timedOut: false,
      },
      {
        kind: 'stage-exit',
        operationId: 'op',
        stageIndex: 0,
        exitCode: 0,
        signal: null,
        atNativeMs: 14,
        certainty: 'proved',
        terminated: false,
        timedOut: false,
      },
      consumerDecision(1, 1),
      consumerStop(1, 0, 1, { status: 'requested' }),
      consumerStop(1, 0, 2),
    ])
      sendConsumer(harness, fact);
    const channel = harness.internals.operations.get('op') as unknown as {
      pipeline: { pendingEvents: unknown[] };
    };
    expect(channel.pipeline.pendingEvents).toHaveLength(7);
    expect(consumer).toEqual([]);
    const request = harness.sent.find(
      (item) => item.kind === 'spawn-pipeline',
    )!;
    harness.internals.settle(String(request.payload['requestId']), {
      accepted: true,
      operationId: 'op',
      requestId: request.payload['requestId'],
      stages: [
        { index: 0, state: 'launched', error: null },
        { index: 1, state: 'launched', error: null },
      ],
    });
    await pending;
    expect(consumer.map((fact) => fact.kind)).toEqual([
      'producer-eof',
      'consumer-closure',
      'relay-settlement',
      'retirement',
      'retirement-stop',
    ]);
    expect(consumer.at(-1)).toMatchObject({ revision: 2 });
    sendConsumer(harness, consumerStop(1, 0, 1, { status: 'requested' }));
    expect(consumer).toHaveLength(5);
  });

  it('never reports consumer cleanup complete before relay proof', async () => {
    const bare = pipelineHarness(() => 1, false, true, 3);
    const bareSpawn = await spawned(
      bare,
      acceptOutput,
      consumerPipelineConfig(),
    );
    expect(await bare.backend.release(bareSpawn.claim)).toMatchObject({
      complete: false,
      certainty: 'uncertain',
    });
    // The retained channel can still observe the late terminal proof.
    expect(bare.internals.operations.has('op')).toBe(true);
    sendTerminal(bare, consumerTerminalRecord('completed'));
    expect(await bare.backend.release(bareSpawn.claim)).toMatchObject({
      complete: true,
      certainty: 'proved',
    });

    const stopping = pipelineHarness(() => 1, false, true, 3);
    const stoppingSpawn = await spawned(
      stopping,
      acceptOutput,
      consumerPipelineConfig(),
    );
    sendTerminal(stopping, consumerTerminalRecord('requested'));
    expect(await stopping.backend.release(stoppingSpawn.claim)).toMatchObject({
      complete: false,
      certainty: 'uncertain',
    });
  });

  it('keeps a completed stop after the raw target exit observed before it', async () => {
    const harness = pipelineHarness(() => 1, false, true);
    const config = consumerPipelineConfig(2);
    const { claim, allocation } = await allocatePipeline(harness, config);
    harness.replies.delete('spawn-pipeline');
    const events: string[] = [];
    const failures: string[] = [];
    const pending = harness.backend.spawnPipeline!({
      claim,
      config,
      streams: allocation,
      input: { maxWriteBytes: 65_536, highWaterMark: 65_536, overshoot: 0 },
      deadlineNativeMs: 1_000,
      onOutput: acceptOutput,
      onProducerEnd: () => undefined,
      onStageLaunch: (fact) => events.push(`launch:${fact.stageIndex}`),
      onStageExit: (fact) => events.push(`exit:${fact.stageIndex}`),
      onExit: () => events.push('final'),
      onDeadline: () => undefined,
      onCleanup: () => undefined,
      onFailure: (reason) => failures.push(reason.code),
      onConsumerFact: (fact) =>
        events.push(
          fact.kind === 'retirement-stop' ? `stop:${fact.revision}` : fact.kind,
        ),
    });
    await waitUntil(() =>
      harness.sent.some((item) => item.kind === 'spawn-pipeline'),
    );
    for (const fact of [
      consumerClosure(0),
      {
        kind: 'stage-exit',
        operationId: 'op',
        stageIndex: 1,
        exitCode: 0,
        signal: null,
        atNativeMs: 12,
        certainty: 'proved',
        terminated: false,
        timedOut: false,
      },
      consumerDecision(1, 1),
      consumerStop(1, 0, 1, { status: 'requested', atNativeMs: 22 }),
      {
        kind: 'stage-exit',
        operationId: 'op',
        stageIndex: 0,
        exitCode: 7,
        signal: null,
        atNativeMs: 23,
        certainty: 'proved',
        terminated: true,
        timedOut: false,
      },
      consumerStop(1, 0, 2, { atNativeMs: 24 }),
    ])
      sendConsumer(harness, fact);
    expect(failures).toEqual([]);
    expect(events).toEqual([]);
    const channel = harness.internals.operations.get('op') as unknown as {
      pipeline: { pendingEvents: unknown[] };
    };
    expect(channel.pipeline.pendingEvents).toHaveLength(5);
    const request = harness.sent.find(
      (item) => item.kind === 'spawn-pipeline',
    )!;
    harness.internals.settle(String(request.payload['requestId']), {
      accepted: true,
      operationId: 'op',
      requestId: request.payload['requestId'],
      stages: [
        { index: 0, state: 'launched', error: null },
        { index: 1, state: 'launched', error: null },
      ],
    });
    await pending;
    expect(events).toEqual([
      'launch:0',
      'launch:1',
      'consumer-closure',
      'exit:1',
      'retirement',
      'exit:0',
      'stop:2',
    ]);
  });

  it('maps a terminal native error exactly as live STATUS without mutating it', async () => {
    const harness = pipelineHarness(() => 1, false, true);
    const produced = await spawned(
      harness,
      acceptOutput,
      consumerPipelineConfig(2),
    );
    const rawError = {
      code: 'NATIVE_BROKEN',
      phase: 'read',
      message: 'relay broke',
      retryable: false,
    };
    const failed = {
      ...consumerSettlement(0),
      state: 'failed',
      writtenPrefix: 4,
      discarded: [{ from: 4, to: 5 }],
      error: rawError,
    };
    const record = {
      stagesComplete: true,
      exitCode: 0,
      stages: [terminalRow(0, 30), terminalRow(1, 8)],
      cleanup: {
        jobEmptiness: 'empty',
        pendingIo: 'none',
        finalization: 'complete',
      },
      consumer: {
        producerEofs: [consumerEof(0)],
        closures: [],
        settlements: [failed],
        retirements: [],
        stops: [],
      },
    };
    sendTerminal(harness, record);
    expect(produced.failures).toEqual([]);
    expect(produced.consumer).toContainEqual(
      expect.objectContaining({
        kind: 'relay-settlement',
        error: expect.objectContaining({
          code: 'NATIVE_ERROR',
          nativeCode: 'NATIVE_BROKEN',
          certainty: 'proved',
        }),
      }),
    );
    expect(record.consumer.settlements[0]!.error).toEqual(rawError);
  });

  it('rejects a malformed terminal cleanup before committing anything', async () => {
    const malformed = [
      {
        jobEmptiness: 'empty',
        pendingIo: 'none',
        finalization: 'complete',
        certainty: 'invalid-value',
      },
      {
        jobEmptiness: 'empty',
        pendingIo: 'invalid-value',
        finalization: 'complete',
      },
    ];
    for (const cleanup of malformed) {
      const harness = pipelineHarness(() => 1, false, true);
      const produced = await spawned(
        harness,
        acceptOutput,
        consumerPipelineConfig(2),
      );
      sendTerminal(harness, {
        stagesComplete: true,
        exitCode: 0,
        stages: [terminalRow(0, 30), terminalRow(1, 8)],
        cleanup,
        consumer: {
          producerEofs: [consumerEof(0)],
          closures: [],
          settlements: [consumerSettlement(0)],
          retirements: [],
          stops: [],
        },
      });
      expect(produced.failures).toContain('PROTOCOL_VIOLATION');
      expect(produced.consumer).toEqual([]);
      expect(produced.exits).toEqual([]);
      expect(produced.finalExits).toEqual([]);
      expect(produced.cleanups).toEqual([]);
      const channel = harness.internals.operations.get('op') as unknown as {
        pipeline: {
          consumerLedger: { snapshot(): { settlements: unknown[] } };
        };
      };
      expect(channel.pipeline.consumerLedger.snapshot().settlements).toEqual(
        [],
      );
    }

    const harness = pipelineHarness(() => 1, false, true);
    const produced = await spawned(
      harness,
      acceptOutput,
      consumerPipelineConfig(2),
    );
    sendTerminal(harness, {
      stagesComplete: true,
      exitCode: 0,
      stages: [terminalRow(0, 30), terminalRow(1, 8)],
      cleanup: {
        jobEmptiness: 'empty',
        pendingIo: 'none',
        finalization: 'complete',
        certainty: 'pending',
      },
      consumer: {
        producerEofs: [consumerEof(0)],
        closures: [],
        settlements: [consumerSettlement(0)],
        retirements: [],
        stops: [],
      },
    });
    expect(produced.failures).toEqual([]);
    expect(produced.cleanups).toEqual([
      expect.objectContaining({ complete: false, certainty: 'uncertain' }),
    ]);
  });

  it('rejects recovered launch rows that contradict a retained partial launch', async () => {
    const harness = pipelineHarness(() => 1, false, true);
    const launchError = {
      code: 'NATIVE_ERROR',
      phase: 'launch',
      message: 'stage launch failed',
      retryable: false,
    };
    harness.replies.set('spawn-pipeline', {
      accepted: false,
      error: launchError,
      stages: [
        { index: 0, state: 'launched', error: null },
        { index: 1, state: 'failed', error: launchError },
      ],
    });
    const config = consumerPipelineConfig(2);
    const { claim, allocation } = await allocatePipeline(harness, config);
    const events: string[] = [];
    const failures: string[] = [];
    const pending = harness.backend.spawnPipeline!({
      claim,
      config,
      streams: allocation,
      input: { maxWriteBytes: 65_536, highWaterMark: 65_536, overshoot: 0 },
      deadlineNativeMs: 1_000,
      onOutput: acceptOutput,
      onProducerEnd: () => undefined,
      onStageLaunch: (fact) => events.push(`launch:${fact.stageIndex}`),
      onStageExit: (fact) => events.push(`exit:${fact.stageIndex}`),
      onExit: () => events.push('final'),
      onDeadline: () => undefined,
      onCleanup: () => undefined,
      onFailure: (reason) => failures.push(reason.code),
      onConsumerFact: (fact) => events.push(fact.kind),
    });
    await expect(pending).rejects.toMatchObject({ code: 'NATIVE_ERROR' });
    events.length = 0;
    const channel = harness.internals.operations.get('op') as unknown as {
      pipeline: {
        launchComplete: boolean;
        launchFacts: ReadonlyArray<{ state: string }>;
        launched: Set<number>;
      };
    };
    expect(channel.pipeline.launchComplete).toBe(false);
    const emptyConsumer = {
      producerEofs: [],
      closures: [],
      settlements: [],
      retirements: [],
      stops: [],
    };
    const cleanup = {
      jobEmptiness: 'empty',
      pendingIo: 'none',
      finalization: 'complete',
    };
    sendTerminal(harness, {
      stagesComplete: true,
      exitCode: 0,
      stages: [terminalRow(0, 30), terminalRow(1, 8)],
      cleanup,
      consumer: emptyConsumer,
    });
    expect(failures).toContain('PROTOCOL_VIOLATION');
    expect(events).toEqual([]);
    expect(channel.pipeline.launchComplete).toBe(false);
    expect(channel.pipeline.launchFacts[1]).toMatchObject({ state: 'failed' });

    sendTerminal(harness, {
      stagesComplete: false,
      exitCode: null,
      stages: [
        terminalRow(0, 30),
        terminalRow(1, 8, {
          launched: false,
          exitCode: null,
          atNativeMs: null,
          certainty: 'uncertain',
        }),
      ],
      cleanup,
      consumer: emptyConsumer,
    });
    expect(failures).toEqual(['PROTOCOL_VIOLATION']);
    expect(events).toEqual(['exit:0']);
    expect(channel.pipeline.launched.has(1)).toBe(false);
  });

  it('never lets a later record drop a recovered launch without an observed exit', async () => {
    const harness = pipelineHarness(() => 1, false, true);
    harness.replies.delete('spawn-pipeline');
    const config = consumerPipelineConfig(2);
    const { claim, allocation } = await allocatePipeline(harness, config);
    const failures: string[] = [];
    const exits: number[] = [];
    const pending = harness.backend.spawnPipeline!({
      claim,
      config,
      streams: allocation,
      input: { maxWriteBytes: 65_536, highWaterMark: 65_536, overshoot: 0 },
      deadlineNativeMs: 1_000,
      onOutput: acceptOutput,
      onProducerEnd: () => undefined,
      onStageExit: (fact) => exits.push(fact.stageIndex),
      onExit: () => undefined,
      onDeadline: () => undefined,
      onCleanup: () => undefined,
      onFailure: (reason) => failures.push(reason.code),
      onConsumerFact: () => undefined,
    });
    await waitUntil(() =>
      harness.sent.some((item) => item.kind === 'spawn-pipeline'),
    );
    const record = (stage0: Record<string, unknown>) => ({
      stagesComplete: false,
      exitCode: null,
      stages: [
        terminalRow(0, 30, stage0),
        terminalRow(1, 8, {
          launched: false,
          exitCode: null,
          atNativeMs: null,
          certainty: 'uncertain',
        }),
      ],
      cleanup: {
        jobEmptiness: 'empty',
        pendingIo: 'none',
        finalization: 'complete',
      },
      consumer: {
        producerEofs: [],
        closures: [],
        settlements: [],
        retirements: [],
        stops: [],
      },
    });
    sendTerminal(
      harness,
      record({ exitCode: null, atNativeMs: null, certainty: 'uncertain' }),
    );
    expect(failures).toEqual([]);
    const channel = harness.internals.operations.get('op') as unknown as {
      pipeline: { launched: Set<number> };
    };
    expect(channel.pipeline.launched.has(0)).toBe(true);

    sendTerminal(harness, record({ launched: false }));
    expect(failures).toContain('PROTOCOL_VIOLATION');
    expect(exits).toEqual([]);
    expect(channel.pipeline.launched.has(0)).toBe(true);

    const request = harness.sent.find(
      (item) => item.kind === 'spawn-pipeline',
    )!;
    harness.internals.settle(String(request.payload['requestId']), {
      accepted: true,
      operationId: 'op',
      requestId: request.payload['requestId'],
      stages: [
        { index: 0, state: 'launched', error: null },
        { index: 1, state: 'launched', error: null },
      ],
    });
    await pending;
  });

  it('orders a retained undelivered target exit after its recovered decision', async () => {
    const harness = pipelineHarness(() => 1, false, true);
    harness.replies.delete('spawn-pipeline');
    const config = consumerPipelineConfig(2);
    const { claim, allocation } = await allocatePipeline(harness, config);
    const events: string[] = [];
    const failures: string[] = [];
    const exits: number[] = [];
    const cleanups: unknown[] = [];
    const finalExits: Array<{ exitCode: number | null; atNativeMs: number }> =
      [];
    const pending = harness.backend.spawnPipeline!({
      claim,
      config,
      streams: allocation,
      input: { maxWriteBytes: 65_536, highWaterMark: 65_536, overshoot: 0 },
      deadlineNativeMs: 1_000,
      onOutput: acceptOutput,
      onProducerEnd: () => undefined,
      onStageLaunch: (fact) => events.push(`launch:${fact.stageIndex}`),
      onStageExit: (fact) => {
        exits.push(fact.stageIndex);
        events.push(`exit:${fact.stageIndex}`);
      },
      onExit: (fact) => {
        finalExits.push({
          exitCode: fact.exitCode,
          atNativeMs: fact.atNativeMs,
        });
        events.push('final');
      },
      onDeadline: () => undefined,
      onCleanup: (facts) => cleanups.push(facts),
      onFailure: (reason) => failures.push(reason.code),
      onConsumerFact: (fact) => events.push(fact.kind),
    });
    await waitUntil(() =>
      harness.sent.some((item) => item.kind === 'spawn-pipeline'),
    );
    sendConsumer(harness, {
      kind: 'stage-exit',
      operationId: 'op',
      stageIndex: 0,
      exitCode: 7,
      signal: null,
      atNativeMs: 30,
      certainty: 'proved',
      terminated: true,
      timedOut: false,
    });
    expect(events).toEqual([]);
    const record = (stops: unknown[]) => ({
      stagesComplete: true,
      exitCode: 0,
      stages: [
        terminalRow(0, 30, { exitCode: 7, terminated: true }),
        terminalRow(1, 8),
      ],
      cleanup: {
        jobEmptiness: 'empty',
        pendingIo: 'none',
        finalization: 'complete',
      },
      consumer: {
        producerEofs: [consumerEof(0)],
        closures: [],
        settlements: [consumerSettlement(0)],
        retirements: [consumerDecision(1, 1)],
        stops,
      },
    });
    // Before the launch decision the committed target still owes its stop.
    sendTerminal(harness, record([]));
    expect(events).toEqual(['launch:0', 'launch:1']);
    expect(cleanups).toEqual([
      expect.objectContaining({ complete: false, certainty: 'uncertain' }),
    ]);
    sendTerminal(harness, record([consumerStop(1, 0, 6)]));
    expect(cleanups).toEqual([
      expect.objectContaining({ complete: false, certainty: 'uncertain' }),
      expect.objectContaining({ complete: true, certainty: 'proved' }),
    ]);
    const request = harness.sent.find(
      (item) => item.kind === 'spawn-pipeline',
    )!;
    harness.internals.settle(String(request.payload['requestId']), {
      accepted: true,
      operationId: 'op',
      requestId: request.payload['requestId'],
      stages: [
        { index: 0, state: 'launched', error: null },
        { index: 1, state: 'launched', error: null },
      ],
    });
    await pending;
    expect(failures).toEqual([]);
    expect(events).toEqual([
      'launch:0',
      'launch:1',
      'exit:1',
      'producer-eof',
      'relay-settlement',
      'retirement',
      'exit:0',
      'retirement-stop',
      'final',
    ]);
    expect(exits).toEqual([1, 0]);
    expect(finalExits).toEqual([{ exitCode: 0, atNativeMs: 8 }]);
  });

  it('keeps generic cleanup pending while a committed target has no stop fact', async () => {
    const harness = pipelineHarness(() => 1, false, true);
    const produced = await spawned(
      harness,
      acceptOutput,
      consumerPipelineConfig(2),
    );
    sendTerminal(harness, {
      stagesComplete: true,
      exitCode: 0,
      stages: [terminalRow(0, 30), terminalRow(1, 8)],
      cleanup: {
        jobEmptiness: 'empty',
        pendingIo: 'none',
        finalization: 'complete',
      },
      consumer: {
        producerEofs: [consumerEof(0)],
        closures: [],
        settlements: [consumerSettlement(0)],
        retirements: [consumerDecision(1, 1)],
        stops: [],
      },
    });
    expect(produced.failures).toEqual([]);
    expect(produced.consumer.map((fact) => fact.kind)).toEqual([
      'producer-eof',
      'relay-settlement',
      'retirement',
    ]);
    expect(produced.cleanups).toEqual([
      expect.objectContaining({ complete: false, certainty: 'uncertain' }),
    ]);
    expect(await harness.backend.release(produced.claim)).toMatchObject({
      complete: false,
      certainty: 'uncertain',
    });
    expect(harness.internals.operations.has('op')).toBe(true);

    sendConsumer(harness, consumerStop(1, 0, 1));
    expect(await harness.backend.release(produced.claim)).toMatchObject({
      complete: true,
      certainty: 'proved',
    });
    expect(harness.internals.operations.has('op')).toBe(false);
  });

  it('permits exact worker teardown without consumer facts, and only from proof', async () => {
    // The close path is bounded by the native clock. This fixture advances it
    // only while the unproved close is attempted, so the missing producer
    // proof is modelled explicitly instead of relying on absent fake transports.
    let now = 1;
    let advancing = false;
    const harness = pipelineHarness(
      () => {
        if (advancing) now += 2_000;
        return now;
      },
      false,
      true,
    );
    const produced = await spawned(
      harness,
      acceptOutput,
      consumerPipelineConfig(2),
    );
    const internal = harness.backend as unknown as {
      bootstrap: OwnershipBootstrap;
      workerToken: string | null;
      ownerProof: OwnershipSnapshot | null;
      control: unknown;
      data: unknown;
      watchOwner(token: string): void;
    };
    let listener:
      | ((token: string, snapshot: OwnershipSnapshot) => void)
      | undefined;
    internal.bootstrap.subscribe = (callback) => {
      listener = callback;
      return () => undefined;
    };
    internal.workerToken = 'token';
    internal.watchOwner('token');

    listener!(
      'token',
      ownershipSnapshot({ ...PROVED_CLEANUP, certainty: 'uncertain' }),
    );
    expect(internal.ownerProof).toBeNull();
    advancing = true;
    const unproved = await harness.backend.release(produced.claim);
    advancing = false;
    expect(unproved).toMatchObject({
      complete: false,
      certainty: 'uncertain',
    });
    expect(harness.internals.operations.has('op')).toBe(true);
    expect(harness.internals.reservations.has('op')).toBe(true);
    expect(produced.consumer).toEqual([]);

    listener!('token', ownershipSnapshot(PROVED_CLEANUP));
    expect(internal.ownerProof).not.toBeNull();
    internal.control = null;
    internal.data = null;
    expect(await harness.backend.release(produced.claim)).toMatchObject({
      complete: true,
      certainty: 'proved',
    });
    expect(harness.internals.operations.has('op')).toBe(false);
    expect(harness.internals.reservations.has('op')).toBe(false);
    expect(produced.consumer).toEqual([]);

    const strict = pipelineHarness();
    const strictProduced = await spawned(strict, acceptOutput);
    expect(await strict.backend.release(strictProduced.claim)).toMatchObject({
      complete: true,
      certainty: 'proved',
    });
  });
});

describe('I42 cleanup snapshot replay', () => {
  function deferred(): { promise: Promise<void>; open: () => void } {
    let open: () => void = () => undefined;
    const promise = new Promise<void>((resolve) => {
      open = resolve;
    });
    return { promise, open };
  }

  const cleanupDims = {
    jobEmptiness: 'empty',
    pendingIo: 'none',
    finalization: 'complete',
  };
  const snapshotOf = (overrides: Record<string, unknown> = {}) => ({
    producerEofs: [],
    closures: [],
    settlements: [],
    retirements: [],
    stops: [],
    ...overrides,
  });
  const stageExit = (stageIndex: number, atNativeMs: number, exitCode = 0) => ({
    kind: 'stage-exit',
    operationId: 'op',
    stageIndex,
    exitCode,
    signal: null,
    atNativeMs,
    certainty: 'proved',
    terminated: exitCode !== 0,
    timedOut: false,
  });
  const cleanupReply = (
    options: {
      snapshot?: Record<string, unknown> | null;
      top?: Record<string, unknown> | null;
      cleanup?: Record<string, unknown>;
      stdin?: Record<string, unknown>;
      found?: boolean;
    } = {},
  ) => ({
    v: 1,
    epoch: 1,
    kind: 'cleanup',
    operationId: 'op',
    ...(options.found === undefined ? {} : { found: options.found }),
    cleanup:
      options.found === false
        ? null
        : {
            termination: 'observed',
            ...cleanupDims,
            certainty: 'proved',
            ...(options.snapshot === undefined || options.snapshot === null
              ? {}
              : { consumer: options.snapshot }),
            ...(options.cleanup ?? {}),
          },
    ...(options.top === undefined || options.top === null
      ? {}
      : { consumer: options.top }),
    ...(options.stdin === undefined ? {} : { stdin: options.stdin }),
  });
  const terminalRecord = (
    consumer: Record<string, unknown>,
    stages: unknown[] = [terminalRow(0, 30), terminalRow(1, 8)],
    overrides: Record<string, unknown> = {},
  ) => ({
    stagesComplete: true,
    exitCode: 0,
    stages,
    cleanup: cleanupDims,
    consumer,
    ...overrides,
  });
  const consumerChannel = (h: ReturnType<typeof pipelineHarness>) =>
    h.internals.operations.get('op') as unknown as {
      cleanup: unknown;
      stdinWritten: number;
      pipeline: {
        consumerLedger: { snapshot(): unknown };
        stageExits: Map<number, unknown>;
      };
    };

  async function manualSpawn(
    h: ReturnType<typeof pipelineHarness>,
    config: PipelineLaunchConfig,
    hooks: {
      onStageLaunch?: (fact: { stageIndex: number }) => void;
      onStageExit?: (fact: { stageIndex: number }) => void;
      onConsumerFact?: (fact: PipelineConsumerFact) => void;
      onExit?: () => void;
      onFailure?: (reason: { code: string }) => void;
      onCleanup?: (facts: unknown) => void;
    } = {},
    holdAck = false,
  ) {
    const { claim, allocation } = await allocatePipeline(h, config);
    if (holdAck) h.replies.delete('spawn-pipeline');
    const pending = h.backend.spawnPipeline!({
      claim,
      config,
      streams: allocation,
      input: { maxWriteBytes: 65_536, highWaterMark: 65_536, overshoot: 0 },
      deadlineNativeMs: 1_000,
      onOutput: acceptOutput,
      onProducerEnd: () => undefined,
      onStageLaunch: hooks.onStageLaunch ?? (() => undefined),
      onStageExit: hooks.onStageExit ?? (() => undefined),
      onExit: hooks.onExit ?? (() => undefined),
      onDeadline: () => undefined,
      onCleanup: hooks.onCleanup ?? (() => undefined),
      onFailure: hooks.onFailure ?? (() => undefined),
      onConsumerFact: hooks.onConsumerFact ?? (() => undefined),
    });
    return { claim, allocation, pending };
  }

  async function settleAck(
    h: ReturnType<typeof pipelineHarness>,
    stageCount: number,
  ): Promise<void> {
    const request = h.sent.find((item) => item.kind === 'spawn-pipeline')!;
    h.internals.settle(String(request.payload['requestId']), {
      accepted: true,
      operationId: 'op',
      requestId: request.payload['requestId'],
      stages: Array.from({ length: stageCount }, (_unused, index) => ({
        index,
        state: 'launched',
        error: null,
      })),
    });
  }

  it('1. recovers a late settlement and completed stop from a nested query once', async () => {
    const harness = pipelineHarness(() => 1, false, true);
    const produced = await spawned(
      harness,
      acceptOutput,
      consumerPipelineConfig(2),
    );
    sendTerminal(
      harness,
      terminalRecord({
        producerEofs: [consumerEof(0)],
        closures: [consumerClosure(0)],
        settlements: [],
        retirements: [consumerDecision(1, 1)],
        stops: [],
      }),
    );
    expect(produced.failures).toEqual([]);
    expect(produced.cleanups.at(-1)).toMatchObject({
      complete: false,
      certainty: 'uncertain',
    });
    harness.setQueryReply(
      cleanupReply({
        snapshot: snapshotOf({
          producerEofs: [consumerEof(0)],
          closures: [consumerClosure(0)],
          settlements: [consumerSettlement(0)],
          retirements: [consumerDecision(1, 1)],
          stops: [consumerStop(1, 0, 5)],
        }),
        stdin: { acceptedBytes: 9, writtenBytes: 4, discardedBytes: 5 },
      }),
    );
    await harness.backend.cleanup(produced.claim);
    await waitUntil(
      () =>
        (produced.cleanups.at(-1) as { complete: boolean } | undefined)
          ?.complete === true,
    );
    expect(produced.consumer.map((fact) => fact.kind)).toEqual([
      'producer-eof',
      'consumer-closure',
      'retirement',
      'relay-settlement',
      'retirement-stop',
    ]);
    expect(produced.consumer.at(-1)).toMatchObject({ revision: 5 });
    expect(consumerChannel(harness).stdinWritten).toBe(4);

    const count = produced.consumer.length;
    const cleanups = produced.cleanups.length;
    const queries = harness.sent.filter(
      (item) => item.kind === 'cleanup-query',
    ).length;
    await harness.backend.cleanup(produced.claim);
    await waitUntil(
      () =>
        harness.sent.filter((item) => item.kind === 'cleanup-query').length >
        queries,
    );
    await waitUntil(() => produced.cleanups.length > cleanups);
    expect(produced.consumer).toHaveLength(count);
    expect(produced.failures).toEqual([]);
  });

  it('2. accepts nested-only, top-only and equal dual snapshots and rejects conflicting or invalid copies atomically', async () => {
    const seed = async () => {
      const harness = pipelineHarness(() => 1, false, true);
      const produced = await spawned(
        harness,
        acceptOutput,
        consumerPipelineConfig(2),
      );
      sendTerminal(
        harness,
        terminalRecord({
          producerEofs: [consumerEof(0)],
          closures: [consumerClosure(0)],
          settlements: [],
          retirements: [consumerDecision(1, 1)],
          stops: [],
        }),
      );
      return { harness, produced };
    };
    const late = () =>
      snapshotOf({
        producerEofs: [consumerEof(0)],
        closures: [consumerClosure(0)],
        settlements: [consumerSettlement(0)],
        retirements: [consumerDecision(1, 1)],
        stops: [consumerStop(1, 0, 1)],
      });
    for (const shape of ['nested', 'top', 'dual'] as const) {
      const { harness, produced } = await seed();
      const facts = late();
      harness.setQueryReply(
        cleanupReply(
          shape === 'nested'
            ? { snapshot: facts }
            : shape === 'top'
              ? { top: facts }
              : { snapshot: facts, top: facts },
        ),
      );
      await harness.backend.cleanup(produced.claim);
      await waitUntil(
        () =>
          (produced.consumer.at(-1) as { kind: string } | undefined)?.kind ===
          'retirement-stop',
      );
      expect(produced.failures).toEqual([]);
      expect(
        produced.consumer.filter((fact) => fact.kind === 'relay-settlement'),
      ).toHaveLength(1);
      expect(
        produced.consumer.filter((fact) => fact.kind === 'retirement-stop'),
      ).toHaveLength(1);
    }

    for (const mode of ['conflict', 'invalid'] as const) {
      const { harness, produced } = await seed();
      const channel = consumerChannel(harness);
      const ledgerBefore = JSON.stringify(
        channel.pipeline.consumerLedger.snapshot(),
      );
      const consumerBefore = produced.consumer.length;
      const cleanupsBefore = produced.cleanups.length;
      const invalid = snapshotOf({
        producerEofs: [{ ...consumerEof(0), retainedBytes: 1 }],
        closures: [{ ...consumerClosure(0), writtenPrefix: 4 }],
        settlements: [
          {
            ...consumerSettlement(0),
            writtenPrefix: 4,
            discarded: [{ from: 4, to: 5 }],
          },
        ],
        retirements: [consumerDecision(1, 1)],
        stops: [consumerStop(1, 0, 1)],
      });
      harness.setQueryReply(
        cleanupReply({
          snapshot: late(),
          top:
            mode === 'conflict'
              ? invalid
              : snapshotOf({
                  ...late(),
                  stops: [
                    {
                      ...consumerStop(1, 0, 1),
                      status: 'failed',
                      error: { code: 'NATIVE_BROKEN' },
                    },
                  ],
                }),
          stdin: { acceptedBytes: 5, writtenBytes: 2, discardedBytes: 3 },
        }),
      );
      await harness.backend.cleanup(produced.claim);
      await waitUntil(() => produced.failures.length > 0);
      expect(produced.failures).toContain('PROTOCOL_VIOLATION');
      expect(produced.consumer).toHaveLength(consumerBefore);
      expect(produced.cleanups).toHaveLength(cleanupsBefore);
      expect(channel.stdinWritten).toBe(0);
      expect(JSON.stringify(channel.pipeline.consumerLedger.snapshot())).toBe(
        ledgerBefore,
      );
    }
  });

  it('3. normalizes query settlement and stop errors and rejects malformed cleanup or error after a valid prefix', async () => {
    const harness = pipelineHarness(() => 1, false, true);
    const produced = await spawned(
      harness,
      acceptOutput,
      consumerPipelineConfig(2),
    );
    sendConsumer(harness, stageExit(1, 13));
    const failedSettlement = {
      ...consumerSettlement(0),
      state: 'failed',
      writtenPrefix: 5,
      readPrefix: 5,
      discarded: [],
      error: {
        code: 'NATIVE_BROKEN',
        phase: 'read',
        message: 'relay broke',
        retryable: false,
      },
    };
    const failedStop = consumerStop(1, 0, 3, {
      status: 'failed',
      error: {
        code: 'NATIVE_BROKEN',
        phase: 'cleanup',
        message: 'stop broke',
        retryable: false,
      },
    });
    harness.setQueryReply(
      cleanupReply({
        snapshot: snapshotOf({
          producerEofs: [consumerEof(0)],
          closures: [consumerClosure(0)],
          settlements: [failedSettlement],
          retirements: [consumerDecision(1, 1)],
          stops: [failedStop],
        }),
      }),
    );
    await harness.backend.cleanup(produced.claim);
    await waitUntil(() =>
      produced.consumer.some((fact) => fact.kind === 'retirement-stop'),
    );
    expect(produced.failures).toEqual([]);
    expect(
      produced.consumer.find((fact) => fact.kind === 'relay-settlement'),
    ).toMatchObject({
      state: 'failed',
      error: expect.objectContaining({
        code: 'NATIVE_ERROR',
        nativeCode: 'NATIVE_BROKEN',
        certainty: 'proved',
      }),
    });
    expect(
      produced.consumer.find((fact) => fact.kind === 'retirement-stop'),
    ).toMatchObject({
      status: 'failed',
      error: expect.objectContaining({
        code: 'NATIVE_ERROR',
        nativeCode: 'NATIVE_BROKEN',
      }),
    });

    const channel = consumerChannel(harness);
    const ledgerBefore = JSON.stringify(
      channel.pipeline.consumerLedger.snapshot(),
    );
    const consumerBefore = produced.consumer.length;
    const cleanupsBefore = produced.cleanups.length;
    harness.setQueryReply(
      cleanupReply({
        snapshot: snapshotOf({
          producerEofs: [consumerEof(0)],
          closures: [consumerClosure(0)],
          settlements: [consumerSettlement(0)],
          retirements: [consumerDecision(1, 1)],
          stops: [consumerStop(1, 0, 4)],
        }),
        cleanup: { certainty: 'invalid' },
      }),
    );
    await harness.backend.cleanup(produced.claim);
    await waitUntil(() => produced.failures.includes('PROTOCOL_VIOLATION'));
    expect(produced.consumer).toHaveLength(consumerBefore);
    expect(produced.cleanups).toHaveLength(cleanupsBefore);
    expect(JSON.stringify(channel.pipeline.consumerLedger.snapshot())).toBe(
      ledgerBefore,
    );

    harness.setQueryReply(
      cleanupReply({
        snapshot: snapshotOf({
          producerEofs: [consumerEof(0)],
          closures: [consumerClosure(0)],
          settlements: [consumerSettlement(0)],
          retirements: [consumerDecision(1, 1)],
          stops: [
            {
              ...consumerStop(1, 0, 5),
              status: 'failed',
              error: { code: 'NATIVE_BROKEN' },
            },
          ],
        }),
      }),
    );
    await harness.backend.cleanup(produced.claim);
    await waitUntil(
      () =>
        harness.sent.filter((item) => item.kind === 'cleanup-query').length >=
        3,
    );
    expect(produced.consumer).toHaveLength(consumerBefore);
    expect(produced.cleanups).toHaveLength(cleanupsBefore);
    expect(JSON.stringify(channel.pipeline.consumerLedger.snapshot())).toBe(
      ledgerBefore,
    );
  });

  it('4. requests release to obtain the final snapshot and retains honest ownership when it is not found', async () => {
    const harness = pipelineHarness(() => 1, false, true);
    const produced = await spawned(
      harness,
      acceptOutput,
      consumerPipelineConfig(2),
    );
    sendTerminal(
      harness,
      terminalRecord({
        producerEofs: [consumerEof(0)],
        closures: [consumerClosure(0)],
        settlements: [],
        retirements: [consumerDecision(1, 1)],
        stops: [],
      }),
    );
    harness.setReleaseReply(
      cleanupReply({
        snapshot: snapshotOf({
          producerEofs: [consumerEof(0)],
          closures: [consumerClosure(0)],
          settlements: [consumerSettlement(0)],
          retirements: [consumerDecision(1, 1)],
          stops: [consumerStop(1, 0, 1)],
        }),
      }),
    );
    const result = await harness.backend.release(produced.claim);
    expect(harness.sent.some((item) => item.kind === 'release')).toBe(true);
    expect(result).toMatchObject({ complete: true, certainty: 'proved' });
    expect(harness.internals.operations.has('op')).toBe(false);
    expect(harness.internals.reservations.has('op')).toBe(false);
    expect(
      produced.consumer.filter((fact) => fact.kind === 'relay-settlement'),
    ).toHaveLength(1);
    expect(
      produced.consumer.filter((fact) => fact.kind === 'retirement-stop'),
    ).toHaveLength(1);

    const retained = pipelineHarness(() => 1, false, true);
    const retainedProduced = await spawned(
      retained,
      acceptOutput,
      consumerPipelineConfig(2),
    );
    sendTerminal(
      retained,
      terminalRecord({
        producerEofs: [consumerEof(0)],
        closures: [consumerClosure(0)],
        settlements: [],
        retirements: [consumerDecision(1, 1)],
        stops: [],
      }),
    );
    retained.setReleaseReply(cleanupReply({ found: false }));
    const pending = await retained.backend.release(retainedProduced.claim);
    expect(retained.sent.some((item) => item.kind === 'release')).toBe(true);
    expect(pending).toMatchObject({ complete: false, certainty: 'uncertain' });
    expect(retained.internals.operations.has('op')).toBe(true);
    expect(retained.internals.reservations.has('op')).toBe(true);

    // A not-found answer that still carries a snapshot is contradictory and
    // must commit nothing.
    retained.setReleaseReply({
      v: 1,
      epoch: 1,
      kind: 'cleanup',
      operationId: 'op',
      found: false,
      cleanup: {
        consumer: snapshotOf({
          settlements: [consumerSettlement(0)],
        }),
      },
    });
    const contradictory = await retained.backend.release(
      retainedProduced.claim,
    );
    expect(contradictory).toMatchObject({
      complete: false,
      certainty: 'uncertain',
    });
    expect(retained.internals.operations.has('op')).toBe(true);
    expect(
      retainedProduced.consumer.filter(
        (fact) => fact.kind === 'relay-settlement',
      ),
    ).toHaveLength(0);
  });

  it('5. withholds a decision without launch or consumer raw prerequisites and delivers it once when they arrive', async () => {
    const harness = pipelineHarness(() => 1, false, true);
    const events: string[] = [];
    const config = consumerPipelineConfig(2);
    const { pending } = await manualSpawn(harness, config, {
      onStageLaunch: (fact) => events.push(`launch:${fact.stageIndex}`),
      onStageExit: (fact) => events.push(`exit:${fact.stageIndex}`),
      onConsumerFact: (fact) =>
        events.push(
          fact.kind === 'retirement-stop' ? `stop:${fact.revision}` : fact.kind,
        ),
      onExit: () => events.push('final'),
    });
    await pending;
    events.length = 0;
    const blocked = {
      stagesComplete: false,
      exitCode: null,
      stages: [
        terminalRow(0, 30),
        terminalRow(1, 8, {
          launched: true,
          exitCode: null,
          atNativeMs: null,
          certainty: 'uncertain',
        }),
      ],
      cleanup: cleanupDims,
      consumer: {
        producerEofs: [consumerEof(0)],
        closures: [consumerClosure(0)],
        settlements: [],
        retirements: [consumerDecision(1, 1)],
        stops: [consumerStop(1, 0, 1, { atNativeMs: 30 })],
      },
    };
    sendTerminal(harness, blocked);
    expect(events).toEqual(['producer-eof', 'consumer-closure']);
    expect(consumerChannel(harness).pipeline.stageExits.has(0)).toBe(true);
    sendConsumer(harness, stageExit(1, 13));
    expect(events).toEqual([
      'producer-eof',
      'consumer-closure',
      'exit:1',
      'retirement',
      'exit:0',
      'stop:1',
    ]);
    sendTerminal(harness, blocked);
    expect(events).toHaveLength(6);

    const held = pipelineHarness(() => 1, false, true);
    const heldEvents: string[] = [];
    const heldConfig = consumerPipelineConfig(2);
    const heldSpawn = await manualSpawn(
      held,
      heldConfig,
      {
        onStageLaunch: (fact) => heldEvents.push(`launch:${fact.stageIndex}`),
        onStageExit: (fact) => heldEvents.push(`exit:${fact.stageIndex}`),
        onConsumerFact: (fact) =>
          heldEvents.push(
            fact.kind === 'retirement-stop'
              ? `stop:${fact.revision}`
              : fact.kind,
          ),
        onExit: () => heldEvents.push('final'),
      },
      true,
    );
    await waitUntil(() =>
      held.sent.some((item) => item.kind === 'spawn-pipeline'),
    );
    sendConsumer(held, stageExit(1, 13));
    held.setQueryReply(
      cleanupReply({
        snapshot: snapshotOf({
          producerEofs: [consumerEof(0)],
          closures: [consumerClosure(0)],
          settlements: [],
          retirements: [consumerDecision(1, 1)],
          stops: [consumerStop(1, 0, 1, { status: 'requested' })],
        }),
      }),
    );
    await held.backend.cleanup(heldSpawn.claim);
    const heldChannel = consumerChannel(held);
    await waitUntil(
      () =>
        (
          heldChannel.pipeline.consumerLedger.snapshot() as {
            retirements: unknown[];
          }
        ).retirements.length === 1,
    );
    expect(heldEvents).toEqual([]);
    await settleAck(held, 2);
    await heldSpawn.pending;
    expect(heldEvents).toEqual([
      'launch:0',
      'launch:1',
      'exit:1',
      'producer-eof',
      'consumer-closure',
      'retirement',
      'stop:1',
    ]);
    expect(heldEvents).not.toContain('final');
  });

  it('6. keeps decision-before-target ordering, ordinary failures and latest stop coalescing', async () => {
    const harness = pipelineHarness(() => 1, false, true, 3);
    const events: string[] = [];
    const settlements: Array<{ state: string; error: unknown }> = [];
    const stops: Array<{
      decisionSequence: number;
      stageIndex: number;
      revision: number;
    }> = [];
    const config = consumerPipelineConfig(3);
    const spawn = await manualSpawn(
      harness,
      config,
      {
        onStageLaunch: (fact) => events.push(`launch:${fact.stageIndex}`),
        onStageExit: (fact) => events.push(`exit:${fact.stageIndex}`),
        onConsumerFact: (fact) => {
          if (fact.kind === 'relay-settlement')
            settlements.push({ state: fact.state, error: fact.error });
          if (fact.kind === 'retirement-stop')
            stops.push({
              decisionSequence: fact.decisionSequence,
              stageIndex: fact.stageIndex,
              revision: fact.revision,
            });
          events.push(
            fact.kind === 'retirement-stop'
              ? `stop:${fact.revision}`
              : fact.kind,
          );
        },
        onExit: () => events.push('final'),
      },
      true,
    );
    await waitUntil(() =>
      harness.sent.some((item) => item.kind === 'spawn-pipeline'),
    );
    for (const fact of [
      stageExit(0, 40, 7),
      stageExit(1, 12),
      stageExit(2, 14),
    ])
      sendConsumer(harness, fact);
    const failed = {
      ...consumerSettlement(0),
      state: 'failed',
      error: {
        code: 'NATIVE_BROKEN',
        phase: 'write',
        message: 'relay broke',
        retryable: false,
      },
    };
    harness.setQueryReply(
      cleanupReply({
        snapshot: snapshotOf({
          producerEofs: [consumerEof(0), consumerEof(1)],
          closures: [consumerClosure(0), consumerClosure(1)],
          settlements: [failed, consumerSettlement(1)],
          retirements: [consumerDecision(1, 1), consumerDecision(2, 2)],
          stops: [
            consumerStop(1, 0, 2, { atNativeMs: 26 }),
            consumerStop(2, 1, 1, { atNativeMs: 27 }),
          ],
        }),
      }),
    );
    await harness.backend.cleanup(spawn.claim);
    const channel = consumerChannel(harness);
    await waitUntil(() => {
      const current = channel.pipeline.consumerLedger.snapshot() as {
        settlements: unknown[];
      };
      return current.settlements.length === 2;
    });
    expect(events).toEqual([]);
    await settleAck(harness, 3);
    await spawn.pending;
    expect(events.slice(0, 3)).toEqual(['launch:0', 'launch:1', 'launch:2']);
    const retirement = events.indexOf('retirement');
    expect(retirement).toBeGreaterThan(-1);
    expect(events.indexOf('exit:0')).toBeGreaterThan(retirement);
    expect(events.filter((event) => event === 'retirement')).toHaveLength(2);
    expect(events).not.toContain('final');
    expect(settlements).toHaveLength(2);
    expect(settlements.find((fact) => fact.state === 'failed')).toMatchObject({
      state: 'failed',
      error: expect.objectContaining({
        code: 'NATIVE_ERROR',
        nativeCode: 'NATIVE_BROKEN',
      }),
    });
    expect(stops).toEqual([
      { decisionSequence: 1, stageIndex: 0, revision: 2 },
      { decisionSequence: 2, stageIndex: 1, revision: 1 },
    ]);
  });

  it('7. keeps borrowed output ownership until settlement and treats exact teardown as ownership-only', async () => {
    const harness = pipelineHarness(() => 1, false, true);
    const gate = deferred();
    const produced = await spawned(
      harness,
      async () => {
        await gate.promise;
        return { acceptedBytes: 1, error: null };
      },
      consumerPipelineConfig(2),
    );
    sendConsumer(harness, stageExit(1, 13));
    harness.internals.onDataFrame(dataFrame(14, 0, 'x'));
    harness.setReleaseReply(
      cleanupReply({
        snapshot: snapshotOf({
          producerEofs: [consumerEof(0)],
          closures: [consumerClosure(0)],
          settlements: [consumerSettlement(0)],
          retirements: [consumerDecision(1, 1)],
          stops: [consumerStop(1, 0, 1)],
        }),
      }),
    );
    let resolved = false;
    const release = harness.backend.release(produced.claim).then((facts) => {
      resolved = true;
      return facts;
    });
    await waitUntil(() => harness.sent.some((item) => item.kind === 'release'));
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(resolved).toBe(false);
    expect(harness.internals.operations.has('op')).toBe(true);
    expect(harness.internals.reservations.has('op')).toBe(true);
    sendConsumer(harness, stageExit(0, 30));
    gate.open();
    expect(await release).toMatchObject({
      complete: true,
      certainty: 'proved',
    });
    expect(harness.internals.operations.has('op')).toBe(false);

    const teardown = pipelineHarness(() => 1, false, true);
    const teardownProduced = await spawned(
      teardown,
      acceptOutput,
      consumerPipelineConfig(2),
    );
    sendTerminal(teardown, {
      stagesComplete: false,
      exitCode: null,
      stages: [
        terminalRow(0, 30),
        terminalRow(1, 8, {
          launched: true,
          exitCode: null,
          atNativeMs: null,
          certainty: 'uncertain',
        }),
      ],
      cleanup: cleanupDims,
      consumer: {
        producerEofs: [consumerEof(0)],
        closures: [consumerClosure(0)],
        settlements: [],
        retirements: [consumerDecision(1, 1)],
        stops: [consumerStop(1, 0, 1, { atNativeMs: 30 })],
      },
    });
    const internal = teardown.backend as unknown as {
      bootstrap: OwnershipBootstrap;
      workerToken: string | null;
      ownerProof: OwnershipSnapshot | null;
      watchOwner(token: string): void;
    };
    let listener:
      | ((token: string, snapshot: OwnershipSnapshot) => void)
      | undefined;
    internal.bootstrap.subscribe = (callback) => {
      listener = callback;
      return () => undefined;
    };
    internal.workerToken = 'token';
    internal.watchOwner('token');
    listener!('token', ownershipSnapshot(PROVED_CLEANUP));
    expect(internal.ownerProof).not.toBeNull();
    teardown.setReleaseReply(cleanupReply({}));
    const ownership = await teardown.backend.release(teardownProduced.claim);
    expect(ownership).toMatchObject({ complete: true, certainty: 'proved' });
    expect(teardownProduced.consumer.map((fact) => fact.kind)).toEqual([
      'producer-eof',
      'consumer-closure',
    ]);
    expect(teardownProduced.finalExits).toEqual([]);
    expect(teardown.internals.operations.has('op')).toBe(false);
    expect(teardown.internals.reservations.has('op')).toBe(false);
    expect(
      await teardown.backend.release(teardownProduced.claim),
    ).toMatchObject({ complete: true, certainty: 'proved' });
  });

  it('8. leaves strict query and release unchanged with no consumer sequencing', async () => {
    const harness = pipelineHarness();
    const produced = await spawned(harness, acceptOutput);
    const cleanups = produced.cleanups.length;
    harness.setQueryReply(
      cleanupReply({
        snapshot: snapshotOf({ settlements: [consumerSettlement(0)] }),
      }),
    );
    await harness.backend.cleanup(produced.claim);
    await waitUntil(() => produced.cleanups.length > cleanups);
    expect(produced.failures).toEqual([]);
    expect(produced.cleanups.at(-1)).toMatchObject({
      complete: true,
      certainty: 'proved',
    });
    expect(await harness.backend.release(produced.claim)).toMatchObject({
      complete: true,
      certainty: 'proved',
    });
    expect(harness.internals.operations.has('op')).toBe(false);
  });

  it('9. withholds a decision until every exited target raw exit has been published', async () => {
    const harness = pipelineHarness(() => 1, false, true);
    const events: string[] = [];
    const failures: string[] = [];
    const spawn = await manualSpawn(harness, consumerPipelineConfig(2), {
      onStageExit: (fact) => events.push(`exit:${fact.stageIndex}`),
      onConsumerFact: (fact) => events.push(fact.kind),
      onFailure: (reason) => failures.push(reason.code),
    });
    await spawn.pending;
    sendConsumer(harness, stageExit(1, 13));
    sendConsumer(harness, consumerClosure(0));
    const decision = {
      ...consumerDecision(1, 1),
      targets: [{ stageIndex: 0, root: 'exited' }],
    };
    sendConsumer(harness, decision);
    expect(failures).toEqual([]);
    expect(events).toEqual(['exit:1', 'consumer-closure']);
    expect(consumerChannel(harness).pipeline.stageExits.has(0)).toBe(false);
    expect(harness.internals.operations.has('op')).toBe(true);

    sendConsumer(harness, stageExit(0, 14));
    expect(events).toEqual([
      'exit:1',
      'consumer-closure',
      'exit:0',
      'retirement',
    ]);

    // The unchanged decision is neither repeated nor reordered by its replay.
    sendConsumer(harness, decision);
    expect(events).toEqual([
      'exit:1',
      'consumer-closure',
      'exit:0',
      'retirement',
    ]);
    expect(failures).toEqual([]);
  });

  it('10. holds a completed stop until the actual raw exit of its target arrives', async () => {
    const harness = pipelineHarness(() => 1, false, true);
    const events: string[] = [];
    const spawn = await manualSpawn(harness, consumerPipelineConfig(2), {
      onStageExit: (fact) => events.push(`exit:${fact.stageIndex}`),
      onConsumerFact: (fact) =>
        events.push(
          fact.kind === 'retirement-stop' ? `stop:${fact.revision}` : fact.kind,
        ),
    });
    await spawn.pending;
    sendConsumer(harness, stageExit(1, 13));
    sendConsumer(harness, consumerClosure(0));
    sendConsumer(harness, consumerDecision(1, 1));
    expect(events).toEqual(['exit:1', 'consumer-closure', 'retirement']);

    // A completed stop reports a termination that already happened; without
    // the target's raw exit it stays retained, never delivered early.
    sendConsumer(harness, consumerStop(1, 0, 1));
    expect(events).toEqual(['exit:1', 'consumer-closure', 'retirement']);

    sendConsumer(harness, stageExit(0, 14));
    expect(events).toEqual([
      'exit:1',
      'consumer-closure',
      'retirement',
      'exit:0',
      'stop:1',
    ]);

    sendConsumer(harness, consumerStop(1, 0, 1));
    expect(events).toEqual([
      'exit:1',
      'consumer-closure',
      'retirement',
      'exit:0',
      'stop:1',
    ]);
  });

  it('11. keeps a started consumer claim owned without exact release or teardown proof', async () => {
    // One stage has no relay edge, so no consumer fact is owed and a missing
    // raw graph is not evidence that the dispatched operation ever vanished.
    const harness = pipelineHarness(() => 1, false, true, 1);
    const produced = await spawned(
      harness,
      acceptOutput,
      consumerPipelineConfig(1),
    );
    harness.setReleaseReply(cleanupReply({ found: false }));
    expect(await harness.backend.release(produced.claim)).toMatchObject({
      complete: false,
      certainty: 'uncertain',
    });
    expect(harness.sent.some((item) => item.kind === 'release')).toBe(true);
    expect(harness.internals.operations.has('op')).toBe(true);
    expect(harness.internals.reservations.has('op')).toBe(true);

    // An exact native release answer still completes the same claim.
    harness.setReleaseReply(cleanupReply({}));
    expect(await harness.backend.release(produced.claim)).toMatchObject({
      complete: true,
      certainty: 'proved',
    });
    expect(harness.internals.operations.has('op')).toBe(false);
    expect(harness.internals.reservations.has('op')).toBe(false);

    // A proved outer teardown releases ownership without inventing any fact.
    const teardown = pipelineHarness(() => 1, false, true, 1);
    const torn = await spawned(
      teardown,
      acceptOutput,
      consumerPipelineConfig(1),
    );
    teardown.setReleaseReply(cleanupReply({ found: false }));
    const internal = teardown.backend as unknown as {
      bootstrap: OwnershipBootstrap;
      workerToken: string | null;
      ownerProof: OwnershipSnapshot | null;
      watchOwner(token: string): void;
    };
    let listener:
      | ((token: string, snapshot: OwnershipSnapshot) => void)
      | undefined;
    internal.bootstrap.subscribe = (callback) => {
      listener = callback;
      return () => undefined;
    };
    internal.workerToken = 'token';
    internal.watchOwner('token');
    listener!('token', ownershipSnapshot(PROVED_CLEANUP));
    expect(internal.ownerProof).not.toBeNull();
    expect(await teardown.backend.release(torn.claim)).toMatchObject({
      complete: true,
      certainty: 'proved',
    });
    expect(teardown.internals.operations.has('op')).toBe(false);
    expect(teardown.internals.reservations.has('op')).toBe(false);
    expect(torn.consumer).toEqual([]);
  });
});

describe('I43 terminal adapter', () => {
  const terminalConfig = (overrides: Record<string, unknown> = {}) => ({
    owner,
    configVersion: 1,
    program: process.execPath,
    argv: [] as string[],
    cwd: process.cwd(),
    env: {},
    stdin: 'pipe' as const,
    output: {},
    limits: createDefaultLimits(),
    terminal: { cols: 80, rows: 24 },
    ...overrides,
  });

  const terminalSnapshotRaw = (
    overrides: Record<string, unknown> = {},
  ): Record<string, unknown> => ({
    version: 1,
    revision: 1,
    streams: { input: 10, output: 11 },
    launch: { state: 'launched', pid: 100, error: null },
    geometry: { cols: 80, rows: 24, requestId: 'spawn-r' },
    console: {
      kind: 'conpty',
      creation: 'created',
      closeRequested: false,
      closeReturned: false,
    },
    input: {
      source: 'pipe',
      counters: {
        accepted: 0,
        written: 0,
        peerRead: null,
        retained: 0,
        discarded: 0,
      },
      fence: null,
      closed: false,
      discarded: null,
    },
    output: {
      readOffset: 0,
      acknowledgedOffset: 0,
      end: null,
      closed: false,
      discarded: null,
    },
    control: { active: null, queued: [] },
    closes: [],
    interrupt: 'not-requested',
    decision: null,
    failure: null,
    exit: null,
    deadline: null,
    cleanup: {
      termination: 'not-requested',
      jobEmptiness: 'active',
      pendingIo: 'pending',
      finalization: 'pending',
      certainty: 'pending',
    },
    ...overrides,
  });

  function terminalEndFrame(
    streamNumber: number,
    byteOffset: number,
    fact: Record<string, unknown> = {
      kind: 'eof',
      finalOffset: byteOffset,
      atNativeMs: 20,
    },
  ): Frame {
    const payload = Buffer.from(
      JSON.stringify({
        v: 1,
        epoch: 1,
        kind: 'eof',
        operationId: 'op',
        streamNumber,
        direction: 'out',
        fact,
      }),
    );
    return {
      header: {
        ...eofFrame(streamNumber, byteOffset).header,
        payloadLength: payload.length,
      },
      payload,
    };
  }

  function terminalHarness(
    options: {
      protocol?: boolean;
      bytePath?: 'rust' | 'node-reference';
      failSpawn?: boolean;
      spawnAccepted?: boolean;
      spawnError?: Record<string, unknown>;
      releaseMissingSnapshot?: boolean;
      spawnSnapshot?: (
        message: Record<string, unknown>,
      ) => Record<string, unknown>;
      releaseReply?: (
        message: Record<string, unknown>,
      ) => Record<string, unknown> | null;
      resizeReply?: (
        message: Record<string, unknown>,
        snapshot: Record<string, unknown>,
      ) => Record<string, unknown> | null;
      closeReply?: (
        message: Record<string, unknown>,
        snapshot: Record<string, unknown>,
      ) => Record<string, unknown> | null;
    } = {},
  ) {
    const bootstrap = fakeBootstrap('native-worker');
    bootstrap.manifest.worker.pipeline = true;
    bootstrap.manifest.worker.bytePaths = ['rust', 'node-reference'];
    if (options.protocol !== false)
      bootstrap.manifest.worker.terminalProtocol = 1;
    const backend = new NativeProcessBackend({
      owner,
      bootstrap,
      ...(options.bytePath === undefined ? {} : { bytePath: options.bytePath }),
    });
    const sent: Array<{ kind: string; payload: Record<string, unknown> }> = [];
    const state = { snapshot: terminalSnapshotRaw() };
    const bump = (): Record<string, unknown> => {
      const revision = Number(state.snapshot['revision'] ?? 1) + 1;
      state.snapshot = { ...state.snapshot, revision };
      return structuredClone(state.snapshot);
    };
    const cleanupLeaves = () => ({
      termination: 'observed',
      jobEmptiness: 'empty',
      pendingIo: 'none',
      finalization: 'complete',
      certainty: 'proved',
    });
    const internals = backend as unknown as {
      startPromise: Promise<void> | null;
      workerIncarnation: string | null;
      epoch: number;
      control: unknown;
      data: unknown;
      onStatus(payload: Buffer): void;
      onControlFrame(frame: Frame): void;
      onDataFrame(frame: Frame): void;
      operations: Map<string, unknown>;
      reservations: Map<string, unknown>;
    };
    internals.startPromise = Promise.resolve();
    internals.workerIncarnation = 'inc';
    internals.epoch = 1;
    internals.data = { readableHighWaterMark: 16_384, close() {} };
    const reply = (
      message: Record<string, unknown>,
      value: Record<string, unknown>,
    ) => {
      queueMicrotask(() =>
        internals.onStatus(Buffer.from(JSON.stringify(value))),
      );
    };
    internals.control = {
      readableHighWaterMark: 16_384,
      writableLength: 0,
      close() {},
      write: (
        _type: number,
        _direction: string,
        _stream: number,
        _offset: number,
        payload: Buffer,
      ) => {
        const message = JSON.parse(payload.toString('utf8')) as Record<
          string,
          unknown
        >;
        sent.push({ kind: String(message['kind']), payload: message });
        const requestId = String(message['requestId'] ?? '');
        switch (message['kind']) {
          case 'reserve': {
            const terminal = message['terminal'] as Record<string, unknown>;
            reply(message, {
              v: 1,
              epoch: 1,
              kind: 'reserve-ack',
              requestId,
              operationId: 'op',
              reservationId: 7,
              ...(options.protocol === false ||
              options.bytePath === 'node-reference'
                ? {}
                : { terminalProtocol: 1 }),
              workerIncarnation: 'inc',
              terminal: {
                cols: terminal['cols'],
                rows: terminal['rows'],
                streams: { input: 10, output: 11 },
              },
              outputCredit: {
                producerBufferedBytes: 65_536,
                maxBatchBytes: 16_384,
              },
            });
            return;
          }
          case 'spawn-terminal': {
            if (options.failSpawn) throw new Error('control transport lost');
            const terminal = message['terminal'] as Record<string, unknown>;
            const snapshot = options.spawnSnapshot
              ? options.spawnSnapshot(message)
              : terminalSnapshotRaw({
                  revision: 1,
                  geometry: {
                    cols: terminal['cols'],
                    rows: terminal['rows'],
                    requestId,
                  },
                });
            const stdinMode = (message['stdin'] as Record<string, unknown>)[
              'mode'
            ] as string;
            snapshot['input'] = {
              ...(snapshot['input'] as Record<string, unknown>),
              source: stdinMode,
            };
            state.snapshot = structuredClone(snapshot);
            reply(message, {
              v: 1,
              epoch: 1,
              kind: 'spawn-terminal-ack',
              requestId,
              operationId: 'op',
              reservationId: 7,
              accepted: options.spawnAccepted !== false,
              error: options.spawnError ?? null,
              terminal: snapshot,
            });
            return;
          }
          case 'terminal-resize': {
            if (options.resizeReply) {
              const custom = options.resizeReply(
                message,
                structuredClone(state.snapshot),
              );
              if (custom !== null) reply(message, custom);
              return;
            }
            const snapshot = bump();
            snapshot['geometry'] = {
              cols: message['cols'],
              rows: message['rows'],
              requestId,
            };
            state.snapshot = snapshot;
            reply(message, {
              v: 1,
              epoch: 1,
              kind: 'terminal-resize-ack',
              requestId,
              operationId: 'op',
              reservationId: 7,
              accepted: true,
              applied: true,
              cols: message['cols'],
              rows: message['rows'],
              error: null,
              terminal: snapshot,
            });
            return;
          }
          case 'terminal-close': {
            if (options.closeReply) {
              const custom = options.closeReply(
                message,
                structuredClone(state.snapshot),
              );
              if (custom !== null) reply(message, custom);
              return;
            }
            const snapshot = bump();
            const direction = message['direction'] as 'in' | 'out' | null;
            const fact = {
              requestId,
              direction,
              requestedFinalOffset: message['finalOffset'],
              finalOffset: message['finalOffset'],
              drainDeadlineNativeMs: message['drainDeadlineNativeMs'],
              closedDirections:
                direction === null ? ['in', 'out'] : [direction],
              error: null,
            };
            snapshot['closes'] = [...(snapshot['closes'] as unknown[]), fact];
            if (direction !== 'out') {
              const fenceOffset = Number(message['finalOffset'] ?? 0);
              snapshot['input'] = {
                ...(snapshot['input'] as Record<string, unknown>),
                counters: {
                  accepted: fenceOffset,
                  written: fenceOffset,
                  peerRead: null,
                  retained: 0,
                  discarded: 0,
                },
                fence: { finalOffset: fenceOffset, fence: 'applied' },
                closed: true,
              };
            }
            if (direction !== 'in')
              snapshot['output'] = {
                ...(snapshot['output'] as Record<string, unknown>),
                closed: true,
              };
            if (direction === null)
              snapshot['console'] = {
                ...(snapshot['console'] as Record<string, unknown>),
                closeRequested: true,
                closeReturned: true,
              };
            state.snapshot = snapshot;
            reply(message, {
              v: 1,
              epoch: 1,
              kind: 'terminal-close-ack',
              requestId,
              operationId: 'op',
              reservationId: 7,
              accepted: true,
              error: null,
              terminal: snapshot,
            });
            return;
          }
          case 'close': {
            const snapshot = bump();
            const finalOffset = Number(message['finalOffset'] ?? 0);
            const counters = {
              accepted: finalOffset,
              written: finalOffset,
              peerRead: null,
              retained: 0,
              discarded: 0,
            };
            snapshot['input'] = {
              ...(snapshot['input'] as Record<string, unknown>),
              counters,
              fence: { finalOffset, fence: 'applied' },
            };
            state.snapshot = snapshot;
            reply(message, {
              v: 1,
              epoch: 1,
              kind: 'close-ack',
              requestId,
              operationId: 'op',
              reservationId: 7,
              streamNumber: 10,
              direction: 'in',
              finalOffset,
              acceptedBytes: finalOffset,
              writtenBytes: finalOffset,
              discardedBytes: 0,
              fence: 'applied',
              terminal: snapshot,
            });
            return;
          }
          case 'release': {
            if (options.releaseReply) {
              const custom = options.releaseReply(message);
              if (custom !== null) reply(message, custom);
              return;
            }
            const snapshot = structuredClone(state.snapshot);
            reply(message, {
              v: 1,
              epoch: 1,
              kind: 'cleanup',
              requestId,
              operationId: 'op',
              found: true,
              cleanup: {
                ...cleanupLeaves(),
                ...(options.releaseMissingSnapshot
                  ? {}
                  : { terminal: snapshot }),
              },
              ...(options.releaseMissingSnapshot ? {} : { terminal: snapshot }),
            });
            return;
          }
          case 'cleanup-query': {
            const snapshot = structuredClone(state.snapshot);
            reply(message, {
              v: 1,
              epoch: 1,
              kind: 'cleanup',
              operationId: 'op',
              found: true,
              cleanup: { ...cleanupLeaves(), terminal: snapshot },
            });
            return;
          }
          default:
            return;
        }
      },
    };
    return { backend, internals, sent, state, bootstrap };
  }

  async function allocated(
    harness: ReturnType<typeof terminalHarness>,
    config = terminalConfig(),
  ) {
    const claim = harness.backend.claim(
      owner,
      'op',
      'request',
      new AbortController().signal,
    );
    const allocation = await harness.backend.allocateTerminalStreams!(
      claim,
      config as never,
    );
    return { claim, allocation, config };
  }

  function spawnInput(
    harness: ReturnType<typeof terminalHarness>,
    claim: ReturnType<NativeProcessBackend['claim']>,
    allocation: Awaited<
      ReturnType<NonNullable<NativeProcessBackend['allocateTerminalStreams']>>
    >,
    hooks: Record<string, unknown> = {},
  ) {
    return {
      claim,
      config: terminalConfig() as never,
      streams: allocation,
      input: { maxWriteBytes: 65_536, highWaterMark: 65_536, overshoot: 0 },
      deadlineNativeMs: 5_000,
      onOutput: async () => ({ acceptedBytes: 0, error: null }),
      onProducerEnd: () => undefined,
      onInputProgress: () => undefined,
      onExit: () => undefined,
      onDeadline: () => undefined,
      onCleanup: () => undefined,
      onFailure: () => undefined,
      onTerminalSnapshot: () => undefined,
      ...hooks,
    };
  }

  it('requires the exact terminal opt-in and reserve echo', async () => {
    const absent = terminalHarness({ protocol: false });
    const absentClaim = absent.backend.claim(
      owner,
      'op',
      'request',
      new AbortController().signal,
    );
    expect(absent.backend.capabilities().terminalProtocol).toBeUndefined();
    await expect(
      absent.backend.allocateTerminalStreams!(
        absentClaim,
        terminalConfig() as never,
      ),
    ).rejects.toMatchObject({ code: 'CAPABILITY_UNAVAILABLE' });

    const reference = terminalHarness({ bytePath: 'node-reference' });
    expect(reference.backend.capabilities().terminalProtocol).toBeUndefined();
    const referenceClaim = reference.backend.claim(
      owner,
      'op',
      'request',
      new AbortController().signal,
    );
    await expect(
      reference.backend.allocateTerminalStreams!(
        referenceClaim,
        terminalConfig() as never,
      ),
    ).rejects.toMatchObject({ code: 'CAPABILITY_UNAVAILABLE' });

    const enabled = terminalHarness();
    expect(enabled.backend.capabilities().terminalProtocol).toBe(1);
    const { allocation } = await allocated(enabled);
    expect(allocation).toMatchObject({
      reservationId: 7,
      terminalProtocol: 1,
      geometry: { cols: 80, rows: 24 },
    });
    expect(allocation.input.streamNumber).toBe(10);
    expect(allocation.output.streamNumber).toBe(11);
    expect(allocation.input).toMatchObject({
      kind: 'terminal-input',
      direction: 'in',
      media: 'terminal',
      halfClose: 'unsupported',
      endpointId: null,
      finalOffset: null,
    });
    expect(allocation.output).toMatchObject({
      kind: 'terminal-output',
      direction: 'out',
      media: 'terminal',
    });
  });

  it('normalizes every raw error and five cleanup leaves before a spawn ack commits', async () => {
    const mapped = terminalHarness({
      spawnAccepted: false,
      spawnError: {
        code: 'NATIVE_BROKEN',
        phase: 'read',
        message: 'relay broke',
        retryable: false,
        certainty: 'proved',
      },
      spawnSnapshot: (_message) =>
        terminalSnapshotRaw({
          revision: 1,
          geometry: null,
          launch: {
            state: 'failed',
            pid: null,
            error: {
              code: 'NATIVE_BROKEN',
              phase: 'read',
              message: 'relay broke',
              retryable: false,
              certainty: 'proved',
            },
          },
          console: {
            kind: 'conpty',
            creation: 'failed',
            closeRequested: false,
            closeReturned: false,
          },
        }),
    });
    const mappedRun = await allocated(mapped);
    const mappedShots: Array<{ launch: unknown }> = [];
    await expect(
      mapped.backend.spawnTerminal!(
        spawnInput(mapped, mappedRun.claim, mappedRun.allocation, {
          onTerminalSnapshot: (fact: { launch: unknown }) =>
            mappedShots.push(fact),
        }) as never,
      ),
    ).rejects.toMatchObject({
      code: 'NATIVE_ERROR',
      nativeCode: 'NATIVE_BROKEN',
    });
    expect(mappedShots).toHaveLength(1);
    expect(mappedShots[0]?.launch).toMatchObject({
      state: 'failed',
      error: { code: 'NATIVE_ERROR', nativeCode: 'NATIVE_BROKEN' },
    });

    const malformed = terminalHarness({
      spawnSnapshot: (message) =>
        terminalSnapshotRaw({
          revision: 1,
          geometry: {
            cols: 80,
            rows: 24,
            requestId: String(message['requestId']),
          },
          cleanup: {
            termination: 'observed',
            jobEmptiness: 'empty',
            pendingIo: 'none',
            certainty: 'proved',
          },
        }),
    });
    const malformedRun = await allocated(malformed);
    const malformedShots: unknown[] = [];
    await expect(
      malformed.backend.spawnTerminal!(
        spawnInput(malformed, malformedRun.claim, malformedRun.allocation, {
          onTerminalSnapshot: (fact: unknown) => malformedShots.push(fact),
        }) as never,
      ),
    ).rejects.toMatchObject({ code: 'PROTOCOL_VIOLATION' });
    expect(malformedShots).toHaveLength(0);
    // The failed launch channel and its reservation remain owned.
    expect(malformed.internals.operations.has('op')).toBe(true);
    expect(malformed.internals.reservations.has('op')).toBe(true);
  });

  it('replays revisions, rejects changed duplicates, and merges an older historical subset', async () => {
    const harness = terminalHarness();
    const { claim, allocation } = await allocated(harness);
    const snapshots: Array<{ revision: number; geometry: unknown }> = [];
    const failures: string[] = [];
    await harness.backend.spawnTerminal!(
      spawnInput(harness, claim, allocation, {
        onTerminalSnapshot: (fact: { revision: number; geometry: unknown }) =>
          snapshots.push(fact),
        onFailure: (error: { code: string }) => failures.push(error.code),
      }) as never,
    );
    expect(snapshots).toHaveLength(1);
    const sendState = (value: Record<string, unknown>) =>
      harness.internals.onStatus(
        Buffer.from(
          JSON.stringify({
            v: 1,
            epoch: 1,
            kind: 'terminal-state',
            operationId: 'op',
            reservationId: 7,
            terminal: value,
          }),
        ),
      );
    sendState(structuredClone(harness.state.snapshot));
    expect(snapshots).toHaveLength(1);

    const changedSameRevision = structuredClone(harness.state.snapshot);
    changedSameRevision['geometry'] = {
      cols: 100,
      rows: 30,
      requestId: 'resize-x',
    };
    sendState(changedSameRevision);
    expect(failures).toContain('PROTOCOL_VIOLATION');

    const newer = structuredClone(harness.state.snapshot);
    newer['revision'] = 3;
    newer['exit'] = {
      exitCode: 0,
      signal: null,
      atNativeMs: 9,
      certainty: 'proved',
    };
    newer['geometry'] = { cols: 100, rows: 30, requestId: 'resize-x' };
    sendState(newer);
    expect(snapshots).toHaveLength(2);
    expect(snapshots.at(-1)).toMatchObject({ revision: 3 });

    // A first-arriving older record is a consistent historical subset: it is
    // retained without rewinding the current geometry.
    const older = structuredClone(harness.state.snapshot);
    older['revision'] = 2;
    older['exit'] = null;
    older['geometry'] = { cols: 80, rows: 24, requestId: 'spawn-r' };
    sendState(older);
    expect(snapshots).toHaveLength(2);
  });

  it('serializes resize geometry and refuses beyond the bounded replay cache', async () => {
    const harness = terminalHarness();
    const { claim, allocation } = await allocated(harness);
    await harness.backend.spawnTerminal!(
      spawnInput(harness, claim, allocation) as never,
    );
    const results: Array<{ cols: number; rows: number; applied: boolean }> = [];
    for (let index = 0; index < 8; index += 1) {
      results.push(
        await harness.backend.resizeTerminal!({
          claim,
          geometry: { cols: 80 + index, rows: 24 },
        }),
      );
    }
    expect(results.at(-1)).toMatchObject({ cols: 87, rows: 24, applied: true });
    await expect(
      harness.backend.resizeTerminal!({
        claim,
        geometry: { cols: 90, rows: 24 },
      }),
    ).rejects.toMatchObject({ code: 'CAPACITY_EXCEEDED' });
  });

  it('closes in, out and whole scopes with retained identity and refused changes', async () => {
    const harness = terminalHarness();
    const { claim, allocation } = await allocated(harness);
    await harness.backend.spawnTerminal!(
      spawnInput(harness, claim, allocation) as never,
    );
    const out = await harness.backend.closeTerminal!({
      claim,
      stream: allocation.output,
      direction: 'out',
      drainDeadlineNativeMs: 50,
    });
    expect(out).toMatchObject({
      closed: true,
      closedDirections: ['out'],
      disposition: 'drained',
    });
    const outRetry = await harness.backend.closeTerminal!({
      claim,
      stream: allocation.output,
      direction: 'out',
      drainDeadlineNativeMs: 50,
    });
    expect(outRetry).toEqual(out);
    await expect(
      harness.backend.closeTerminal!({
        claim,
        stream: allocation.output,
        direction: 'out',
        drainDeadlineNativeMs: 60,
      }),
    ).rejects.toMatchObject({ code: 'STREAM_CLOSED' });
    const whole = await harness.backend.closeTerminal!({
      claim,
      stream: allocation.input,
      finalOffset: 0,
      drainDeadlineNativeMs: 50,
    });
    expect(whole.closed).toBe(true);
    expect(whole.closedDirections).toEqual(['in', 'out']);
  });

  it('reports a refused native resize instead of a successful pending outcome', async () => {
    const harness = terminalHarness({
      resizeReply: (message, snapshot) => ({
        v: 1,
        epoch: 1,
        kind: 'terminal-resize-ack',
        requestId: String(message['requestId']),
        operationId: 'op',
        reservationId: 7,
        accepted: false,
        applied: false,
        cols: 80,
        rows: 24,
        error: {
          code: 'STREAM_CLOSED',
          phase: 'running',
          message: 'the terminal is closing',
          retryable: false,
          certainty: 'proved',
        },
        terminal: snapshot,
      }),
    });
    const { claim, allocation } = await allocated(harness);
    await harness.backend.spawnTerminal!(
      spawnInput(harness, claim, allocation) as never,
    );
    await expect(
      harness.backend.resizeTerminal!({
        claim,
        geometry: { cols: 100, rows: 40 },
      }),
    ).rejects.toMatchObject({ code: 'STREAM_CLOSED' });
  });

  it('keeps an accepted pending resize as an applied result', async () => {
    const harness = terminalHarness({
      resizeReply: (message, snapshot) => ({
        v: 1,
        epoch: 1,
        kind: 'terminal-resize-ack',
        requestId: String(message['requestId']),
        operationId: 'op',
        reservationId: 7,
        accepted: true,
        applied: false,
        cols: 80,
        rows: 24,
        error: null,
        terminal: snapshot,
      }),
    });
    const { claim, allocation } = await allocated(harness);
    await harness.backend.spawnTerminal!(
      spawnInput(harness, claim, allocation) as never,
    );
    await expect(
      harness.backend.resizeTerminal!({
        claim,
        geometry: { cols: 100, rows: 40 },
      }),
    ).resolves.toEqual({ cols: 80, rows: 24, applied: false });
  });

  it('preserves the worker resize conflict code', async () => {
    const harness = terminalHarness({
      resizeReply: (message, snapshot) => ({
        v: 1,
        epoch: 1,
        kind: 'terminal-resize-ack',
        requestId: String(message['requestId']),
        operationId: 'op',
        reservationId: 7,
        accepted: false,
        applied: false,
        cols: 80,
        rows: 24,
        error: {
          code: 'REQUEST_CONFLICT',
          phase: 'running',
          message: 'the request id retains another geometry',
          retryable: false,
          certainty: 'proved',
        },
        terminal: snapshot,
      }),
    });
    const { claim, allocation } = await allocated(harness);
    await harness.backend.spawnTerminal!(
      spawnInput(harness, claim, allocation) as never,
    );
    await expect(
      harness.backend.resizeTerminal!({
        claim,
        geometry: { cols: 100, rows: 40 },
      }),
    ).rejects.toMatchObject({ code: 'REQUEST_CONFLICT' });
  });

  it('proves a whole close when console creation settled without a console', async () => {
    const failure = {
      code: 'NATIVE_BROKEN',
      phase: 'read',
      message: 'relay broke',
      retryable: false,
      certainty: 'proved',
    };
    const harness = terminalHarness({
      spawnAccepted: false,
      spawnError: failure,
      spawnSnapshot: () =>
        terminalSnapshotRaw({
          revision: 1,
          geometry: null,
          launch: { state: 'failed', pid: null, error: failure },
          console: {
            kind: 'conpty',
            creation: 'failed',
            closeRequested: false,
            closeReturned: false,
          },
        }),
      closeReply: (message, snapshot) => {
        const closed = {
          ...snapshot,
          revision: 2,
          console: {
            kind: 'conpty',
            creation: 'failed',
            closeRequested: true,
            closeReturned: false,
          },
          input: {
            ...(snapshot['input'] as Record<string, unknown>),
            fence: { finalOffset: 0, fence: 'applied' },
            closed: true,
          },
          output: {
            ...(snapshot['output'] as Record<string, unknown>),
            closed: true,
          },
          closes: [
            {
              requestId: String(message['requestId']),
              direction: null,
              requestedFinalOffset: 0,
              finalOffset: 0,
              drainDeadlineNativeMs: 50,
              closedDirections: ['in', 'out'],
              error: null,
            },
          ],
          cleanup: {
            termination: 'observed',
            jobEmptiness: 'empty',
            pendingIo: 'none',
            finalization: 'complete',
            certainty: 'proved',
          },
        };
        return {
          v: 1,
          epoch: 1,
          kind: 'terminal-close-ack',
          requestId: String(message['requestId']),
          operationId: 'op',
          reservationId: 7,
          accepted: true,
          error: null,
          terminal: closed,
        };
      },
    });
    const { claim, allocation } = await allocated(harness);
    await expect(
      harness.backend.spawnTerminal!(
        spawnInput(harness, claim, allocation) as never,
      ),
    ).rejects.toBeTruthy();
    const result = await harness.backend.closeTerminal!({
      claim,
      stream: allocation.input,
      finalOffset: 0,
      drainDeadlineNativeMs: 50,
    });
    expect(result.closed).toBe(true);
    expect(result.closedDirections).toEqual(['in', 'out']);
    expect(result.pendingCleanup).toEqual([]);
  });

  it('routes closeStdin through the terminal input fence and refuses file input', async () => {
    const harness = terminalHarness();
    const { claim, allocation } = await allocated(harness);
    await harness.backend.spawnTerminal!(
      spawnInput(harness, claim, allocation) as never,
    );
    const closed = await harness.backend.closeStdin({
      claim,
      stream: allocation.input,
      finalOffset: 0,
      drainDeadlineNativeMs: 50,
    });
    expect(closed).toMatchObject({
      kind: 'accepted',
      fence: 'applied',
      finalOffset: 0,
    });
    const files = terminalHarness();
    const fileRun = await allocated(
      files,
      terminalConfig({ stdin: 'file' }) as never,
    );
    await files.backend.spawnTerminal!(
      spawnInput(files, fileRun.claim, fileRun.allocation, {
        config: terminalConfig({ stdin: 'file' }) as never,
      }) as never,
    );
    const refused = await files.backend.write({
      claim: fileRun.claim,
      stream: fileRun.allocation.input,
      offset: 0,
      bytes: new Uint8Array([1]),
      deadlineNativeMs: 0,
    });
    expect(refused).toMatchObject({
      kind: 'rejected',
      error: { code: 'STREAM_CLOSED' },
    });
  });

  it('reserves the output offset before a held callback and delays the end callback', async () => {
    const harness = terminalHarness();
    const { claim, allocation } = await allocated(harness);
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const ends: Array<{ kind: string; finalOffset: number }> = [];
    await harness.backend.spawnTerminal!(
      spawnInput(harness, claim, allocation, {
        onOutput: async () => {
          await gate;
          return { acceptedBytes: 3, error: null };
        },
        onProducerEnd: (
          _number: number,
          fact: { kind: string; finalOffset: number },
        ) => ends.push(fact),
      }) as never,
    );
    harness.internals.onDataFrame(dataFrame(11, 0, 'abc'));
    harness.internals.onControlFrame(terminalEndFrame(11, 3));
    expect(ends).toEqual([]);
    release();
    await waitUntil(() => ends.length === 1);
    expect(ends[0]).toMatchObject({ kind: 'eof', finalOffset: 3 });
  });

  it('binds only owned terminal OPEN kinds and numbers', async () => {
    const harness = terminalHarness();
    const { claim, allocation } = await allocated(harness);
    await harness.backend.spawnTerminal!(
      spawnInput(harness, claim, allocation) as never,
    );
    const openFrame = (
      kindName: string,
      streamNumber: number,
      direction: string,
    ) => {
      const payload = Buffer.from(
        JSON.stringify({
          streamNumber,
          operationId: 'op',
          direction,
          media: 'terminal',
          owner,
          workerIncarnation: 'inc',
          kindName,
          endpointId: null,
        }),
      );
      harness.internals.onControlFrame({
        header: {
          frameType: FRAME_TYPE.OPEN,
          direction: 'out',
          streamNumber,
          byteOffset: 0,
          payloadLength: payload.length,
          incarnationEpoch: 1,
        },
        payload,
      } as never);
    };
    openFrame('process-stdout', 11, 'out');
    await new Promise((resolve) => setTimeout(resolve, 5));
    expect(
      harness.sent.filter((item) => item.kind === 'open-ack'),
    ).toHaveLength(0);
    openFrame('terminal-output', 11, 'out');
    await waitUntil(() =>
      harness.sent.some((item) => item.kind === 'open-ack'),
    );
    expect(
      harness.sent.filter((item) => item.kind === 'open-ack'),
    ).toHaveLength(1);
  });

  it('consumes the release snapshot atomically and retains an unproved terminal owner', async () => {
    const unproved = terminalHarness();
    const unprovedRun = await allocated(unproved);
    await unproved.backend.spawnTerminal!(
      spawnInput(unproved, unprovedRun.claim, unprovedRun.allocation) as never,
    );
    // The outer leaves are complete but the snapshot still has open lanes, so
    // the response must be rejected as a whole and the owner stays reachable.
    const uncertain = await unproved.backend.release(unprovedRun.claim);
    expect(uncertain).toMatchObject({
      complete: false,
      certainty: 'uncertain',
    });
    expect(unproved.sent.some((item) => item.kind === 'release')).toBe(true);
    expect(unproved.internals.operations.has('op')).toBe(true);
    expect(unproved.internals.reservations.has('op')).toBe(true);

    const proved = terminalHarness();
    const provedRun = await allocated(proved);
    await proved.backend.spawnTerminal!(
      spawnInput(proved, provedRun.claim, provedRun.allocation) as never,
    );
    proved.state.snapshot = {
      ...proved.state.snapshot,
      revision: 2,
      console: {
        kind: 'conpty',
        creation: 'created',
        closeRequested: true,
        closeReturned: true,
      },
      input: {
        ...(proved.state.snapshot['input'] as Record<string, unknown>),
        counters: {
          accepted: 0,
          written: 0,
          peerRead: null,
          retained: 0,
          discarded: 0,
        },
        fence: { finalOffset: 0, fence: 'applied' },
        closed: true,
      },
      output: {
        ...(proved.state.snapshot['output'] as Record<string, unknown>),
        closed: true,
      },
      cleanup: {
        termination: 'observed',
        jobEmptiness: 'empty',
        pendingIo: 'none',
        finalization: 'complete',
        certainty: 'proved',
      },
    };
    const released = await proved.backend.release(provedRun.claim);
    expect(released).toMatchObject({ complete: true, certainty: 'proved' });
    expect(proved.internals.operations.has('op')).toBe(false);
  });

  it('keeps a POSIX cancellation channel across host grace until late native force arrives', async () => {
    const requested = 100;
    const escalation = {
      gracefulAction: 'interrupt',
      gracefulDetail: null,
      requestedAtNativeMs: requested,
      inputClosedAtNativeMs: requested,
      discardedBytes: 0,
      forcedAtNativeMs: 0,
      forcedScope: null,
      cleanupCompletedAtNativeMs: 0,
    };
    let snapshot: Record<string, unknown>;
    const h = terminalHarness({
      releaseReply: (message) => ({
        v: 1,
        epoch: 1,
        kind: 'cleanup',
        requestId: message['requestId'],
        operationId: 'op',
        found: true,
        cleanup: snapshot['cleanup'],
        terminal: snapshot,
      }),
    });
    const run = await allocated(h);
    const cleanup = vi.fn();
    const exits = vi.fn();
    const failure = vi.fn();
    await h.backend.spawnTerminal!(
      spawnInput(h, run.claim, run.allocation, {
        onCleanup: cleanup,
        onExit: exits,
        onFailure: failure,
      }) as never,
    );
    let now = requested;
    const closeWorker = vi.fn(async () => ({
      scope: 'process-group' as const,
      complete: true,
      certainty: 'proved' as const,
      pending: [],
    }));
    Object.assign(h.internals, {
      workerCleanupScope: 'process-group',
      workerToken: 'token',
      nativeNow: () => now,
      closeWorker,
    });
    await h.backend.cancel(run.claim);
    snapshot = {
      ...h.state.snapshot,
      revision: 2,
      interrupt: 'pending',
      decision: { cause: 'cancelled', atNativeMs: requested, error: null },
      cleanup: {
        termination: 'requested',
        jobEmptiness: 'active',
        pendingIo: 'pending',
        finalization: 'pending',
        certainty: 'uncertain',
      },
    };
    const status = (facts: Record<string, unknown>) =>
      h.internals.onStatus(
        Buffer.from(
          JSON.stringify({
            v: 1,
            epoch: 1,
            kind: 'terminal-state',
            operationId: 'op',
            reservationId: 7,
            terminal: snapshot,
            escalation: facts,
          }),
        ),
      );
    status(escalation);

    // Host grace has expired. The worker's earlier incomplete answer is
    // still in hand, before the completing frame from its own grace timer.
    now = requested + 2_008;
    expect(await h.backend.release(run.claim)).toMatchObject({
      complete: false,
      certainty: 'uncertain',
      pending: ['op'],
    });
    expect(closeWorker).not.toHaveBeenCalled();
    expect(h.internals.operations.has('op')).toBe(true);

    const forced = {
      ...escalation,
      forcedAtNativeMs: now + 1,
      forcedScope: 'process-group',
    };
    // Force can be a new escalation fact even at the same snapshot revision.
    status(forced);
    expect(cleanup).toHaveBeenLastCalledWith(
      expect.objectContaining({
        complete: false,
        escalation: forced,
      }),
    );
    expect(exits).not.toHaveBeenCalled();
    snapshot = {
      ...snapshot,
      revision: 3,
      interrupt: 'written',
      console: {
        ...(snapshot['console'] as object),
        closeRequested: true,
        closeReturned: true,
      },
      input: {
        ...(snapshot['input'] as object),
        fence: { finalOffset: 0, fence: 'applied' },
        closed: true,
      },
      output: {
        ...(snapshot['output'] as object),
        end: { kind: 'eof', finalOffset: 0, atNativeMs: now + 2 },
        closed: true,
      },
      exit: {
        exitCode: null,
        signal: 'SIGKILL',
        coreDump: false,
        atNativeMs: now + 2,
        certainty: 'proved',
      },
      cleanup: {
        termination: 'observed',
        jobEmptiness: 'empty',
        pendingIo: 'none',
        finalization: 'complete',
        certainty: 'proved',
      },
    };
    status({ ...forced, cleanupCompletedAtNativeMs: now + 2 });
    expect(failure).not.toHaveBeenCalled();
    expect(exits).toHaveBeenCalledTimes(1);
    // The exact final release omits escalation. The proof already received
    // from the terminal-state frame must survive that answer and teardown.
    expect(await h.backend.release(run.claim)).toMatchObject({
      complete: true,
      escalation: { forcedAtNativeMs: now + 1, forcedScope: 'process-group' },
    });
    expect(closeWorker).toHaveBeenCalledTimes(1);
    expect(h.internals.operations.has('op')).toBe(false);
  });

  it('keeps a Windows job cancellation channel across host grace until late native force arrives', async () => {
    // Force travels on the cleanup/release answer (terminal_service release
    // reply), not on a terminal-state frame. The first post-grace release
    // must stay incomplete under the old job-excluding guard.
    const requested = 100;
    const escalation = {
      gracefulAction: 'interrupt',
      gracefulDetail: null,
      requestedAtNativeMs: requested,
      inputClosedAtNativeMs: requested,
      discardedBytes: 0,
      forcedAtNativeMs: 0,
      forcedScope: null,
      cleanupCompletedAtNativeMs: 0,
    };
    let snapshot: Record<string, unknown>;
    let releaseEscalation: Record<string, unknown> = escalation;
    const h = terminalHarness({
      releaseReply: (message) => ({
        v: 1,
        epoch: 1,
        kind: 'cleanup',
        requestId: message['requestId'],
        operationId: 'op',
        found: true,
        cleanup: snapshot['cleanup'],
        terminal: snapshot,
        escalation: releaseEscalation,
      }),
    });
    const run = await allocated(h);
    const cleanup = vi.fn();
    const exits = vi.fn();
    const failure = vi.fn();
    await h.backend.spawnTerminal!(
      spawnInput(h, run.claim, run.allocation, {
        onCleanup: cleanup,
        onExit: exits,
        onFailure: failure,
      }) as never,
    );
    let now = requested;
    const closeWorker = vi.fn(async () => ({
      scope: 'job' as const,
      complete: true,
      certainty: 'proved' as const,
      pending: [],
    }));
    Object.assign(h.internals, {
      workerCleanupScope: 'job',
      workerToken: 'token',
      nativeNow: () => now,
      closeWorker,
    });
    await h.backend.cancel(run.claim);
    snapshot = {
      ...h.state.snapshot,
      revision: 2,
      interrupt: 'pending',
      decision: { cause: 'cancelled', atNativeMs: requested, error: null },
      cleanup: {
        termination: 'requested',
        jobEmptiness: 'active',
        pendingIo: 'pending',
        finalization: 'pending',
        certainty: 'uncertain',
      },
    };

    now = requested + 2_008;
    expect(await h.backend.release(run.claim)).toMatchObject({
      complete: false,
      certainty: 'uncertain',
      pending: ['op'],
    });
    expect(closeWorker).not.toHaveBeenCalled();
    expect(h.internals.operations.has('op')).toBe(true);

    const forcedAt = now + 1;
    releaseEscalation = {
      ...escalation,
      forcedAtNativeMs: forcedAt,
      forcedScope: 'job',
      cleanupCompletedAtNativeMs: forcedAt + 1,
    };
    snapshot = {
      ...snapshot,
      revision: 3,
      interrupt: 'written',
      console: {
        ...(snapshot['console'] as object),
        closeRequested: true,
        closeReturned: true,
      },
      input: {
        ...(snapshot['input'] as object),
        fence: { finalOffset: 0, fence: 'applied' },
        closed: true,
      },
      output: {
        ...(snapshot['output'] as object),
        end: { kind: 'eof', finalOffset: 0, atNativeMs: forcedAt + 1 },
        closed: true,
      },
      exit: {
        exitCode: 1,
        signal: null,
        coreDump: false,
        atNativeMs: forcedAt + 1,
        certainty: 'proved',
      },
      cleanup: {
        termination: 'observed',
        jobEmptiness: 'empty',
        pendingIo: 'none',
        finalization: 'complete',
        certainty: 'proved',
      },
    };
    expect(await h.backend.release(run.claim)).toMatchObject({
      complete: true,
      escalation: { forcedAtNativeMs: forcedAt, forcedScope: 'job' },
    });
    expect(failure).not.toHaveBeenCalled();
    expect(exits).toHaveBeenCalledTimes(1);
    expect(closeWorker).toHaveBeenCalledTimes(1);
    expect(h.internals.operations.has('op')).toBe(false);
  });

  it('delivers control loss but not data-only loss for an unproved terminal record', async () => {
    // WDEATH-R1: accepted unproved terminal record — data-only close must not
    // latch worker-loss (control can still prove cleanup); control close must.
    const unproved = {
      scope: 'job' as const,
      complete: false,
      certainty: 'uncertain' as const,
      pending: ['terminal-output'],
      predicates: {
        termination: 'observed',
        ownedScope: 'empty',
        pendingIo: 'none',
        finalization: 'pending',
      },
    };
    const stale: OperationError = {
      code: 'NATIVE_HANDLE_STALE',
      phase: 'running',
      message: 'worker connection closed',
      retryable: false,
      certainty: 'proved',
    };
    const arm = async () => {
      const h = terminalHarness();
      const run = await allocated(h);
      const failures: OperationError[] = [];
      const cleanups: unknown[] = [];
      await h.backend.spawnTerminal!(
        spawnInput(h, run.claim, run.allocation, {
          onFailure: (failure: OperationError) => failures.push(failure),
          onCleanup: (facts: unknown) => cleanups.push(facts),
        }) as never,
      );
      const channel = h.internals.operations.get('op') as {
        terminal: boolean;
        cleanup: Record<string, unknown>;
        onCleanup: (facts: unknown) => void;
      };
      channel.terminal = true;
      channel.cleanup = { ...unproved, pending: [...unproved.pending] };
      const failAll = (
        h.internals as unknown as {
          failAll: (reason: OperationError, role?: 'control' | 'data') => void;
        }
      ).failAll.bind(h.internals);
      return { h, channel, failures, cleanups, failAll };
    };

    // (a) Data-only close after finished output: no failure; proved cleanup
    // on the surviving control lane still lands without a lost latch.
    const dataOnly = await arm();
    dataOnly.failAll(stale, 'data');
    expect(dataOnly.failures).toEqual([]);
    const proved = {
      scope: 'job' as const,
      complete: true,
      certainty: 'proved' as const,
      pending: [] as string[],
      predicates: {
        termination: 'observed',
        ownedScope: 'empty',
        pendingIo: 'none',
        finalization: 'complete',
      },
    };
    dataOnly.channel.cleanup = proved;
    dataOnly.channel.onCleanup(proved);
    expect(dataOnly.failures).toEqual([]);
    expect(dataOnly.cleanups.at(-1)).toMatchObject({
      complete: true,
      certainty: 'proved',
    });

    // (b) Control close with unproved cleanup: stale-handle failure delivered.
    const controlLoss = await arm();
    controlLoss.failAll(stale, 'control');
    expect(controlLoss.failures).toEqual([
      expect.objectContaining({
        code: 'NATIVE_HANDLE_STALE',
        message: 'worker connection closed',
      }),
    ]);
  });

  it('publishes zero host force when Job emptiness is proved with unknown termination', async () => {
    // R4: bootstrap emptiness proof is cleanup proof, never a host force.
    // termination:'requested' means the act is unknown; forcedAt stays 0.
    const requested = 100;
    const escalation = {
      gracefulAction: 'interrupt',
      gracefulDetail: null,
      requestedAtNativeMs: requested,
      inputClosedAtNativeMs: requested,
      discardedBytes: 0,
      forcedAtNativeMs: 0,
      forcedScope: null,
      cleanupCompletedAtNativeMs: 0,
    };
    let snapshot: Record<string, unknown>;
    let closeResult: OwnershipSnapshot | null = null;
    const h = terminalHarness({
      releaseReply: (message) => ({
        v: 1,
        epoch: 1,
        kind: 'cleanup',
        requestId: message['requestId'],
        operationId: 'op',
        found: true,
        cleanup: snapshot['cleanup'],
        terminal: snapshot,
        escalation,
      }),
    });
    const run = await allocated(h);
    await h.backend.spawnTerminal!(
      spawnInput(h, run.claim, run.allocation) as never,
    );
    let now = requested;
    const priorBootstrap = (
      h.internals as unknown as { bootstrap: OwnershipBootstrap }
    ).bootstrap;
    const priorControl = h.internals.control;
    Object.assign(h.internals, {
      workerCleanupScope: 'job',
      workerToken: 'token',
      ownerToken: 'token',
      nativeNow: () => now,
      bootstrap: {
        ...priorBootstrap,
        close: async () => closeResult,
        // Frozen nativeNow would otherwise hang closeWorker's poll loop.
        snapshot: () => {
          now += 10_000;
          return null;
        },
      },
    });
    await h.backend.cancel(run.claim);
    snapshot = {
      ...h.state.snapshot,
      revision: 2,
      interrupt: 'pending',
      decision: { cause: 'cancelled', atNativeMs: requested, error: null },
      cleanup: {
        termination: 'requested',
        jobEmptiness: 'active',
        pendingIo: 'pending',
        finalization: 'pending',
        certainty: 'uncertain',
      },
    };

    now = requested + 2_008;
    expect(await h.backend.release(run.claim)).toMatchObject({
      complete: false,
      certainty: 'uncertain',
    });

    // Null close: no force, cleanup stays uncertain.
    now = requested + 10_000;
    closeResult = null;
    expect(await h.backend.release(run.claim)).toMatchObject({
      complete: false,
      certainty: 'uncertain',
      escalation: { forcedAtNativeMs: 0 },
    });
    h.internals.control = priorControl;
    (
      h.internals as unknown as { pendingClose: unknown; ownerProof: unknown }
    ).pendingClose = null;
    (h.internals as unknown as { ownerProof: unknown }).ownerProof = null;
    (h.internals as unknown as { workerToken: string | null }).workerToken =
      'token';

    // Emptiness proved under the misleading R3 `terminated` label while
    // termination remains unknown as an act: cleanup per proof, zero host force.
    now = requested + 10_000;
    closeResult = {
      ...ownershipSnapshot({
        termination: 'requested',
        jobEmptiness: 'empty',
        pendingIo: 'none',
        finalization: 'complete',
        certainty: 'proved',
      }),
      transition: 'terminated',
      revoked: true,
    };
    expect(await h.backend.release(run.claim)).toMatchObject({
      complete: true,
      certainty: 'proved',
      escalation: {
        forcedAtNativeMs: 0,
        forcedScope: null,
        requestedAtNativeMs: requested,
        gracefulAction: 'interrupt',
      },
    });
    expect(h.internals.operations.has('op')).toBe(false);
  });

  it('reports late native force after a deferred job teardown without inventing a host force', async () => {
    const requested = 100;
    const escalation = {
      gracefulAction: 'interrupt',
      gracefulDetail: null,
      requestedAtNativeMs: requested,
      inputClosedAtNativeMs: requested,
      discardedBytes: 0,
      forcedAtNativeMs: 0,
      forcedScope: null,
      cleanupCompletedAtNativeMs: 0,
    };
    let snapshot: Record<string, unknown>;
    let releaseEscalation: Record<string, unknown> = escalation;
    const h = terminalHarness({
      releaseReply: (message) => ({
        v: 1,
        epoch: 1,
        kind: 'cleanup',
        requestId: message['requestId'],
        operationId: 'op',
        found: true,
        cleanup: snapshot['cleanup'],
        terminal: snapshot,
        escalation: releaseEscalation,
      }),
    });
    const run = await allocated(h);
    const cleanup = vi.fn();
    await h.backend.spawnTerminal!(
      spawnInput(h, run.claim, run.allocation, {
        onCleanup: cleanup,
      }) as never,
    );
    let now = requested;
    const priorBootstrap = (
      h.internals as unknown as { bootstrap: OwnershipBootstrap }
    ).bootstrap;
    Object.assign(h.internals, {
      workerCleanupScope: 'job',
      workerToken: 'token',
      ownerToken: 'token',
      nativeNow: () => now,
      bootstrap: {
        ...priorBootstrap,
        close: async () => ({
          ...ownershipSnapshot({
            termination: 'requested',
            jobEmptiness: 'empty',
            pendingIo: 'none',
            finalization: 'complete',
            certainty: 'proved',
          }),
          transition: 'closed',
          revoked: true,
        }),
        snapshot: () => null,
      },
    });
    await h.backend.cancel(run.claim);
    snapshot = {
      ...h.state.snapshot,
      revision: 2,
      interrupt: 'pending',
      decision: { cause: 'cancelled', atNativeMs: requested, error: null },
      cleanup: {
        termination: 'requested',
        jobEmptiness: 'active',
        pendingIo: 'pending',
        finalization: 'pending',
        certainty: 'uncertain',
      },
    };
    // Another owned request prevents exact-owner teardown from acting.
    h.internals.operations.set('other', { operationId: 'other' } as never);

    now = requested + 10_000;
    expect(await h.backend.release(run.claim)).toMatchObject({
      complete: false,
      certainty: 'uncertain',
    });
    expect(
      cleanup.mock.calls.some(
        (call) =>
          ((call[0] as { escalation?: { forcedAtNativeMs?: number } })
            .escalation?.forcedAtNativeMs ?? 0) !== 0,
      ),
    ).toBe(false);

    h.internals.operations.delete('other');
    // Past the deadline the release path skips a blocking wait; late native
    // force arrives on STATUS instead.
    const forcedAt = now + 5;
    const nativeForce = {
      ...escalation,
      forcedAtNativeMs: forcedAt,
      forcedScope: 'job',
    };
    h.internals.onStatus(
      Buffer.from(
        JSON.stringify({
          v: 1,
          epoch: 1,
          kind: 'terminal-state',
          operationId: 'op',
          reservationId: 7,
          terminal: {
            ...snapshot,
            revision: 3,
          },
          escalation: nativeForce,
        }),
      ),
    );
    const channel = h.internals.operations.get('op') as {
      cleanup: { escalation?: { forcedAtNativeMs?: number } };
    };
    expect(channel.cleanup.escalation?.forcedAtNativeMs).toBe(forcedAt);
    expect(
      cleanup.mock.calls.filter(
        (call) =>
          ((call[0] as { escalation?: { forcedAtNativeMs?: number } })
            .escalation?.forcedAtNativeMs ?? 0) !== 0 &&
          (call[0] as { escalation?: { forcedAtNativeMs?: number } }).escalation
            ?.forcedAtNativeMs !== forcedAt,
      ),
    ).toHaveLength(0);
    void releaseEscalation;
  });

  it('caps a silent job release wait by the remaining cancel-send budget', async () => {
    const requested = 100;
    const h = terminalHarness({
      releaseReply: () => null,
    });
    const run = await allocated(h);
    await h.backend.spawnTerminal!(
      spawnInput(h, run.claim, run.allocation) as never,
    );
    let now = requested;
    const priorBootstrap = (
      h.internals as unknown as { bootstrap: OwnershipBootstrap }
    ).bootstrap;
    Object.assign(h.internals, {
      workerCleanupScope: 'job',
      workerToken: 'token',
      ownerToken: 'token',
      nativeNow: () => now,
      bootstrap: {
        ...priorBootstrap,
        close: async () => ({
          ...ownershipSnapshot({
            termination: 'requested',
            jobEmptiness: 'empty',
            pendingIo: 'none',
            finalization: 'complete',
            certainty: 'proved',
          }),
          transition: 'closed',
          revoked: true,
        }),
        snapshot: () => null,
      },
    });
    await h.backend.cancel(run.claim);
    h.state.snapshot = {
      ...h.state.snapshot,
      revision: 2,
      interrupt: 'pending',
      decision: { cause: 'cancelled', atNativeMs: requested, error: null },
      cleanup: {
        termination: 'requested',
        jobEmptiness: 'active',
        pendingIo: 'pending',
        finalization: 'pending',
        certainty: 'uncertain',
      },
    };

    // Enter the silent waiter 50 ms before the cancel-send deadline.
    now = requested + 10_000 - 50;
    const started = Date.now();
    const released = await h.backend.release(run.claim);
    const elapsed = Date.now() - started;
    expect(elapsed).toBeLessThan(2_000);
    // Emptiness proof completes cleanup; force comes only from the worker.
    expect(released).toMatchObject({
      complete: true,
      certainty: 'proved',
    });
    expect(released.escalation?.forcedAtNativeMs ?? 0).toBe(0);
  });

  it('skips a blocking release wait on a deferred teardown retry past the deadline', async () => {
    const requested = 100;
    const h = terminalHarness({
      releaseReply: () => null,
    });
    const run = await allocated(h);
    await h.backend.spawnTerminal!(
      spawnInput(h, run.claim, run.allocation) as never,
    );
    let now = requested;
    Object.assign(h.internals, {
      workerCleanupScope: 'job',
      workerToken: 'token',
      nativeNow: () => now,
    });
    await h.backend.cancel(run.claim);
    h.state.snapshot = {
      ...h.state.snapshot,
      revision: 2,
      interrupt: 'pending',
      decision: { cause: 'cancelled', atNativeMs: requested, error: null },
      cleanup: {
        termination: 'requested',
        jobEmptiness: 'active',
        pendingIo: 'pending',
        finalization: 'pending',
        certainty: 'uncertain',
      },
    };
    h.internals.operations.set('other', { operationId: 'other' } as never);

    now = requested + 10_000;
    expect(await h.backend.release(run.claim)).toMatchObject({
      complete: false,
      certainty: 'uncertain',
    });
    // Still deferred; a second release past the deadline must not wait 10 s.
    const started = Date.now();
    expect(await h.backend.release(run.claim)).toMatchObject({
      complete: false,
      certainty: 'uncertain',
    });
    expect(Date.now() - started).toBeLessThan(2_000);
  });

  it('still sends RELEASE for a cancelled job-scoped strict pipeline past the terminal hold budget', async () => {
    // R5: the cancel-send budget gate is terminal-only. A Windows strict
    // pipeline must still put RELEASE on the wire after the 10 s mark.
    const requested = 100;
    const harness = pipelineHarness();
    const produced = await spawned(harness, acceptOutput);
    let now = requested;
    const closeWorker = vi.fn(async () => ({
      scope: 'job' as const,
      complete: true,
      certainty: 'proved' as const,
      pending: [],
    }));
    Object.assign(harness.internals, {
      workerCleanupScope: 'job',
      workerToken: 'token',
      nativeNow: () => now,
      closeWorker,
    });
    await harness.backend.cancel(produced.claim);
    now = requested + 10_000;
    const before = harness.sent.filter(
      (item) => item.kind === 'release',
    ).length;
    expect(await harness.backend.release(produced.claim)).toMatchObject({
      complete: true,
      certainty: 'proved',
    });
    expect(harness.sent.filter((item) => item.kind === 'release').length).toBe(
      before + 1,
    );
    expect(harness.internals.operations.has('op')).toBe(false);
    // Exact completed claim stays reusable (idempotent proved release).
    await expect(
      harness.backend.release(produced.claim),
    ).resolves.toMatchObject({
      complete: true,
      certainty: 'proved',
    });
  });

  it('keeps a prior native force across an escalation-free observation and replaces it with a later native force', async () => {
    const requested = 100;
    const h = terminalHarness();
    const run = await allocated(h);
    await h.backend.spawnTerminal!(
      spawnInput(h, run.claim, run.allocation) as never,
    );
    const channel = h.internals.operations.get('op') as {
      cleanup: {
        escalation?: Record<string, unknown>;
      };
    };
    const priorNative = {
      gracefulAction: 'interrupt',
      gracefulDetail: null,
      requestedAtNativeMs: requested,
      inputClosedAtNativeMs: requested,
      discardedBytes: 0,
      forcedAtNativeMs: 5_000,
      forcedScope: 'job',
      cleanupCompletedAtNativeMs: 0,
    };
    channel.cleanup = {
      ...channel.cleanup,
      escalation: priorNative,
    };

    // Escalation-free observation keeps the previous native fact.
    h.internals.onStatus(
      Buffer.from(
        JSON.stringify({
          v: 1,
          epoch: 1,
          kind: 'terminal-state',
          operationId: 'op',
          reservationId: 7,
          terminal: {
            ...h.state.snapshot,
            revision: 2,
            interrupt: 'pending',
            decision: {
              cause: 'cancelled',
              atNativeMs: requested,
              error: null,
            },
            cleanup: {
              termination: 'requested',
              jobEmptiness: 'active',
              pendingIo: 'pending',
              finalization: 'pending',
              certainty: 'uncertain',
            },
          },
        }),
      ),
    );
    expect(channel.cleanup.escalation?.['forcedAtNativeMs']).toBe(5_000);

    const laterNative = {
      ...priorNative,
      forcedAtNativeMs: 9_000,
      forcedScope: 'job',
    };
    h.internals.onStatus(
      Buffer.from(
        JSON.stringify({
          v: 1,
          epoch: 1,
          kind: 'terminal-state',
          operationId: 'op',
          reservationId: 7,
          terminal: {
            ...h.state.snapshot,
            revision: 3,
            interrupt: 'pending',
            decision: {
              cause: 'cancelled',
              atNativeMs: requested,
              error: null,
            },
            cleanup: {
              termination: 'requested',
              jobEmptiness: 'active',
              pendingIo: 'pending',
              finalization: 'pending',
              certainty: 'uncertain',
            },
          },
          escalation: laterNative,
        }),
      ),
    );
    expect(channel.cleanup.escalation?.['forcedAtNativeMs']).toBe(9_000);
  });

  it('keeps process-group cancel hold unbounded past the job silent-release bound', async () => {
    const requested = 100;
    const escalation = {
      gracefulAction: 'interrupt',
      gracefulDetail: null,
      requestedAtNativeMs: requested,
      inputClosedAtNativeMs: requested,
      discardedBytes: 0,
      forcedAtNativeMs: 0,
      forcedScope: null,
      cleanupCompletedAtNativeMs: 0,
    };
    let snapshot: Record<string, unknown>;
    const h = terminalHarness({
      releaseReply: (message) => ({
        v: 1,
        epoch: 1,
        kind: 'cleanup',
        requestId: message['requestId'],
        operationId: 'op',
        found: true,
        cleanup: snapshot['cleanup'],
        terminal: snapshot,
        escalation,
      }),
    });
    const run = await allocated(h);
    await h.backend.spawnTerminal!(
      spawnInput(h, run.claim, run.allocation) as never,
    );
    let now = requested;
    const closeWorker = vi.fn(async () => ({
      scope: 'process-group' as const,
      complete: true,
      certainty: 'proved' as const,
      pending: [],
    }));
    Object.assign(h.internals, {
      workerCleanupScope: 'process-group',
      workerToken: 'token',
      nativeNow: () => now,
      closeWorker,
    });
    await h.backend.cancel(run.claim);
    snapshot = {
      ...h.state.snapshot,
      revision: 2,
      interrupt: 'pending',
      decision: { cause: 'cancelled', atNativeMs: requested, error: null },
      cleanup: {
        termination: 'requested',
        jobEmptiness: 'active',
        pendingIo: 'pending',
        finalization: 'pending',
        certainty: 'uncertain',
      },
    };

    now = requested + 10_000;
    expect(await h.backend.release(run.claim)).toMatchObject({
      complete: false,
      certainty: 'uncertain',
      pending: ['op'],
    });
    expect(closeWorker).not.toHaveBeenCalled();
    expect(h.internals.operations.has('op')).toBe(true);
  });

  it('ends the job cancel hold when an incomplete release answer carries force', async () => {
    const requested = 100;
    const escalation = {
      gracefulAction: 'interrupt',
      gracefulDetail: null,
      requestedAtNativeMs: requested,
      inputClosedAtNativeMs: requested,
      discardedBytes: 0,
      forcedAtNativeMs: 0,
      forcedScope: null,
      cleanupCompletedAtNativeMs: 0,
    };
    let snapshot: Record<string, unknown>;
    let releaseEscalation: Record<string, unknown> = escalation;
    const h = terminalHarness({
      releaseReply: (message) => ({
        v: 1,
        epoch: 1,
        kind: 'cleanup',
        requestId: message['requestId'],
        operationId: 'op',
        found: true,
        cleanup: snapshot['cleanup'],
        terminal: snapshot,
        escalation: releaseEscalation,
      }),
    });
    const run = await allocated(h);
    const closeWorker = vi.fn(async () => ({
      scope: 'job' as const,
      complete: true,
      certainty: 'proved' as const,
      pending: [],
    }));
    await h.backend.spawnTerminal!(
      spawnInput(h, run.claim, run.allocation) as never,
    );
    let now = requested;
    Object.assign(h.internals, {
      workerCleanupScope: 'job',
      workerToken: 'token',
      nativeNow: () => now,
      closeWorker,
    });
    await h.backend.cancel(run.claim);
    snapshot = {
      ...h.state.snapshot,
      revision: 2,
      interrupt: 'pending',
      decision: { cause: 'cancelled', atNativeMs: requested, error: null },
      cleanup: {
        termination: 'requested',
        jobEmptiness: 'active',
        pendingIo: 'pending',
        finalization: 'pending',
        certainty: 'uncertain',
      },
    };

    now = requested + 2_008;
    expect(await h.backend.release(run.claim)).toMatchObject({
      complete: false,
      certainty: 'uncertain',
      pending: ['op'],
    });
    expect(closeWorker).not.toHaveBeenCalled();

    const forcedAt = now + 1;
    releaseEscalation = {
      ...escalation,
      forcedAtNativeMs: forcedAt,
      forcedScope: 'job',
    };
    // Still incomplete: force alone must end the hold and be reported.
    expect(await h.backend.release(run.claim)).toMatchObject({
      escalation: { forcedAtNativeMs: forcedAt, forcedScope: 'job' },
    });
    expect(closeWorker).toHaveBeenCalled();
    expect(h.internals.operations.has('op')).toBe(false);
  });

  it('keeps a job cancel hold when the console leader exits while the Job is still live', async () => {
    // Finding 2: root exit alone must not authorize job teardown during grace.
    const requested = 100;
    const escalation = {
      gracefulAction: 'interrupt',
      gracefulDetail: null,
      requestedAtNativeMs: requested,
      inputClosedAtNativeMs: requested,
      discardedBytes: 0,
      forcedAtNativeMs: 0,
      forcedScope: null,
      cleanupCompletedAtNativeMs: 0,
    };
    let snapshot: Record<string, unknown>;
    let releaseEscalation: Record<string, unknown> = escalation;
    const h = terminalHarness({
      releaseReply: (message) => ({
        v: 1,
        epoch: 1,
        kind: 'cleanup',
        requestId: message['requestId'],
        operationId: 'op',
        found: true,
        cleanup: snapshot['cleanup'],
        terminal: snapshot,
        escalation: releaseEscalation,
      }),
    });
    const run = await allocated(h);
    const exits = vi.fn();
    await h.backend.spawnTerminal!(
      spawnInput(h, run.claim, run.allocation, { onExit: exits }) as never,
    );
    let now = requested;
    const closeWorker = vi.fn(async () => ({
      scope: 'job' as const,
      complete: true,
      certainty: 'proved' as const,
      pending: [],
    }));
    Object.assign(h.internals, {
      workerCleanupScope: 'job',
      workerToken: 'token',
      nativeNow: () => now,
      closeWorker,
    });
    await h.backend.cancel(run.claim);
    snapshot = {
      ...h.state.snapshot,
      revision: 2,
      interrupt: 'pending',
      decision: { cause: 'cancelled', atNativeMs: requested, error: null },
      exit: {
        exitCode: 1,
        signal: null,
        coreDump: false,
        atNativeMs: requested + 50,
        certainty: 'proved',
      },
      cleanup: {
        termination: 'requested',
        jobEmptiness: 'active',
        pendingIo: 'pending',
        finalization: 'pending',
        certainty: 'uncertain',
      },
    };

    now = requested + 2_008;
    expect(await h.backend.release(run.claim)).toMatchObject({
      complete: false,
      certainty: 'uncertain',
      pending: ['op'],
    });
    expect(exits).toHaveBeenCalledTimes(1);
    expect(closeWorker).not.toHaveBeenCalled();
    expect(h.internals.operations.has('op')).toBe(true);

    const forcedAt = now + 1;
    releaseEscalation = {
      ...escalation,
      forcedAtNativeMs: forcedAt,
      forcedScope: 'job',
      cleanupCompletedAtNativeMs: forcedAt + 1,
    };
    snapshot = {
      ...snapshot,
      revision: 3,
      interrupt: 'written',
      console: {
        ...(snapshot['console'] as object),
        closeRequested: true,
        closeReturned: true,
      },
      input: {
        ...(snapshot['input'] as object),
        fence: { finalOffset: 0, fence: 'applied' },
        closed: true,
      },
      output: {
        ...(snapshot['output'] as object),
        end: { kind: 'eof', finalOffset: 0, atNativeMs: forcedAt + 1 },
        closed: true,
      },
      cleanup: {
        termination: 'observed',
        jobEmptiness: 'empty',
        pendingIo: 'none',
        finalization: 'complete',
        certainty: 'proved',
      },
    };
    expect(await h.backend.release(run.claim)).toMatchObject({
      complete: true,
      escalation: { forcedAtNativeMs: forcedAt, forcedScope: 'job' },
    });
    expect(closeWorker).toHaveBeenCalledTimes(1);
  });

  it('retains an uncertain terminal launch rather than inferring no child from transport loss', async () => {
    const harness = terminalHarness({ failSpawn: true });
    const run = await allocated(harness);
    await expect(
      harness.backend.spawnTerminal!(
        spawnInput(harness, run.claim, run.allocation) as never,
      ),
    ).rejects.toBeDefined();
    expect(harness.internals.operations.has('op')).toBe(true);
    expect(harness.internals.reservations.has('op')).toBe(true);
    const release = await harness.backend.release(run.claim);
    expect(harness.sent.some((item) => item.kind === 'release')).toBe(true);
    expect(release).toMatchObject({ complete: false, certainty: 'uncertain' });
    expect(harness.internals.operations.has('op')).toBe(true);
  });
  const turn = () => new Promise<void>((resolve) => setTimeout(resolve, 0));
  const hostSnapshot = (overrides: Record<string, unknown> = {}) => {
    const raw = terminalSnapshotRaw({
      cleanup: {
        scope: 'job',
        complete: false,
        certainty: 'uncertain',
        pending: ['terminal-input', 'terminal-output'],
      },
      ...overrides,
    });
    const parsed = parseTerminalSnapshot(raw, {
      streams: { input: 10, output: 11 },
      inputSource: 'pipe',
      deadlineNativeMs: 5_000,
    });
    if (!parsed.ok)
      throw new Error('probe fixture invalid: ' + parsed.error.message);
    return parsed.value;
  };
  const ledger = () =>
    new TerminalLedger({
      input: 10,
      output: 11,
      inputSource: 'pipe',
      deadlineNativeMs: 5_000,
    });

  describe('I43 focused hostile adapter probes', () => {
    it('detaches retained snapshots and delivered facts from caller mutation', () => {
      const state = ledger();
      const snapshot = hostSnapshot({
        exit: {
          exitCode: 0,
          signal: null,
          atNativeMs: 20,
          certainty: 'proved',
        },
        decision: { cause: 'exited', atNativeMs: 20, error: null },
      });
      const original = structuredClone(snapshot);
      const accepted = state.accept(snapshot);
      expect(accepted.ok).toBe(true);
      if (!accepted.ok) throw new Error('snapshot was rejected');
      const exit = accepted.events.find((event) => event.kind === 'exit');
      expect(exit?.kind).toBe('exit');
      if (exit?.kind !== 'exit') throw new Error('exit was not delivered');
      (exit.fact as { exitCode: number | null }).exitCode = 7;
      (snapshot.launch as { pid: number | null }).pid = 99;
      const detached = state.snapshot();
      if (detached === null) throw new Error('snapshot was not retained');
      (detached.launch as { pid: number | null }).pid = 100;
      expect(state.snapshot()).toEqual(original);
      expect(state.accept(original)).toMatchObject({
        ok: true,
        changed: false,
      });
    });

    it('bounds the revision history after accepting each current snapshot', () => {
      const state = ledger();
      for (let revision = 1; revision <= 20; revision++) {
        expect(state.accept(hostSnapshot({ revision })).ok).toBe(true);
        expect(
          (state as unknown as { history: Map<number, unknown> }).history.size,
        ).toBeLessThanOrEqual(8);
      }
      expect(state.snapshot()?.revision).toBe(20);
    });

    it('coalesces overlapping whole-close observers without replacing a waiter', async () => {
      vi.useFakeTimers();
      try {
        const h = terminalHarness();
        const run = await allocated(h);
        await h.backend.spawnTerminal!(
          spawnInput(h, run.claim, run.allocation) as never,
        );
        const input = {
          claim: run.claim,
          stream: run.allocation.output,
          finalOffset: 0,
          drainDeadlineNativeMs: 50,
        };
        const results = Promise.allSettled([
          h.backend.closeTerminal!(input),
          h.backend.closeTerminal!(input),
        ]);
        await vi.runAllTimersAsync();
        const outcomes = await results;

        expect(h.sent.filter((x) => x.kind === 'terminal-close')).toHaveLength(
          1,
        );
        expect(outcomes.every((x) => x.status === 'fulfilled')).toBe(true);
      } finally {
        vi.useRealTimers();
      }
    });

    it('coalesces overlapping stdin-close observers under one native request', async () => {
      const h = terminalHarness();
      const run = await allocated(h);
      await h.backend.spawnTerminal!(
        spawnInput(h, run.claim, run.allocation) as never,
      );
      const input = {
        claim: run.claim,
        stream: run.allocation.input,
        finalOffset: 0,
        drainDeadlineNativeMs: 50,
      };
      const outcomes = await Promise.allSettled([
        h.backend.closeStdin(input),
        h.backend.closeStdin(input),
      ]);

      expect(h.sent.filter((x) => x.kind === 'close')).toHaveLength(1);
      expect(outcomes.every((x) => x.status === 'fulfilled')).toBe(true);
    });

    it.each(['stream', 'stdin'] as const)(
      'shares pipe-input close ownership when %s arrives first',
      async (first) => {
        const h = terminalHarness();
        const run = await allocated(h);
        await h.backend.spawnTerminal!(
          spawnInput(h, run.claim, run.allocation) as never,
        );
        const input = {
          claim: run.claim,
          stream: run.allocation.input,
          finalOffset: 0,
          drainDeadlineNativeMs: 10_000,
        };
        const original = h.internals.onStatus.bind(h.internals);
        const held: Buffer[] = [];
        let holding = true;
        h.internals.onStatus = (payload) => {
          const message = JSON.parse(payload.toString());
          if (
            message.kind === 'close-ack' ||
            message.kind === 'terminal-close-ack'
          ) {
            if (holding) {
              message.terminal.input.closed = false;
              message.terminal.input.fence = {
                finalOffset: 0,
                fence: 'queued',
              };
              for (const fact of message.terminal.closes)
                fact.closedDirections = [];
              if (message.kind === 'close-ack') message.fence = 'queued';
              held.push(Buffer.from(JSON.stringify(message)));
              return;
            }
            message.terminal.input.closed = true;
          }
          original(Buffer.from(JSON.stringify(message)));
        };
        const stream = () =>
          h.backend.closeTerminal!({ ...input, direction: 'in' });
        const stdin = () => h.backend.closeStdin(input);
        const firstPending = first === 'stream' ? stream() : stdin();
        const secondPending = first === 'stream' ? stdin() : stream();
        const outcomes = Promise.all([firstPending, secondPending]);
        await turn();
        const commands = h.sent.filter(
          (x) => x.kind === 'close' || x.kind === 'terminal-close',
        );
        holding = false;
        for (const payload of held) original(payload);
        const results = await outcomes;
        expect(commands).toHaveLength(1);
        expect(results[first === 'stream' ? 0 : 1]).toMatchObject({
          closed: false,
          closedDirections: [],
        });
        expect(results[first === 'stdin' ? 0 : 1]).toMatchObject({
          kind: 'accepted',
          fence: 'queued',
        });

        await expect(
          h.backend.closeStdin({ ...input, drainDeadlineNativeMs: 10_001 }),
        ).resolves.toMatchObject({
          kind: 'rejected',
          error: { code: 'STREAM_CLOSED' },
        });
        await expect(
          h.backend.closeTerminal!({
            ...input,
            direction: 'in',
            finalOffset: 1,
          }),
        ).rejects.toMatchObject({ code: 'STREAM_CLOSED' });
        expect(
          h.sent.filter(
            (x) => x.kind === 'close' || x.kind === 'terminal-close',
          ),
        ).toHaveLength(1);

        await expect(stdin()).resolves.toMatchObject({
          kind: 'accepted',
          fence: 'applied',
        });
        await expect(stream()).resolves.toMatchObject({
          closed: true,
          closedDirections: ['in'],
        });
        const retries = h.sent.filter(
          (x) => x.kind === 'close' || x.kind === 'terminal-close',
        );
        expect(retries).toHaveLength(2);
        expect(retries[1].payload).toEqual(retries[0].payload);
        await expect(
          h.backend.closeStdin({ ...input, drainDeadlineNativeMs: 10_001 }),
        ).resolves.toMatchObject({ kind: 'rejected' });
        await expect(
          h.backend.closeTerminal!({
            ...input,
            direction: 'in',
            drainDeadlineNativeMs: 10_001,
          }),
        ).rejects.toMatchObject({ code: 'STREAM_CLOSED' });
      },
    );

    it.each([null, { finalOffset: 4, fence: 'queued' }])(
      'adopts a scoped CLOSE refusal with prior fence %j without failing other controls',
      async (fence) => {
        const h = terminalHarness();
        const run = await allocated(h);
        const failure = vi.fn();
        const progress = vi.fn();
        await h.backend.spawnTerminal!(
          spawnInput(h, run.claim, run.allocation, {
            onFailure: failure,
            onInputProgress: progress,
          }) as never,
        );
        const original = h.internals.onStatus.bind(h.internals);
        const refusal = {
          code: 'STREAM_CLOSED',
          phase: 'close',
          message: 'input close conflicts',
          retryable: true,
          certainty: 'uncertain',
        };
        h.internals.onStatus = (payload) => {
          const message = JSON.parse(payload.toString());
          if (message.kind === 'close-ack') {
            message.accepted = false;
            message.error = refusal;
            message.fence = null;
            message.terminal.input.fence = fence;
            message.terminal.input.counters = {
              accepted: 2,
              written: 1,
              discarded: 0,
              retained: 0,
              peerRead: null,
            };
            message.acceptedBytes = 2;
            message.writtenBytes = 1;
            h.state.snapshot = structuredClone(message.terminal);
          }
          original(Buffer.from(JSON.stringify(message)));
        };
        await expect(
          h.backend.closeStdin({
            claim: run.claim,
            stream: run.allocation.input,
            finalOffset: 0,
            drainDeadlineNativeMs: 10_000,
          }),
        ).resolves.toMatchObject({
          kind: 'rejected',
          acceptedBytes: 2,
          certainty: 'uncertain',
          error: refusal,
        });
        expect(progress).toHaveBeenCalledWith({
          acceptedBytes: 2,
          writtenBytes: 1,
          discardedBytes: 0,
        });
        expect(failure).not.toHaveBeenCalled();
        await expect(
          h.backend.resizeTerminal!({
            claim: run.claim,
            geometry: { cols: 90, rows: 30 },
          }),
        ).resolves.toMatchObject({ applied: true });
      },
    );

    it('consumes a failed fence while the worker is behind the sent cursor', async () => {
      const h = pipelineHarness();
      const progress = vi.fn();
      const { claim, allocation } = await allocatePipeline(h);
      await h.backend.spawnPipeline!({
        claim,
        config: pipelineConfig(),
        streams: allocation,
        input: { maxWriteBytes: 65_536, highWaterMark: 65_536, overshoot: 0 },
        deadlineNativeMs: 10_000,
        onOutput: async () => ({ acceptedBytes: 0, error: null }),
        onProducerEnd: () => {},
        onStageExit: () => {},
        onExit: () => {},
        onDeadline: () => {},
        onCleanup: () => {},
        onFailure: () => {},
        onConsumerFact: () => {},
        onInputProgress: progress,
      } as never);
      // The data connection carries the framed input; the harness mock only
      // needs to accept it, since delivery is never the write's own proof.
      (h.internals.data as { write?: unknown }).write = () => undefined;
      // The worker grants input credit exactly as it would on a live graph.
      h.internals.onStatus(
        Buffer.from(
          JSON.stringify({
            v: 1,
            epoch: 1,
            kind: 'credit',
            streamNumber: 10,
            direction: 'in',
            bytes: 65_536,
          }),
        ),
      );
      const stdin = allocation.exposed.stdin;
      if (stdin === null) throw new Error('expected a pipe stdin stream');
      const written = await h.backend.write({
        claim,
        stream: stdin,
        offset: 0,
        bytes: new Uint8Array([1, 2, 3, 4]),
        deadlineNativeMs: 10_000,
      } as never);
      expect(written).toMatchObject({ kind: 'accepted' });
      // The worker's natural end settles the fence before its last DATA
      // arrives: accepted and written sit behind the broker's sent cursor.
      h.replies.set('close', {
        v: 1,
        epoch: 1,
        kind: 'close-ack',
        operationId: 'op',
        streamNumber: 10,
        direction: 'in',
        finalOffset: 4,
        acceptedBytes: 2,
        writtenBytes: 1,
        discarded: [{ start: 1, end: 2 }],
        fence: 'failed',
      });
      const outcome = await h.backend.closeStdin({
        claim,
        stream: stdin,
        finalOffset: 4,
        drainDeadlineNativeMs: 10_000,
      });
      // Never a protocol violation: the ordered prefixes validate, and the
      // accepted count is the worker's own, behind the sent cursor.
      expect(outcome).toMatchObject({
        kind: 'rejected',
        acceptedBytes: 2,
        certainty: 'uncertain',
      });
      expect(progress).toHaveBeenCalledWith(
        expect.objectContaining({ discardedBytes: 1 }),
      );
    });

    it('propagates general-close refusal after adopting its authentic snapshot', async () => {
      const h = terminalHarness();
      const run = await allocated(h);
      const snapshots = vi.fn();
      await h.backend.spawnTerminal!(
        spawnInput(h, run.claim, run.allocation, {
          onTerminalSnapshot: snapshots,
        }) as never,
      );
      const original = h.internals.onStatus.bind(h.internals);
      h.internals.onStatus = (payload) => {
        const message = JSON.parse(payload.toString());
        if (message.kind === 'terminal-close-ack') {
          message.accepted = false;
          message.error = {
            code: 'STREAM_CLOSED',
            phase: 'close',
            message: 'close refused',
            retryable: false,
            certainty: 'proved',
          };
          message.terminal = terminalSnapshotRaw({ revision: 2 });
        }
        original(Buffer.from(JSON.stringify(message)));
      };
      await expect(
        h.backend.closeTerminal!({
          claim: run.claim,
          stream: run.allocation.output,
          direction: 'out',
          drainDeadlineNativeMs: 10_000,
        }),
      ).rejects.toMatchObject({
        code: 'STREAM_CLOSED',
        message: 'close refused',
      });
      expect(snapshots).toHaveBeenLastCalledWith(
        expect.objectContaining({ revision: 2 }),
      );
    });

    it('keeps a timed-out input close uncertain and retries its exact command', async () => {
      vi.useFakeTimers();
      try {
        const h = terminalHarness();
        const run = await allocated(h);
        await h.backend.spawnTerminal!(
          spawnInput(h, run.claim, run.allocation) as never,
        );
        const original = h.internals.onStatus.bind(h.internals);
        let dropped = false;
        h.internals.onStatus = (payload) => {
          if (!dropped && JSON.parse(payload.toString()).kind === 'close-ack') {
            dropped = true;
            return;
          }
          original(payload);
        };
        const input = {
          claim: run.claim,
          stream: run.allocation.input,
          finalOffset: 0,
          drainDeadlineNativeMs: 50,
        };
        const pending = h.backend.closeStdin(input);
        await vi.runAllTimersAsync();
        expect(await pending).toMatchObject({
          kind: 'rejected',
          certainty: 'uncertain',
        });
        await expect(h.backend.closeStdin(input)).resolves.toMatchObject({
          kind: 'accepted',
          fence: 'applied',
        });
        const commands = h.sent.filter((x) => x.kind === 'close');
        expect(commands).toHaveLength(2);
        expect(commands[1].payload).toEqual(commands[0].payload);
      } finally {
        vi.useRealTimers();
      }
    });

    it('reobserves an applied input fence until native closure is actually observed', async () => {
      const h = terminalHarness();
      const run = await allocated(h);
      await h.backend.spawnTerminal!(
        spawnInput(h, run.claim, run.allocation) as never,
      );
      const input = {
        claim: run.claim,
        stream: run.allocation.input,
        finalOffset: 0,
        drainDeadlineNativeMs: 10_000,
      };
      await expect(h.backend.closeStdin(input)).resolves.toMatchObject({
        kind: 'accepted',
        fence: 'applied',
      });
      const original = h.internals.onStatus.bind(h.internals);
      h.internals.onStatus = (payload) => {
        const message = JSON.parse(payload.toString());
        if (message.kind === 'close-ack') message.terminal.input.closed = true;
        original(Buffer.from(JSON.stringify(message)));
      };
      await expect(
        h.backend.closeTerminal!({ ...input, direction: 'in' }),
      ).resolves.toMatchObject({ closed: true });
      const commands = h.sent.filter((x) => x.kind === 'close');
      expect(commands).toHaveLength(2);
      expect(commands[1].payload).toEqual(commands[0].payload);
    });

    it('settles a CLOSE write failure without losing the retained retry identity', async () => {
      const h = terminalHarness();
      const run = await allocated(h);
      await h.backend.spawnTerminal!(
        spawnInput(h, run.claim, run.allocation) as never,
      );
      const control = h.internals.control as {
        write: (...args: [number, string, number, number, Buffer]) => void;
      };
      const write = control.write.bind(control);
      const attempts: Buffer[] = [];
      control.write = (...args) => {
        if (args[0] === FRAME_TYPE.CLOSE) {
          attempts.push(args[4]);
          if (attempts.length === 1)
            throw new Error('owned transport write failed');
        }
        write(...args);
      };
      const input = {
        claim: run.claim,
        stream: run.allocation.input,
        finalOffset: 0,
        drainDeadlineNativeMs: 10_000,
      };
      await expect(
        h.backend.closeTerminal!({ ...input, direction: 'in' }),
      ).rejects.toMatchObject({ code: 'NATIVE_ERROR', certainty: 'uncertain' });
      expect(
        (h.backend as unknown as { pending: Map<string, unknown> }).pending
          .size,
      ).toBe(0);
      await expect(h.backend.closeStdin(input)).resolves.toMatchObject({
        kind: 'accepted',
        fence: 'applied',
      });
      expect(attempts).toHaveLength(2);
      expect(attempts[1]).toEqual(attempts[0]);
    });

    it.each(['whole', 'stdin'] as const)(
      'converges whole-close input ownership when %s arrives first',
      async (first) => {
        const h = terminalHarness();
        const run = await allocated(h);
        await h.backend.spawnTerminal!(
          spawnInput(h, run.claim, run.allocation) as never,
        );
        const input = {
          claim: run.claim,
          stream: run.allocation.input,
          finalOffset: 0,
          drainDeadlineNativeMs: 10_000,
        };
        const original = h.internals.onStatus.bind(h.internals);
        const held: Buffer[] = [];
        h.internals.onStatus = (payload) => {
          held.push(payload);
        };
        const whole = () =>
          h.backend.closeTerminal!({
            ...input,
            stream: run.allocation.output,
            drainDeadlineNativeMs: 12_000,
          });
        const stdin = () => h.backend.closeStdin(input);
        const firstPending = first === 'whole' ? whole() : stdin();
        await expect(
          h.backend.closeStdin({ ...input, finalOffset: 1 }),
        ).resolves.toMatchObject({
          kind: 'rejected',
          error: { code: 'STREAM_CLOSED' },
        });
        const secondPending = first === 'whole' ? stdin() : whole();
        const outcomes = Promise.all([firstPending, secondPending]);
        await turn();
        h.internals.onStatus = original;
        for (const payload of held) original(payload);
        await outcomes;
        expect(h.sent.filter((x) => x.kind === 'close')).toHaveLength(1);
        expect(h.sent.filter((x) => x.kind === 'terminal-close')).toHaveLength(
          1,
        );
        expect(
          h.sent
            .filter((x) => x.kind === 'close' || x.kind === 'terminal-close')
            .every((x) => x.payload['finalOffset'] === 0),
        ).toBe(true);
      },
    );

    it('rejects a malformed CLOSE refusal without adopting its snapshot', async () => {
      const h = terminalHarness();
      const run = await allocated(h);
      const snapshots = vi.fn();
      await h.backend.spawnTerminal!(
        spawnInput(h, run.claim, run.allocation, {
          onTerminalSnapshot: snapshots,
        }) as never,
      );
      const original = h.internals.onStatus.bind(h.internals);
      h.internals.onStatus = (payload) => {
        const message = JSON.parse(payload.toString());
        if (message.kind === 'close-ack') {
          message.accepted = false;
          message.error = {
            code: 'STREAM_CLOSED',
            phase: 'invented',
            message: 'invalid phase',
            retryable: false,
          };
          message.fence = null;
        }
        original(Buffer.from(JSON.stringify(message)));
      };
      const count = snapshots.mock.calls.length;
      await expect(
        h.backend.closeStdin({
          claim: run.claim,
          stream: run.allocation.input,
          finalOffset: 0,
          drainDeadlineNativeMs: 10_000,
        }),
      ).rejects.toMatchObject({ code: 'PROTOCOL_VIOLATION' });
      expect(snapshots).toHaveBeenCalledTimes(count);
    });

    it('retries a malformed stdin-close reply with its original native identity and deadline', async () => {
      const h = terminalHarness();
      const run = await allocated(h);
      await h.backend.spawnTerminal!(
        spawnInput(h, run.claim, run.allocation) as never,
      );
      const original = h.internals.onStatus.bind(h.internals);
      let corrupt = true;
      h.internals.onStatus = (payload) => {
        const message = JSON.parse(payload.toString());
        if (message.kind === 'close-ack' && corrupt) {
          message.terminal.input.fence = null;
          corrupt = false;
        }
        original(Buffer.from(JSON.stringify(message)));
      };
      const input = {
        claim: run.claim,
        stream: run.allocation.input,
        finalOffset: 0,
        drainDeadlineNativeMs: 50,
      };
      await expect(h.backend.closeStdin(input)).rejects.toMatchObject({
        code: 'PROTOCOL_VIOLATION',
      });
      await h.backend.closeStdin(input);
      const commands = h.sent
        .filter((x) => x.kind === 'close')
        .map((x) => x.payload);

      expect(commands).toHaveLength(2);
      expect(commands[1]).toEqual(commands[0]);
    });

    it('delivers the native owner decision before an early live exit', async () => {
      const events: string[] = [];
      const exit = {
        exitCode: 0,
        signal: null,
        atNativeMs: 20,
        certainty: 'proved',
      };
      const h = terminalHarness({
        spawnSnapshot: (message) => {
          h.internals.onStatus(
            Buffer.from(
              JSON.stringify({
                v: 1,
                epoch: 1,
                kind: 'exit',
                operationId: 'op',
                ...exit,
              }),
            ),
          );
          return terminalSnapshotRaw({
            geometry: { cols: 80, rows: 24, requestId: message['requestId'] },
            exit,
            decision: { cause: 'cancelled', atNativeMs: 10, error: null },
          });
        },
      });
      const run = await allocated(h);
      await h.backend.spawnTerminal!(
        spawnInput(h, run.claim, run.allocation, {
          onTerminalSnapshot: (s: { decision: { cause: string } }) =>
            events.push('decision:' + s.decision.cause),
          onExit: () => events.push('exit'),
        }) as never,
      );

      expect(events).toEqual(['decision:cancelled', 'exit']);
    });

    it.each(['cancel-discard', 'stream-reset'])(
      'preserves a native forced-close %s frame at the acknowledged prefix',
      async (cause) => {
        const h = terminalHarness();
        const run = await allocated(h);
        const ends: unknown[] = [];
        const failures = vi.fn();
        await h.backend.spawnTerminal!(
          spawnInput(h, run.claim, run.allocation, {
            onOutput: async () => ({ acceptedBytes: 3, error: null }),
            onProducerEnd: (_n: number, fact: unknown) => ends.push(fact),
            onFailure: failures,
          }) as never,
        );
        h.internals.onDataFrame(dataFrame(11, 0, 'abc'));
        await waitUntil(() => h.sent.some((x) => x.kind === 'output-ack'));
        h.internals.onControlFrame(
          terminalEndFrame(11, 3, {
            kind: 'forced-close',
            observedOffset: 3,
            cause,
            atNativeMs: 20,
          }),
        );
        await turn();
        expect(ends).toEqual([
          { kind: 'forced-close', observedOffset: 3, cause },
        ]);
        const snapshot = terminalSnapshotRaw({
          revision: 2,
          geometry: h.state.snapshot['geometry'],
          output: {
            readOffset: 3,
            acknowledgedOffset: 3,
            end: {
              kind: 'forced-close',
              observedOffset: 3,
              cause,
              atNativeMs: 20,
            },
            closed: true,
            discarded: null,
          },
        });
        h.internals.onStatus(
          Buffer.from(
            JSON.stringify({
              v: 1,
              epoch: 1,
              kind: 'terminal-state',
              operationId: 'op',
              reservationId: 7,
              terminal: snapshot,
            }),
          ),
        );
        expect(failures).not.toHaveBeenCalled();
        expect(ends).toHaveLength(1);
      },
    );

    it('keeps a native forced-close frame behind its borrowed output callback', async () => {
      const h = terminalHarness();
      const run = await allocated(h);
      const ends: unknown[] = [];
      let release!: () => void;
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      await h.backend.spawnTerminal!(
        spawnInput(h, run.claim, run.allocation, {
          onOutput: async () => {
            await gate;
            return { acceptedBytes: 3, error: null };
          },
          onProducerEnd: (_n: number, fact: unknown) => ends.push(fact),
        }) as never,
      );
      h.internals.onDataFrame(dataFrame(11, 0, 'abc'));
      h.internals.onControlFrame(
        terminalEndFrame(11, 3, {
          kind: 'forced-close',
          observedOffset: 3,
          cause: 'cancel-discard',
          atNativeMs: 20,
        }),
      );
      expect(ends).toEqual([]);
      release();
      await waitUntil(() => ends.length === 1);
      expect(ends).toEqual([
        { kind: 'forced-close', observedOffset: 3, cause: 'cancel-discard' },
      ]);
    });

    it.each([
      'json',
      'operation',
      'input-stream',
      'epoch',
      'direction',
      'offset',
    ])('rejects a malformed terminal end frame: %s', async (change) => {
      const h = terminalHarness();
      const run = await allocated(h);
      const ends = vi.fn();
      const failures = vi.fn();
      await h.backend.spawnTerminal!(
        spawnInput(h, run.claim, run.allocation, {
          onProducerEnd: ends,
          onFailure: failures,
        }) as never,
      );
      let frame = terminalEndFrame(11, 0);
      if (change === 'json') frame = { ...frame, payload: Buffer.from('{') };
      if (change === 'operation') {
        const raw = JSON.parse(frame.payload.toString());
        raw.operationId = 'other';
        frame = { ...frame, payload: Buffer.from(JSON.stringify(raw)) };
      }
      if (change === 'input-stream') frame = terminalEndFrame(10, 0);
      if (change === 'epoch')
        frame = { ...frame, header: { ...frame.header, incarnationEpoch: 2 } };
      if (change === 'direction')
        frame = { ...frame, header: { ...frame.header, direction: 'in' } };
      if (change === 'offset')
        frame = terminalEndFrame(11, 0, {
          kind: 'forced-close',
          observedOffset: 1,
          cause: 'stream-reset',
          atNativeMs: 20,
        });
      h.internals.onControlFrame(frame);
      expect(failures).toHaveBeenCalledWith(
        expect.objectContaining({ code: 'PROTOCOL_VIOLATION' }),
      );
      expect(ends).not.toHaveBeenCalled();
    });

    it('routes data disconnect through the real terminal end owner', async () => {
      const h = terminalHarness();
      const run = await allocated(h);
      const ends: unknown[] = [];
      await h.backend.spawnTerminal!(
        spawnInput(h, run.claim, run.allocation, {
          onProducerEnd: (_n: number, e: unknown) => ends.push(e),
        }) as never,
      );
      h.internals.onControlFrame(terminalEndFrame(11, 3));
      (
        h.backend as unknown as { failAll(reason: unknown, role: 'data'): void }
      ).failAll(
        {
          code: 'NATIVE_ERROR',
          phase: 'read',
          message: 'data lost',
          retryable: false,
        },
        'data',
      );

      expect(ends).toEqual([
        { kind: 'forced-close', observedOffset: 0, cause: 'stream-reset' },
      ]);
    });

    it('retains a transmitted input fence when its reply is malformed', async () => {
      const h = terminalHarness();
      const run = await allocated(h);
      await h.backend.spawnTerminal!(
        spawnInput(h, run.claim, run.allocation) as never,
      );
      const original = h.internals.onStatus.bind(h.internals);
      h.internals.onStatus = (payload) => {
        const message = JSON.parse(payload.toString());
        if (message.kind === 'close-ack') message.terminal.input.fence = null;
        original(Buffer.from(JSON.stringify(message)));
      };
      await expect(
        h.backend.closeStdin({
          claim: run.claim,
          stream: run.allocation.input,
          finalOffset: 0,
          drainDeadlineNativeMs: 50,
        }),
      ).rejects.toMatchObject({ code: 'PROTOCOL_VIOLATION' });
      const retained = (
        h.internals.operations.get('op') as { stdinFence: unknown }
      ).stdinFence;
      expect(retained).toEqual({ finalOffset: 0, applied: false });
    });

    it('allows the exact partially acknowledged suffix and nothing ahead of it', async () => {
      const h = terminalHarness();
      const run = await allocated(h);
      const offsets: number[] = [];
      const ends: unknown[] = [];
      await h.backend.spawnTerminal!(
        spawnInput(h, run.claim, run.allocation, {
          onOutput: async (
            _n: number,
            b: { offset: number; bytes: Uint8Array },
          ) => {
            offsets.push(b.offset);
            return {
              acceptedBytes: offsets.length === 1 ? 1 : b.bytes.length,
              error: null,
            };
          },
          onProducerEnd: (_n: number, e: unknown) => ends.push(e),
        }) as never,
      );
      h.internals.onDataFrame(dataFrame(11, 0, 'abc'));
      await turn();
      h.internals.onDataFrame(dataFrame(11, 3, 'x'));
      await turn();
      h.internals.onDataFrame(dataFrame(11, 1, 'bc'));
      await turn();
      h.internals.onControlFrame(terminalEndFrame(11, 3));
      expect(offsets).toEqual([0, 1]);
      expect(ends).toEqual([{ kind: 'eof', finalOffset: 3 }]);
    });

    it('rejects duplicate held DATA before a second callback or ACK', async () => {
      const h = terminalHarness();
      const run = await allocated(h);
      let release!: () => void;
      const gate = new Promise<void>((r) => {
        release = r;
      });
      let calls = 0;
      const failures: unknown[] = [];
      await h.backend.spawnTerminal!(
        spawnInput(h, run.claim, run.allocation, {
          onOutput: async () => {
            calls++;
            await gate;
            return { acceptedBytes: 3, error: null };
          },
          onFailure: (e: unknown) => failures.push(e),
        }) as never,
      );
      h.internals.onDataFrame(dataFrame(11, 0, 'abc'));
      h.internals.onDataFrame(dataFrame(11, 0, 'abc'));
      await turn();
      release();
      await turn();
      await turn();

      expect(calls).toBe(1);
      expect(h.sent.filter((x) => x.kind === 'output-ack')).toHaveLength(1);
    });

    it('sends whole hangup after closeStdin already applied', async () => {
      const h = terminalHarness();
      const run = await allocated(h);
      await h.backend.spawnTerminal!(
        spawnInput(h, run.claim, run.allocation) as never,
      );
      await h.backend.closeStdin({
        claim: run.claim,
        stream: run.allocation.input,
        finalOffset: 0,
        drainDeadlineNativeMs: 50,
      });
      const outcome = await h.backend.closeTerminal!({
        claim: run.claim,
        stream: run.allocation.output,
        finalOffset: 0,
        drainDeadlineNativeMs: 50,
      });

      expect(h.sent.filter((x) => x.kind === 'terminal-close')).toHaveLength(1);
      expect(outcome.closed).toBe(true);
    });

    it('rejects decreasing input counters atomically', () => {
      const l = ledger();
      const a = hostSnapshot();
      const first = hostSnapshot({
        input: {
          ...a.input,
          counters: { ...a.input.counters, accepted: 5, written: 3 },
        },
      });
      const next = hostSnapshot({
        revision: 2,
        input: {
          ...a.input,
          counters: { ...a.input.counters, accepted: 1, written: 1 },
        },
      });
      expect(l.accept(first).ok).toBe(true);
      const result = l.accept(next);

      expect(result.ok).toBe(false);
      expect(l.snapshot()).toEqual(first);
    });

    it('rejects disappearance of a retained queued input fence', () => {
      const l = ledger();
      const a = hostSnapshot();
      const first = hostSnapshot({
        input: { ...a.input, fence: { finalOffset: 10, fence: 'queued' } },
      });
      expect(l.accept(first).ok).toBe(true);
      const result = l.accept(hostSnapshot({ revision: 2 }));

      expect(result.ok).toBe(false);
    });

    it('accepts monotone close observation completion', () => {
      const l = ledger();
      const a = hostSnapshot();
      const close = {
        requestId: 'close-out',
        direction: 'out',
        requestedFinalOffset: null,
        finalOffset: null,
        drainDeadlineNativeMs: 50,
        closedDirections: [],
        error: null,
      };
      expect(l.accept(hostSnapshot({ closes: [close] })).ok).toBe(true);
      const result = l.accept(
        hostSnapshot({
          revision: 2,
          output: { ...a.output, closed: true },
          closes: [{ ...close, closedDirections: ['out'] }],
        }),
      );

      expect(result.ok).toBe(true);
    });

    it('accepts a recovery snapshot that skips an intermediate launch revision', () => {
      const l = ledger();
      expect(
        l.accept(
          hostSnapshot({
            launch: { state: 'reserved', pid: null, error: null },
            geometry: null,
            console: {
              kind: 'conpty',
              creation: 'not-started',
              closeRequested: false,
              closeReturned: false,
            },
          }),
        ).ok,
      ).toBe(true);
      const result = l.accept(hostSnapshot({ revision: 3 }));

      expect(result.ok).toBe(true);
    });

    it('validates five raw cleanup leaves before host projection hides disagreement', async () => {
      const h = terminalHarness();
      const run = await allocated(h);
      const shots: number[] = [];
      const failures: unknown[] = [];
      await h.backend.spawnTerminal!(
        spawnInput(h, run.claim, run.allocation, {
          onTerminalSnapshot: (s: { revision: number }) =>
            shots.push(s.revision),
          onFailure: (e: unknown) => failures.push(e),
        }) as never,
      );
      const snapshot: Record<string, unknown> = {
        ...h.state.snapshot,
        revision: 2,
      };
      h.internals.onStatus(
        Buffer.from(
          JSON.stringify({
            v: 1,
            epoch: 1,
            kind: 'cleanup',
            operationId: 'op',
            found: true,
            terminal: snapshot,
            cleanup: {
              ...(snapshot['cleanup'] as object),
              termination: 'requested',
              terminal: snapshot,
            },
          }),
        ),
      );

      expect(shots).toEqual([1]);
      expect(failures).toContainEqual(
        expect.objectContaining({ code: 'PROTOCOL_VIOLATION' }),
      );
    });

    it('holds data until the actual launch snapshot barrier arrives', async () => {
      const events: string[] = [];
      const h = terminalHarness({
        spawnSnapshot: (message) => {
          h.internals.onDataFrame(dataFrame(11, 0, 'abc'));
          return terminalSnapshotRaw({
            geometry: { cols: 80, rows: 24, requestId: message['requestId'] },
          });
        },
      });
      const run = await allocated(h);
      await h.backend.spawnTerminal!(
        spawnInput(h, run.claim, run.allocation, {
          onTerminalSnapshot: () => events.push('snapshot'),
          onOutput: async () => {
            events.push('data');
            return { acceptedBytes: 3, error: null };
          },
        }) as never,
      );
      await turn();
      expect(events[0]).toBe('snapshot');
    });

    it('rejects DATA after the observed output end', async () => {
      const h = terminalHarness();
      const run = await allocated(h);
      let calls = 0;
      await h.backend.spawnTerminal!(
        spawnInput(h, run.claim, run.allocation, {
          onOutput: async () => {
            calls++;
            return { acceptedBytes: 1, error: null };
          },
        }) as never,
      );
      h.internals.onControlFrame(terminalEndFrame(11, 0));
      h.internals.onDataFrame(dataFrame(11, 0, 'x'));
      await turn();
      expect(calls).toBe(0);
    });

    it('keeps one end across EOF, snapshot recovery and host retirement', async () => {
      const h = terminalHarness();
      const run = await allocated(h);
      const ends: unknown[] = [];
      await h.backend.spawnTerminal!(
        spawnInput(h, run.claim, run.allocation, {
          onProducerEnd: (_n: number, e: unknown) => ends.push(e),
        }) as never,
      );
      h.internals.onControlFrame(terminalEndFrame(11, 0));
      const snapshot = {
        ...h.state.snapshot,
        revision: 2,
        output: {
          readOffset: 0,
          acknowledgedOffset: 0,
          end: { kind: 'eof', finalOffset: 0 },
          closed: true,
          discarded: null,
        },
      };
      h.internals.onStatus(
        Buffer.from(
          JSON.stringify({
            v: 1,
            epoch: 1,
            kind: 'terminal-state',
            operationId: 'op',
            reservationId: 7,
            terminal: snapshot,
          }),
        ),
      );
      await (
        h.backend as unknown as {
          settleOutput(channel: unknown): Promise<void>;
        }
      ).settleOutput(h.internals.operations.get('op'));
      expect(ends).toHaveLength(1);
    });
  });
});
