/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

import { describe, expect, it, vi } from 'vitest';
import { spawn, type ChildProcess } from 'node:child_process';

import {
  NativeProcessBackend,
  type NativeTimingSink,
} from './native-process-backend.js';
import type {
  OwnershipBootstrap,
  OwnershipSnapshot,
} from './native-ownership.js';
import type { LaunchClaim } from './process-contract.js';
import type { Owner } from './types.js';

const owner: Owner = {
  hostId: 'host',
  brokerInstance: 'broker',
  sessionId: 'session',
  generation: 3,
};

const INCARNATION = 'worker-i49';
const EPOCH = 1;

const provedSnapshot = (): OwnershipSnapshot => ({
  token: 'token-i49',
  version: 1,
  state: 'closed',
  revoked: false,
  closing: false,
  transition: 'closed',
  owner,
  workerIncarnation: INCARNATION,
  incarnationEpoch: EPOCH,
  workerPid: 10,
  outerJobActiveProcesses: 0,
  operationChildPid: null,
  contained: true,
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

/**
 * A scripted worker: it connects to both named pipes and writes one HELLO frame
 * on each. The payloads are supplied by the test, so a version can be omitted or
 * made malformed, and the data hello carries no version at all.
 */
const SCRIPTED_WORKER = `
const net = require('node:net');
const [control, data, epoch, controlText, dataText, extrasJson] =
  process.argv.slice(1);
const frame = (text, type = 8) => {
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
const extras = JSON.parse(extrasJson || '[]');
for (const [name, text] of [[control, controlText], [data, dataText]]) {
  const socket = net.connect(name);
  socket.on('error', () => undefined);
  socket.on('connect', () => {
    socket.write(frame(text));
    if (name === control) {
      for (const extra of extras) {
        socket.write(frame(JSON.stringify(extra.body), extra.type));
      }
    }
  });
}
`;

interface ScriptedRun {
  readonly closed: string[];
  readonly backend: NativeProcessBackend;
  readonly claim: LaunchClaim;
  readonly attempt: Promise<void>;
  readonly child: () => ChildProcess | null;
}

const scriptedHello = (
  controlHello: Record<string, unknown>,
  options: {
    readonly frames?: readonly ScriptedFrame[];
    readonly diagnostics?: NativeTimingSink;
  } = {},
): ScriptedRun => {
  const closed: string[] = [];
  let args: readonly string[] = [];
  let child: ChildProcess | null = null;
  const bootstrap = {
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
      worker: {
        file: 'node-repl-io-worker.exe',
        sha256: 'b'.repeat(64),
        kind: 'native-worker',
      },
      runtime: { msvc: 'dynamic' },
    },
    workerPath: 'scripted-worker',
    claim: (input: { args: readonly string[] }) => {
      args = input.args;
      return { ok: true, token: 'token-i49' };
    },
    start: () => {
      const value = (flag: string): string =>
        args[args.indexOf(flag) + 1] ?? '';
      const hello = JSON.stringify({
        nonce: value('--ipc-nonce'),
        workerIncarnation: INCARNATION,
        incarnationEpoch: EPOCH,
        ...controlHello,
      });
      const dataHello = JSON.stringify({
        nonce: value('--ipc-nonce'),
        workerIncarnation: INCARNATION,
        incarnationEpoch: EPOCH,
      });
      child = spawn(
        process.execPath,
        [
          '-e',
          SCRIPTED_WORKER,
          value('--ipc-control'),
          value('--ipc-data'),
          String(EPOCH),
          hello,
          dataHello,
          JSON.stringify(options.frames ?? []),
        ],
        { stdio: 'ignore' },
      );
      return { ok: true };
    },
    revoke: () => null,
    snapshot: () => null,
    close: (token: string) => {
      closed.push(token);
      return Promise.resolve(provedSnapshot());
    },
    subscribe: () => () => undefined,
    stats: () => ({
      activeEntries: 0,
      pendingLaunches: 0,
      nativeUsers: 0,
      intake: true,
    }),
    monotonicMillis: () => Date.now(),
  } as unknown as OwnershipBootstrap;
  const backend = new NativeProcessBackend({
    owner,
    bootstrap,
    ...(options.diagnostics === undefined
      ? {}
      : { diagnostics: options.diagnostics }),
  });
  const claim = backend.claim(
    owner,
    'hello-1',
    'req-hello-1',
    new AbortController().signal,
  );
  expect(claim.operationId).toBe('hello-1');
  const attempt = (
    backend as unknown as { startWorker(): Promise<void> }
  ).startWorker();
  return { closed, backend, claim, attempt, child: () => child };
};

const identity = {
  hostId: owner.hostId,
  brokerInstance: owner.brokerInstance,
  sessionId: owner.sessionId,
  generation: owner.generation,
};

describe('I49 control hello protocol version', () => {
  it('refuses major 2 with CONTRACT_VERSION_UNSUPPORTED and closes the claimed worker', async () => {
    const run = scriptedHello({ ...identity, protocolVersion: '2.0' });
    await expect(run.attempt).rejects.toMatchObject({
      code: 'CONTRACT_VERSION_UNSUPPORTED',
      phase: 'launch',
      retryable: false,
    });
    expect(run.closed).toEqual(['token-i49']);
    const internals = run.backend as unknown as {
      workerToken: string | null;
      control: unknown;
      data: unknown;
    };
    expect(internals.workerToken).toBeNull();
    expect(internals.control).toBeNull();
    expect(internals.data).toBeNull();
    run.child()?.kill();
  });

  it('accepts a newer minor version on both connections', async () => {
    const run = scriptedHello({ ...identity, protocolVersion: '1.7' });
    await run.attempt;
    const internals = run.backend as unknown as {
      workerToken: string | null;
      workerIncarnation: string | null;
      epoch: number;
    };
    expect(internals.workerIncarnation).toBe(INCARNATION);
    expect(internals.epoch).toBe(EPOCH);
    expect(internals.workerToken).toBe('token-i49');
    const released = await run.backend.release(run.claim);
    expect(released).toMatchObject({ complete: true, certainty: 'proved' });
    expect(run.closed).toEqual(['token-i49']);
    expect(internals.workerToken).toBeNull();
    run.child()?.kill();
  });

  it('refuses a malformed version with PROTOCOL_VIOLATION and closes the claimed worker', async () => {
    const run = scriptedHello({ ...identity, protocolVersion: '1garbage' });
    await expect(run.attempt).rejects.toMatchObject({
      code: 'PROTOCOL_VIOLATION',
      phase: 'launch',
    });
    expect(run.closed).toEqual(['token-i49']);
    run.child()?.kill();
  });

  it('refuses a missing version with PROTOCOL_VIOLATION and closes the claimed worker', async () => {
    const run = scriptedHello({ ...identity });
    await expect(run.attempt).rejects.toMatchObject({
      code: 'PROTOCOL_VIOLATION',
      phase: 'launch',
    });
    expect(run.closed).toEqual(['token-i49']);
    run.child()?.kill();
  });

  it('refuses a build that is not the provisioned artifact', async () => {
    const run = scriptedHello({
      ...identity,
      protocolVersion: '1.0',
      platform: { os: 'windows', arch: 'x64', osBuild: '' },
      build: { version: '0.25.0', targetTriple: 'x86_64-pc-windows-msvc' },
    });
    await expect(run.attempt).rejects.toMatchObject({
      code: 'BACKEND_VERSION_MISMATCH',
      phase: 'launch',
      retryable: false,
      message: expect.stringContaining('0.25.0'),
    });
    expect(run.closed).toEqual(['token-i49']);
    const internals = run.backend as unknown as {
      workerToken: string | null;
      control: unknown;
      operations: Map<string, unknown>;
    };
    // The worker is refused before anything is spawned on it.
    expect(internals.workerToken).toBeNull();
    expect(internals.control).toBeNull();
    expect(internals.operations.size).toBe(0);
    run.child()?.kill();
  });

  it('refuses a build for another target triple', async () => {
    const run = scriptedHello({
      ...identity,
      protocolVersion: '1.0',
      platform: { os: 'windows', arch: 'x64', osBuild: '' },
      build: { version: '0.26.0', targetTriple: 'x86_64-unknown-linux-gnu' },
    });
    await expect(run.attempt).rejects.toMatchObject({
      code: 'BACKEND_VERSION_MISMATCH',
      message: expect.stringContaining('x86_64-unknown-linux-gnu'),
    });
    expect(run.closed).toEqual(['token-i49']);
    run.child()?.kill();
  });

  it('refuses a platform that names another host', async () => {
    const run = scriptedHello({
      ...identity,
      protocolVersion: '1.0',
      platform: { os: 'linux', arch: 'x64', osBuild: '' },
      build: { version: '0.26.0', targetTriple: 'x86_64-pc-windows-msvc' },
    });
    await expect(run.attempt).rejects.toMatchObject({
      code: 'BACKEND_VERSION_MISMATCH',
      message: expect.stringContaining('linux/x64'),
    });
    expect(run.closed).toEqual(['token-i49']);
    run.child()?.kill();
  });

  it('refuses a malformed limits block with PROTOCOL_VIOLATION', async () => {
    const run = scriptedHello({
      ...identity,
      protocolVersion: '1.0',
      limits: { bytes: { dataFrameMax: -1 } },
    });
    await expect(run.attempt).rejects.toMatchObject({
      code: 'PROTOCOL_VIOLATION',
      phase: 'launch',
      message: expect.stringContaining('limits'),
    });
    expect(run.closed).toEqual(['token-i49']);
    run.child()?.kill();
  });

  it('refuses a capability flag that is not a boolean', async () => {
    const run = scriptedHello({
      ...identity,
      protocolVersion: '1.0',
      capabilities: { terminal: 'yes' },
    });
    // Not a declaration at all, so it is a malformed hello, never a version
    // refusal: a declared-true capability cannot refuse under accepted behavior.
    await expect(run.attempt).rejects.toMatchObject({
      code: 'PROTOCOL_VIOLATION',
      phase: 'launch',
      message: expect.stringContaining('terminal'),
    });
    expect(run.closed).toEqual(['token-i49']);
    run.child()?.kill();
  });

  it('refuses a one-way flag that is not a boolean', async () => {
    const run = scriptedHello({
      ...identity,
      protocolVersion: '1.0',
      capabilities: { oneWayPipes: 'yes' },
    });
    await expect(run.attempt).rejects.toMatchObject({
      code: 'PROTOCOL_VIOLATION',
      phase: 'launch',
      message: expect.stringContaining('oneWayPipes'),
    });
    expect(run.closed).toEqual(['token-i49']);
    run.child()?.kill();
  });

  it('accepts a newer minor and keeps every fact the worker declared', async () => {
    const run = scriptedHello({
      ...identity,
      protocolVersion: '1.7',
      platform: { os: 'windows', arch: 'x64', osBuild: '10.0.26100' },
      capabilities: { terminal: true, pipelines: true, userPipes: true },
      limits: {
        bytes: { dataFrameMax: 1024, dataChunk: 2048, queuedPerStream: 4096 },
      },
      cleanup: { scope: 'job', certainty: 'supported' },
      build: {
        version: '0.26.0',
        commit: null,
        targetTriple: 'x86_64-pc-windows-msvc',
      },
    });
    await run.attempt;
    const internals = run.backend as unknown as {
      workerLimits: Record<string, unknown> | null;
      workerCleanupCertainty: string | null;
    };
    expect(internals.workerLimits).toEqual({
      bytes: { dataFrameMax: 1024, dataChunk: 2048, queuedPerStream: 4096 },
    });
    expect(internals.workerCleanupCertainty).toBe('supported');
    // The certainty rides the same observation row as the scope it qualifies.
    expect(run.backend.diagnosticNativeOwner()).toMatchObject({
      available: true,
      value: { cleanupScope: 'job', cleanupCertainty: 'supported' },
    });
    const released = await run.backend.release(run.claim);
    expect(released).toMatchObject({ complete: true, certainty: 'proved' });
    expect(run.closed).toEqual(['token-i49']);
    run.child()?.kill();
  });
});

interface RecordedTiming {
  readonly stage: string;
  readonly durationMs: number;
  readonly owner: { readonly sessionId: string; readonly generation: number };
}

const recordingSink = (): {
  readonly samples: RecordedTiming[];
  readonly sink: NativeTimingSink;
} => {
  const samples: RecordedTiming[] = [];
  return {
    samples,
    sink: {
      timing(stage, durationMs, sampleOwner) {
        samples.push({ stage, durationMs, owner: sampleOwner });
      },
    },
  };
};

interface ScriptedFrame {
  readonly type: number;
  readonly body: Record<string, unknown>;
}

const statusFrame = (body: Record<string, unknown>): ScriptedFrame => ({
  type: 15,
  body,
});

describe('I45 native stage timing', () => {
  it('records the two measured intervals with the owning session', async () => {
    const { samples, sink } = recordingSink();
    const run = scriptedHello(
      { ...identity, protocolVersion: '1.0' },
      {
        diagnostics: sink,
        frames: [
          statusFrame({
            kind: 'spawn-ack',
            nativeTiming: {
              dispatch: {
                receivedAtNativeMs: 100,
                spawnReturnedAtNativeMs: 142,
                outcome: 'success',
              },
            },
          }),
          statusFrame({
            kind: 'native-first-byte',
            spawnReturnedAtNativeMs: 142,
            openedAtNativeMs: 150,
            firstByteAtNativeMs: 190,
          }),
        ],
      },
    );
    await run.attempt;
    await vi.waitFor(() => expect(samples).toHaveLength(2));
    expect(samples).toEqual([
      {
        stage: 'native-dispatch',
        durationMs: 42,
        owner: { sessionId: owner.sessionId, generation: owner.generation },
      },
      {
        stage: 'first-byte',
        durationMs: 48,
        owner: { sessionId: owner.sessionId, generation: owner.generation },
      },
    ]);
    run.child()?.kill();
  });

  it('records nothing when the worker did not observe a stage', async () => {
    const { samples, sink } = recordingSink();
    const run = scriptedHello(
      { ...identity, protocolVersion: '1.0' },
      {
        diagnostics: sink,
        frames: [statusFrame({ kind: 'spawn-ack', accepted: true })],
      },
    );
    await run.attempt;
    // A bounded settle window: absence is asserted after the status frames the
    // worker already wrote have had several turns to be parsed.
    await new Promise((resolve) => setTimeout(resolve, 100));
    expect(samples).toEqual([]);
    run.child()?.kill();
  });

  it('drops an unordered interval instead of clamping it to zero', async () => {
    const { samples, sink } = recordingSink();
    const run = scriptedHello(
      { ...identity, protocolVersion: '1.0' },
      {
        diagnostics: sink,
        frames: [
          statusFrame({
            kind: 'spawn-ack',
            nativeTiming: {
              dispatch: {
                receivedAtNativeMs: 200,
                spawnReturnedAtNativeMs: 150,
                outcome: 'success',
              },
            },
          }),
          statusFrame({
            kind: 'native-first-byte',
            spawnReturnedAtNativeMs: 300,
            firstByteAtNativeMs: 250,
          }),
        ],
      },
    );
    await run.attempt;
    await new Promise((resolve) => setTimeout(resolve, 100));
    expect(samples).toEqual([]);
    run.child()?.kill();
  });

  it('records no dispatch sample for a failed creation attempt', async () => {
    const { samples, sink } = recordingSink();
    const run = scriptedHello(
      { ...identity, protocolVersion: '1.0' },
      {
        diagnostics: sink,
        frames: [
          statusFrame({
            kind: 'spawn-ack',
            nativeTiming: {
              dispatch: {
                receivedAtNativeMs: 100,
                spawnReturnedAtNativeMs: 104,
                outcome: 'failure',
              },
            },
          }),
        ],
      },
    );
    await run.attempt;
    await new Promise((resolve) => setTimeout(resolve, 100));
    expect(samples).toEqual([]);
    run.child()?.kill();
  });
  it('keeps an observed zero-tick interval as a real sample', async () => {
    const { samples, sink } = recordingSink();
    const run = scriptedHello(
      { ...identity, protocolVersion: '1.0' },
      {
        diagnostics: sink,
        frames: [
          statusFrame({
            kind: 'spawn-ack',
            nativeTiming: {
              dispatch: {
                receivedAtNativeMs: 100,
                spawnReturnedAtNativeMs: 100,
                outcome: 'success',
              },
            },
          }),
        ],
      },
    );
    await run.attempt;
    await vi.waitFor(() => expect(samples).toHaveLength(1));
    expect(samples).toEqual([
      {
        stage: 'native-dispatch',
        durationMs: 0,
        owner: { sessionId: owner.sessionId, generation: owner.generation },
      },
    ]);
    run.child()?.kill();
  });
});
