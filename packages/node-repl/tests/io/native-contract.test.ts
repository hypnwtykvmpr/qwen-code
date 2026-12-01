/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

import { readFileSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterEach, describe, expect, it } from 'vitest';
import {
  cellJson,
  inventory,
  startCapBroker,
  type CapBroker,
} from './fixtures/cap/harness.js';

import {
  NativeProcessBackend,
  mapCleanupFacts,
} from '../../src/io/native-process-backend.js';
import { NativePipeTransport } from '../../src/io/native-pipe-transport.js';
import type { NativePipePort } from '../../src/io/native-pipe-port.js';
import type { CleanupFacts } from '../../src/io/process-contract.js';
import { createDefaultLimits } from '../../src/io/limits.js';
import type { OwnershipBootstrap } from '../../src/io/native-ownership.js';
import type { Owner } from '../../src/io/types.js';

const here = path.dirname(fileURLToPath(import.meta.url));
const frames = JSON.parse(
  readFileSync(path.resolve(here, 'fixtures/unix-worker-frames.json'), 'utf8'),
) as Record<string, Record<string, unknown>>;

const owner: Owner = {
  hostId: 'h',
  brokerInstance: 'b',
  sessionId: 's',
  generation: 4,
};

const identity = {
  hostId: owner.hostId,
  brokerInstance: owner.brokerInstance,
  sessionId: owner.sessionId,
  generation: owner.generation,
  incarnationEpoch: 9,
};

function bootstrap(
  worker: Record<string, unknown> = {},
  targetTriple = 'x86_64-unknown-linux-gnu',
  target = 'linux',
): OwnershipBootstrap {
  return {
    kind: 'native',
    build: {
      version: '0.26.0',
      target,
      arch: 'x64',
      targetTriple,
      nodeApiFloor: 8,
    },
    manifest: {
      target,
      arch: 'x64',
      nodeApiFloor: 8,
      buildVersion: '0.26.0',
      protocolVersion: '1.0',
      addon: { file: 'ownership.node', sha256: 'a'.repeat(64) },
      worker: {
        file: 'node-repl-io-worker',
        sha256: 'b'.repeat(64),
        kind: 'native-worker',
        ...worker,
      },
      runtime: { libc: 'gnu' },
    },
    workerPath: 'node-repl-io-worker',
  } as unknown as OwnershipBootstrap;
}

interface HelloHost {
  validateHello(hello: Record<string, unknown>): void;
  spawnLimits(limits: ReturnType<typeof createDefaultLimits>): {
    dataFrameMax: number;
    chunkBytes: number;
    queuedBytesPerStream: number;
  };
}

function helloHost(
  worker: Record<string, unknown> = {},
  targetTriple = 'x86_64-unknown-linux-gnu',
  target = 'linux',
) {
  const bundle = bootstrap(worker, targetTriple, target);
  const backend = new NativeProcessBackend({ owner, bootstrap: bundle });
  const internals = backend as unknown as HelloHost & {
    bootstrap: unknown;
    workerDeclared: {
      terminal: boolean | null;
      pipelines: boolean | null;
      userPipes: boolean | null;
    } | null;
    workerToken: string | null;
  };
  // A launch resolves the bundle lazily; the pure handshake needs it present.
  internals.bootstrap = bundle;
  return { backend, internals };
}

const linuxHello = (overrides: Record<string, unknown> = {}) => ({
  ...identity,
  protocolVersion: '1.0',
  platform: { os: 'linux', arch: 'x64', osBuild: '' },
  capabilities: { terminal: true, pipelines: true, userPipes: true },
  limits: {},
  cleanup: { scope: 'process-group', certainty: 'supported' },
  build: { version: '0.26.0', targetTriple: 'x86_64-unknown-linux-gnu' },
  ...overrides,
});

describe('worker handshake contract', () => {
  it('accepts the golden Unix hello frame', () => {
    // The fixture is the worker's own output, so its shape is the contract.
    // The renderer substitutes a stable triple, so the bundle must name it too.
    const { internals } = helloHost(
      { terminalProtocol: 1, nativePipes: true, pipeline: true },
      '<target-triple>',
    );
    expect(() => internals.validateHello(frames['hello']!)).not.toThrow();
  });

  it('refuses another major with CONTRACT_VERSION_UNSUPPORTED', () => {
    const { internals } = helloHost();
    expect(() =>
      internals.validateHello(linuxHello({ protocolVersion: '2.0' })),
    ).toThrow(
      expect.objectContaining({
        code: 'CONTRACT_VERSION_UNSUPPORTED',
        phase: 'launch',
        retryable: false,
      }),
    );
  });

  it('accepts a newer minor the broker gates no feature on', () => {
    const { internals } = helloHost();
    expect(() =>
      internals.validateHello(linuxHello({ protocolVersion: '1.7' })),
    ).not.toThrow();
  });

  it('refuses a build version that is not the provisioned one', () => {
    const { internals } = helloHost();
    expect(() =>
      internals.validateHello(
        linuxHello({
          build: {
            version: '0.25.0',
            targetTriple: 'x86_64-unknown-linux-gnu',
          },
        }),
      ),
    ).toThrow(
      expect.objectContaining({
        code: 'BACKEND_VERSION_MISMATCH',
        message: expect.stringContaining('0.25.0'),
      }),
    );
  });

  it('refuses a target triple that is not the provisioned one', () => {
    const { internals } = helloHost();
    expect(() =>
      internals.validateHello(
        linuxHello({
          build: { version: '0.26.0', targetTriple: 'aarch64-apple-darwin' },
        }),
      ),
    ).toThrow(
      expect.objectContaining({
        code: 'BACKEND_VERSION_MISMATCH',
        message: expect.stringContaining('aarch64-apple-darwin'),
      }),
    );
  });

  it('refuses a platform that is not the provisioned host', () => {
    const { internals } = helloHost();
    for (const platform of [
      { os: 'windows', arch: 'x64', osBuild: '' },
      { os: 'linux', arch: 'arm64', osBuild: '' },
    ]) {
      expect(() => internals.validateHello(linuxHello({ platform }))).toThrow(
        expect.objectContaining({ code: 'BACKEND_VERSION_MISMATCH' }),
      );
    }
  });

  it('refuses a capability flag that is not a boolean', () => {
    const { internals } = helloHost();
    // A malformed declaration is wrapped as PROTOCOL_VIOLATION by the socket
    // layer; here the shape refusal is the plain error it starts as.
    expect(() =>
      internals.validateHello(
        linuxHello({ capabilities: { pipelines: 'yes' } }),
      ),
    ).toThrow(
      expect.objectContaining({
        message: expect.stringContaining('pipelines'),
      }),
    );
  });

  it('keeps an explicit false as a narrowing, never a refusal', () => {
    const { backend, internals } = helloHost({
      terminalProtocol: 1,
      pipeline: true,
    });
    expect(() =>
      internals.validateHello(
        linuxHello({ capabilities: { terminal: false, pipelines: false } }),
      ),
    ).not.toThrow();
    expect(internals.workerDeclared).toEqual({
      terminal: false,
      pipelines: false,
      userPipes: null,
      oneWayPipes: null,
    });
    const capabilities = backend.capabilities();
    expect(capabilities.terminalProtocol).toBeUndefined();
    expect(capabilities.pipeline).toBe(false);
  });

  it('sees userPipes=true in the corrected Windows worker hello', () => {
    // F11: the Windows worker serves user pipes through pipe_service, but its
    // hello announced the meaningless key `pipes` â€” invisible to this parser.
    // The corrected hello declares userPipes explicitly true, and the broker
    // must see exactly that; a transport wired the way the backend wires it
    // then reports listen and connect enabled.
    const windowsHello = linuxHello({
      platform: { os: 'windows', arch: 'x64', osBuild: '' },
      capabilities: {
        byteSpawn: true,
        ownership: 'job',
        deadlineEnforcedNatively: true,
        userPipes: true,
        oneWayPipes: true,
        pipelineStageDeadlines: 1,
        pipelineConsumerRelay: 1,
      },
      cleanup: { scope: 'job', certainty: 'supported' },
      build: { version: '0.26.0', targetTriple: 'x86_64-pc-windows-msvc' },
    });
    const { internals } = helloHost(
      { nativePipes: true, pipeline: true },
      'x86_64-pc-windows-msvc',
      'win32',
    );
    expect(() => internals.validateHello(windowsHello)).not.toThrow();
    expect(internals.workerDeclared).toEqual({
      terminal: null,
      pipelines: null,
      userPipes: true,
      oneWayPipes: true,
    });
    const stubPort: NativePipePort = {
      owner: {
        hostId: 'h',
        brokerInstance: 'b',
        sessionId: 's',
        generation: 1,
      },
      now: () => 0,
      start: async () => {},
      incarnation: () => null,
      request: async () => ({}),
      sendControl: () => {},
      sendData: () => {},
      numberInUse: () => false,
      retireWhenSoleOwner: async (): Promise<CleanupFacts> => {
        throw new Error('unused in this test');
      },
    };
    const transport = new NativePipeTransport(stubPort, {
      enabled: true,
      workerDenied: () => internals.workerDeclared?.userPipes === false,
    });
    expect(transport.capabilities()).toMatchObject({
      listen: true,
      connect: true,
    });
  });

  it('keeps the manifest when the worker declares no capability block', () => {
    // The shipped Windows worker sends `capabilities: {}`; an empty block is
    // not a denial and must keep every provisioned capability.
    const { backend, internals } = helloHost({
      terminalProtocol: 1,
      pipeline: true,
    });
    expect(() =>
      internals.validateHello(linuxHello({ capabilities: {} })),
    ).not.toThrow();
    expect(internals.workerDeclared).toEqual({
      terminal: null,
      pipelines: null,
      userPipes: null,
      oneWayPipes: null,
    });
    expect(backend.capabilities().terminalProtocol).toBe(1);
    expect(backend.capabilities().pipeline).toBe(true);
  });

  it('refuses malformed platform, build, limit and cleanup blocks', () => {
    const { internals } = helloHost();
    for (const hello of [
      linuxHello({ platform: { os: 'solaris', arch: 'x64', osBuild: '' } }),
      linuxHello({ platform: { os: 'linux', arch: 'x64' } }),
      linuxHello({ build: { targetTriple: 'x86_64-unknown-linux-gnu' } }),
      linuxHello({ build: { version: '0.26.0', targetTriple: 4 } }),
      linuxHello({ limits: { bytes: { dataFrameMax: -1 } } }),
      linuxHello({ limits: { bytes: { dataFrameMax: 1.5 } } }),
      linuxHello({ limits: { bytes: { dataFrameMax: 'large' } } }),
      linuxHello({ cleanup: { scope: 'job', certainty: 'certain' } }),
    ]) {
      expect(() => internals.validateHello(hello)).toThrow(
        expect.objectContaining({
          message: expect.stringContaining('worker hello'),
        }),
      );
    }
  });

  it('bounds the effective spawn limits by the worker declaration', () => {
    const { internals } = helloHost();
    internals.validateHello(
      linuxHello({
        limits: {
          bytes: { dataFrameMax: 1024, dataChunk: 2048, queuedPerStream: 4096 },
        },
      }),
    );
    const limits = createDefaultLimits();
    expect(internals.spawnLimits(limits)).toEqual({
      dataFrameMax: 1024,
      chunkBytes: 2048,
      queuedBytesPerStream: 4096,
      control: {
        queueMaxBytes: limits.control.queueMaxBytes,
        priorityReserveBytes: limits.control.priorityReserveBytes,
      },
    });
    // A worker that declares nothing keeps the broker's own bounds.
    const plain = helloHost();
    plain.internals.validateHello(linuxHello());
    expect(plain.internals.spawnLimits(limits)).toEqual({
      dataFrameMax: limits.bytes.dataFrameMax,
      chunkBytes: limits.bytes.dataChunk,
      queuedBytesPerStream: limits.bytes.queuedPerStream,
      control: {
        queueMaxBytes: limits.control.queueMaxBytes,
        priorityReserveBytes: limits.control.priorityReserveBytes,
      },
    });
  });

  it('keeps the cleanup certainty beside the scope it qualifies', () => {
    const { backend, internals } = helloHost();
    internals.validateHello(
      linuxHello({
        cleanup: { scope: 'process-group', certainty: 'uncertain' },
      }),
    );
    internals.workerToken = 'owned';
    expect(backend.diagnosticNativeOwner()).toMatchObject({
      available: true,
      value: {
        state: 'owned',
        cleanupScope: 'process-group',
        cleanupCertainty: 'uncertain',
      },
    });
    // Before any hello, the row reports both leaves as absent, not guessed.
    const fresh = helloHost();
    expect(fresh.backend.diagnosticNativeOwner()).toMatchObject({
      available: true,
      value: { cleanupScope: null, cleanupCertainty: null },
    });
  });

  it('keeps the terminal record descendant census through cleanup mapping', () => {
    // The census rides the record beside cleanup, so an ack that proves
    // nothing must still carry it instead of dropping it.
    const uncertain = mapCleanupFacts(
      { certainty: 'uncertain' },
      'op.descendants',
      'process-group',
      { ownedLive: 0, ownedReaped: 0, zombies: 0, detachedUncertain: 2 },
    );
    expect(uncertain.descendants).toEqual({ detachedUncertain: 2 });
    // A census the worker could not complete is null, never zero.
    expect(
      mapCleanupFacts({}, 'op.descendants', 'process-group', {
        detachedUncertain: null,
      }).descendants,
    ).toEqual({ detachedUncertain: null });
    // A record that carries no census leaves the field absent.
    expect(
      mapCleanupFacts({}, 'op.descendants', 'process-group').descendants,
    ).toBeUndefined();
  });

  it('carries the census a cleanup answer reports into the channel facts', () => {
    const { backend } = helloHost();
    const channel = {
      operationId: 'op.cleanup-census',
      terminalMode: null,
      pipeline: null,
      referenceBytes: null,
      cleanup: {} as Record<string, unknown>,
    };
    // The byte branch applies cleanup answers from the query, release and
    // unsolicited paths alike, so a fresh census must survive this one too.
    const failure = (
      backend as unknown as {
        consumeCleanupResponse(
          channel: unknown,
          message: Record<string, unknown>,
        ): unknown;
      }
    ).consumeCleanupResponse(channel as never, {
      cleanup: { certainty: 'pending' },
      descendants: {
        ownedLive: 1,
        ownedReaped: 0,
        zombies: 0,
        detachedUncertain: 1,
      },
    });
    expect(failure).toBeNull();
    expect(channel.cleanup['descendants']).toEqual({ detachedUncertain: 1 });
  });

  it('accepts a commit string or null and refuses any other commit type', () => {
    const { internals } = helloHost();
    for (const commit of ['abc1234', null]) {
      expect(() =>
        internals.validateHello(
          linuxHello({
            build: {
              version: '0.26.0',
              commit,
              targetTriple: 'x86_64-unknown-linux-gnu',
            },
          }),
        ),
      ).not.toThrow();
    }
    expect(() =>
      internals.validateHello(
        linuxHello({
          build: {
            version: '0.26.0',
            commit: 4,
            targetTriple: 'x86_64-unknown-linux-gnu',
          },
        }),
      ),
    ).toThrow(
      expect.objectContaining({
        message: expect.stringContaining('worker hello build'),
      }),
    );
  });
});

const capBrokers: CapBroker[] = [];
afterEach(async () => {
  for (const broker of capBrokers.splice(0)) await broker.close();
});

/**
 * A retained file source captures asynchronously: the open descriptor reports
 * `retainedRange: {0,0}` until the pump's first append lands, and a read of an
 * empty live retained end is a legal no-progress page. Wait for the retained
 * prefix before asserting its bytes, so the case tests replay rather than a
 * race with the first append.
 */
async function waitForRetained(
  broker: CapBroker,
  endpointId: string,
  minimum: number,
): Promise<void> {
  const deadline = Date.now() + 10_000;
  while (Date.now() < deadline) {
    const listed = await inventory(broker);
    const entry = listed.endpoints.find(
      (candidate) => candidate.endpointId === endpointId,
    );
    if ((entry?.retainedRange?.end ?? 0) >= minimum) return;
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  throw new Error(`the retained range never reached ${minimum} bytes`);
}

/**
 * The advertised range is published by the endpoint registry, and the page it
 * serves is the same no-progress page the helper above excuses, so an empty
 * first page after the range is visible is legal. Wait for a page that carries
 * the bytes under the same bound, then assert its exact content: the case tests
 * replay, not a race with publication.
 */
async function readRetainedPage(
  broker: CapBroker,
  selector: { endpointId: string; streamNumber: number; direction: 'out' },
  minimum: number,
): Promise<{ data: string; cursor: number }> {
  const deadline = Date.now() + 10_000;
  let page = { data: '', cursor: 0 };
  do {
    page = await broker.ok<{ data: string; cursor: number }>('io_read', {
      session: await broker.session(),
      selector,
      cursor: 0,
      maxBytes: 64,
      decoder: 'utf-8',
    });
    if (Buffer.byteLength(page.data) >= minimum) return page;
    await new Promise((resolve) => setTimeout(resolve, 25));
  } while (Date.now() < deadline);
  return page;
}

describe('CAP-07.1 live versus retained consumer mode', () => {
  it('refuses a retained read of a live source and implies no capture', async () => {
    const broker = await startCapBroker();
    capBrokers.push(broker);
    const session = await broker.session();
    const file = path.join(broker.root, 'live.txt');
    writeFileSync(file, 'live-bytes');
    const source = await cellJson<{
      endpointId: string;
      streamNumber: number;
      consumerMode: string;
      captured: boolean;
    }>(
      broker,
      `const source = await nodeRepl.io.file.source({
  requestId: nodeRepl.io.newRequestId(),
  path: ${JSON.stringify(file)},
  consumerMode: 'live',
});
nodeRepl.write('RESULT ' + JSON.stringify({
  endpointId: source.endpoint.endpointId,
  streamNumber: source.endpoint.streams[0].streamNumber,
  consumerMode: source.endpoint.consumerMode,
  captured: source.endpoint.capture !== null,
}));`,
    );
    expect(source.consumerMode).toBe('live');
    expect(source.captured).toBe(false);
    const refused = await broker.refused('io_read', {
      session,
      selector: {
        endpointId: source.endpointId,
        streamNumber: source.streamNumber,
        direction: 'out',
      },
      maxBytes: 64,
      decoder: 'utf-8',
    });
    expect(refused.code).toBe('OUTPUT_NOT_RETAINED');
    expect(refused['capability']).toBe('io.file.source');
  }, 60_000);

  it('replays a retained source from byte zero and shares the cursor', async () => {
    const broker = await startCapBroker();
    capBrokers.push(broker);
    const session = await broker.session();
    const file = path.join(broker.root, 'retained.txt');
    writeFileSync(file, 'retained-bytes');
    const source = await cellJson<{
      endpointId: string;
      streamNumber: number;
      consumerMode: string;
      start: number;
      end: number;
      originKind: string | null;
      operationId: unknown;
      receipt: string | null;
    }>(
      broker,
      `const source = await nodeRepl.io.file.source({
  requestId: nodeRepl.io.newRequestId(),
  path: ${JSON.stringify(file)},
  consumerMode: 'retained',
});
globalThis.__capRetained = source;
nodeRepl.write('RESULT ' + JSON.stringify({
  endpointId: source.endpoint.endpointId,
  streamNumber: source.endpoint.streams[0].streamNumber,
  consumerMode: source.endpoint.consumerMode,
  start: source.endpoint.retainedRange?.start ?? -1,
  end: source.endpoint.retainedRange?.end ?? -1,
  originKind: source.endpoint.capture?.origin?.kind ?? null,
  operationId: source.endpoint.capture?.origin?.operationId ?? null,
  receipt: source.endpoint.capture?.receiptId ?? null,
}));`,
    );
    expect(source.consumerMode).toBe('retained');
    expect(source.start).toBe(0);
    await waitForRetained(broker, source.endpointId, 14);

    const selector = {
      endpointId: source.endpointId,
      streamNumber: source.streamNumber,
      direction: 'out' as const,
    };
    const first = await readRetainedPage(broker, selector, 14);
    expect(first.data).toBe('retained-bytes');
    expect(first.cursor).toBe(Buffer.byteLength('retained-bytes'));
    // Replaying the same cursor returns the same bytes: reads share a cursor.
    const replay = await broker.ok<{ data: string; cursor: number }>(
      'io_read',
      { session, selector, cursor: 0, maxBytes: 64, decoder: 'utf-8' },
    );
    expect(replay).toEqual(first);

    // The open descriptor reports the fixed mode and the retained range; a
    // capture receipt only exists once capture is finalized on closure.
    const listed = await inventory(broker);
    const descriptor = listed.endpoints.find(
      (entry) => entry.endpointId === source.endpointId,
    );
    expect(descriptor).toBeDefined();
    expect(descriptor!.consumerMode).toBe('retained');
    expect(descriptor!.retainedRange).toEqual({ start: 0, end: 14 });
    expect(descriptor!.capture).toBeNull();
  }, 60_000);

  it('refuses an out-of-range retained cursor', async () => {
    const broker = await startCapBroker();
    capBrokers.push(broker);
    const session = await broker.session();
    const file = path.join(broker.root, 'cursor.txt');
    writeFileSync(file, 'abc');
    const source = await cellJson<{ endpointId: string; streamNumber: number }>(
      broker,
      `const source = await nodeRepl.io.file.source({
  requestId: nodeRepl.io.newRequestId(),
  path: ${JSON.stringify(file)},
  consumerMode: 'retained',
});
nodeRepl.write('RESULT ' + JSON.stringify({
  endpointId: source.endpoint.endpointId,
  streamNumber: source.endpoint.streams[0].streamNumber,
}));`,
    );
    const refused = await broker.refused('io_read', {
      session,
      selector: {
        endpointId: source.endpointId,
        streamNumber: source.streamNumber,
        direction: 'out',
      },
      cursor: 4096,
      maxBytes: 64,
      decoder: 'utf-8',
    });
    expect(refused.code).toBe('STREAM_CURSOR_OUT_OF_RANGE');
  }, 60_000);

  it('refuses retained mode on a file sink', async () => {
    const broker = await startCapBroker();
    capBrokers.push(broker);
    const session = await broker.session();
    const file = path.join(broker.root, 'sink.bin');
    const refused = await cellJson<{ code: string | null }>(
      broker,
      `let code = null;
try {
  await nodeRepl.io.file.sink({
    requestId: nodeRepl.io.newRequestId(),
    path: ${JSON.stringify(file)},
    consumerMode: 'retained',
  });
} catch (error) {
  code = error.code ?? null;
}
nodeRepl.write('RESULT ' + JSON.stringify({ code }));`,
    );
    expect(refused.code).toBe('CONSUMER_MODE_UNSUPPORTED');
    void session;
  }, 60_000);

  it('finalizes the capture on closure and keeps the receipt readable after restart', async () => {
    const broker = await startCapBroker();
    capBrokers.push(broker);
    const file = path.join(broker.root, 'reopen.txt');
    writeFileSync(file, 'reopen-bytes');
    const source = await cellJson<{ endpointId: string; streamNumber: number }>(
      broker,
      `const source = await nodeRepl.io.file.source({
  requestId: nodeRepl.io.newRequestId(),
  path: ${JSON.stringify(file)},
  consumerMode: 'retained',
});
globalThis.__capReopen = source;
nodeRepl.write('RESULT ' + JSON.stringify({
  endpointId: source.endpoint.endpointId,
  streamNumber: source.endpoint.streams[0].streamNumber,
}));`,
    );
    await broker.ok('io_read', {
      session: await broker.session(),
      selector: {
        endpointId: source.endpointId,
        streamNumber: source.streamNumber,
        direction: 'out',
      },
      cursor: 0,
      maxBytes: 64,
      decoder: 'utf-8',
    });
    await cellJson<{ done: boolean }>(
      broker,
      `await globalThis.__capReopen.close();
nodeRepl.write('RESULT ' + JSON.stringify({ done: true }));`,
    );

    // Closure finalizes the capture; its origin is the standalone endpoint
    // branch and never an operation identity.
    const closed = await inventory(broker);
    const descriptor = closed.endpoints.find(
      (entry) => entry.endpointId === source.endpointId,
    );
    expect(descriptor?.state).toBe('closed');
    expect(descriptor?.capture?.origin.kind).toBe('endpoint');
    expect(descriptor?.capture?.origin).not.toHaveProperty('operationId');
    const receipt = descriptor!.capture!.receiptId;

    const before = await broker.ok<{ data: string }>('io_artifact_read', {
      receipt,
      maxBytes: 64,
      decoder: 'utf-8',
    });
    expect(before.data).toBe('reopen-bytes');

    // The receipt is installation-scoped: a broker restarted on the same state
    // directory still serves it.
    const stateDirectory = broker.stateDirectory;
    const root = broker.root;
    capBrokers.splice(capBrokers.indexOf(broker), 1);
    await broker.client.close();
    await broker.runtime.dispose();
    await broker.runtime.server.close();
    const restarted = await startCapBroker({ root, stateDirectory });
    capBrokers.push(restarted);
    const after = await restarted.ok<{ data: string }>('io_artifact_read', {
      receipt,
      maxBytes: 64,
      decoder: 'utf-8',
    });
    expect(after.data).toBe('reopen-bytes');
  }, 90_000);

  it('serves a retained read again after the first reply is lost', async () => {
    const broker = await startCapBroker();
    capBrokers.push(broker);
    const session = await broker.session();
    const file = path.join(broker.root, 'lost-reply.txt');
    writeFileSync(file, 'lost-reply-bytes');
    const source = await cellJson<{ endpointId: string; streamNumber: number }>(
      broker,
      `const source = await nodeRepl.io.file.source({
  requestId: nodeRepl.io.newRequestId(),
  path: ${JSON.stringify(file)},
  consumerMode: 'retained',
});
nodeRepl.write('RESULT ' + JSON.stringify({
  endpointId: source.endpoint.endpointId,
  streamNumber: source.endpoint.streams[0].streamNumber,
}));`,
    );

    // Withhold exactly one reply at the client edge, as a lost transport reply
    // would arrive (or not arrive) at the caller.
    type EdgeTransport = {
      onmessage?: (message: unknown, extra?: unknown) => void;
    };
    const transport = (broker.client as unknown as { transport: EdgeTransport })
      .transport;
    const original = transport.onmessage;
    let dropNext = true;
    transport.onmessage = (message: unknown, extra?: unknown) => {
      const isReply =
        typeof message === 'object' &&
        message !== null &&
        !('method' in message) &&
        typeof (message as { id?: unknown }).id === 'number';
      if (dropNext && isReply) {
        dropNext = false;
        return;
      }
      original?.(message, extra);
    };
    const selector = {
      endpointId: source.endpointId,
      streamNumber: source.streamNumber,
      direction: 'out' as const,
    };
    const lost = await Promise.race([
      broker.call('io_read', {
        session,
        selector,
        cursor: 0,
        maxBytes: 64,
        decoder: 'utf-8',
      }),
      new Promise((resolve) => setTimeout(() => resolve('timed-out'), 300)),
    ]);
    expect(lost).toBe('timed-out');
    transport.onmessage = original;

    // The identical retry resolves from the retained record.
    const retried = await broker.ok<{ data: string; cursor: number }>(
      'io_read',
      {
        session,
        selector,
        cursor: 0,
        maxBytes: 64,
        decoder: 'utf-8',
      },
    );
    expect(retried.data).toBe('lost-reply-bytes');
    expect(retried.cursor).toBe(Buffer.byteLength('lost-reply-bytes'));
  }, 60_000);

  it('refuses a destructive read and a changed mode on a retained connection', async () => {
    const broker = await startCapBroker();
    capBrokers.push(broker);
    const session = await broker.session();
    const name = `cap07-retained-${crypto.randomUUID()}`;
    const listener = await cellJson<{ listener: string }>(
      broker,
      `const retainedListener = await nodeRepl.io.pipe.listen({
  requestId: nodeRepl.io.newRequestId(),
  endpoint: { kind: 'local', name: ${JSON.stringify(name)} },
  deadlineMs: 30_000,
  consumerMode: 'retained',
});
nodeRepl.write('RESULT ' + JSON.stringify({ listener: retainedListener.listenerId }));`,
    );
    const acceptRequestId = broker.requestId();
    const pending = broker
      .okRetrying<{
        endpoint: { endpointId: string };
        readable: { endpointId: string; streamNumber: number };
        writable: { endpointId: string; streamNumber: number };
      }>('io_pipe_accept', {
        session,
        listener: listener.listener,
        requestId: acceptRequestId,
        deadlineMs: 30_000,
        consumerMode: 'retained',
      })
      .then((result) => ({ ok: true as const, result }));
    const connecting = cellJson<{ conflict: string | null }>(
      broker,
      `const peerConn = await nodeRepl.io.pipe.connect({
  requestId: nodeRepl.io.newRequestId(),
  endpoint: { kind: 'local', name: ${JSON.stringify(name)} },
  deadlineMs: 30_000,
  consumerMode: 'retained',
});
globalThis.__capPeer = peerConn;
let conflict = null;
try {
  await peerConn.readBytes({ maxBytes: 8, deadlineMs: 30_000 });
} catch (error) {
  conflict = error.code ?? null;
}
nodeRepl.write('RESULT ' + JSON.stringify({ conflict }));`,
    );
    const [accepted, peer] = await Promise.all([pending, connecting]);
    // A retained connection refuses a destructive JavaScript read.
    expect(peer.conflict).toBe('CONSUMER_MODE_CONFLICT');

    // A retained ID with a changed mode is a conflict before any mode read.
    const changed = await broker.refused('io_pipe_accept', {
      session,
      listener: listener.listener,
      requestId: acceptRequestId,
      deadlineMs: 10_000,
      consumerMode: 'live',
    });
    expect(changed.code).toBe('REQUEST_CONFLICT');

    // The retained connection carries an endpoint origin, never an operation.
    const listed = await inventory(broker);
    const descriptor = listed.endpoints.find(
      (entry) => entry.endpointId === accepted.result.endpoint.endpointId,
    );
    expect(descriptor?.consumerMode).toBe('retained');
    expect(
      descriptor?.capture?.origin.kind === undefined ||
        descriptor?.capture?.origin.kind === 'endpoint',
    ).toBe(true);
  }, 90_000);

  it('carries an MCP request and reply over a retained connection', async () => {
    const broker = await startCapBroker();
    capBrokers.push(broker);
    const session = await broker.session();
    const name = `cap07-recipe-${crypto.randomUUID()}`;
    const listener = await cellJson<{ listener: string }>(
      broker,
      `const recipeListener = await nodeRepl.io.pipe.listen({
  requestId: nodeRepl.io.newRequestId(),
  endpoint: { kind: 'local', name: ${JSON.stringify(name)} },
  deadlineMs: 30_000,
  consumerMode: 'retained',
});
nodeRepl.write('RESULT ' + JSON.stringify({ listener: recipeListener.listenerId }));`,
    );
    const pending = broker
      .okRetrying<{
        endpoint: { endpointId: string };
        readable: { endpointId: string; streamNumber: number };
        writable: { endpointId: string; streamNumber: number };
      }>('io_pipe_accept', {
        session,
        listener: listener.listener,
        requestId: broker.requestId(),
        deadlineMs: 30_000,
        consumerMode: 'retained',
      })
      .then((result) => ({ ok: true as const, result }));
    const connecting = cellJson<{ written: number }>(
      broker,
      `const recipePeer = await nodeRepl.io.pipe.connect({
  requestId: nodeRepl.io.newRequestId(),
  endpoint: { kind: 'local', name: ${JSON.stringify(name)} },
  deadlineMs: 30_000,
  consumerMode: 'retained',
});
globalThis.__capReply = recipePeer;
const written = await recipePeer.writeBytes({
  writeId: 'request-1',
  offset: 0,
  bytes: new TextEncoder().encode('request-body'),
});
nodeRepl.write('RESULT ' + JSON.stringify({ written: written.acceptedBytes }));`,
    );
    const [accepted] = await Promise.all([pending, connecting]);

    // Read the request through MCP, then answer over the same connection. The
    // capture spools asynchronously, so the first non-empty page is awaited.
    let requestText = '';
    const requestDeadline = Date.now() + 20_000;
    while (requestText.length === 0 && Date.now() < requestDeadline) {
      const page = await broker.ok<{ data: string; cursor: number }>(
        'io_read',
        {
          session,
          selector: {
            endpointId: accepted.result.readable.endpointId,
            streamNumber: accepted.result.readable.streamNumber,
            direction: 'out',
          },
          cursor: 0,
          maxBytes: 64,
          decoder: 'utf-8',
        },
      );
      requestText = page.data;
      if (requestText.length === 0)
        await new Promise((resolve) => setTimeout(resolve, 25));
    }
    expect(requestText).toBe('request-body');
    await broker.ok('io_write', {
      session,
      selector: {
        endpointId: accepted.result.writable.endpointId,
        streamNumber: accepted.result.writable.streamNumber,
        direction: 'in',
      },
      writeId: 'reply-1',
      offset: 0,
      data: 'reply-body',
      encoding: 'utf8',
    });
    const reply = await cellJson<{ reply: string }>(
      broker,
      `const replyPeer = globalThis.__capReply;
let replyText = '';
let replyCursor = 0;
const replyDeadline = Date.now() + 20000;
while (Date.now() < replyDeadline) {
  const page = await replyPeer.readRetained({
    cursor: replyCursor,
    maxBytes: 64,
    decoder: 'utf-8',
  });
  if (page.data.length > 0) {
    replyText += page.data;
    replyCursor = page.cursor;
    if (replyText.includes('reply-body')) break;
  }
  await new Promise((resolve) => setTimeout(resolve, 25));
}
nodeRepl.write('RESULT ' + JSON.stringify({ reply: replyText }));`,
    );
    expect(reply.reply).toContain('reply-body');
  }, 90_000);

  it('classifies an unknown consumer mode as an argument error at the tool', async () => {
    const broker = await startCapBroker();
    capBrokers.push(broker);
    const session = await broker.session();
    const listener = await cellJson<{ listener: string }>(
      broker,
      `const listener = await nodeRepl.io.pipe.listen({
  requestId: nodeRepl.io.newRequestId(),
  endpoint: { kind: 'local', name: 'cap07-' + crypto.randomUUID() },
  deadlineMs: 30_000,
});
nodeRepl.write('RESULT ' + JSON.stringify({ listener: listener.listenerId }));`,
    );
    const refused = await broker.refused('io_pipe_accept', {
      session,
      listener: listener.listener,
      requestId: broker.requestId(),
      consumerMode: 'sideways',
    });
    expect(refused.code).toBe('ARGUMENT_INVALID');
    expect(refused['dimension']).toBe('consumerMode');
    expect(refused['certainty']).toBe('proved');
    expect(refused['retryable']).toBe(false);
  }, 60_000);
});
