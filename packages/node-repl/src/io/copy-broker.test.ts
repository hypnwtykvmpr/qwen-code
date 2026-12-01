import type { DiagnosticErrorFact } from './diagnostics.js';
import { withSessionHandle } from '../sessions/handles.js';
// @vitest-environment node
import { createHash } from 'node:crypto';
import { mkdtemp, readdir, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';

import { afterEach, describe, expect, it } from 'vitest';

import type {
  AdmissionDecision,
  AdmissionEvent,
  AdmissionRecord,
  AdmissionService,
  RecordExpectation,
  TransitionDecision,
} from './admission-types.js';
import type {
  BorrowedFileSink,
  BorrowedFileSource,
} from './endpoint-borrow-contract.js';
import type {
  EndpointBinding,
  EndpointIdentityBackend,
} from './endpoint-contract.js';
import { createCopyOperationBroker } from './copy-broker.js';
import type { CopyBrokerServices, CopyRunRequest } from './copy.js';
import { createNodeFileEndpointBackend } from './file-backend.js';
import { createDefaultLimits } from './limits.js';
import { callerHash } from './operations.js';
import type { OperationLease } from './operations.js';
import type {
  OperationRef,
  OperationStatus,
  Owner,
  SessionDescriptor,
  StreamRef,
} from './types.js';

const dirs: string[] = [];
const owner: Owner = {
  hostId: 'h',
  brokerInstance: 'b',
  sessionId: 's-00000000-0000-0000-0000-000000000000',
  generation: 1,
};
const limits = createDefaultLimits();
const copyRequestId = 'r1.1000.' + 'a'.repeat(32);

async function tempDir(): Promise<string> {
  const directory = await mkdtemp(
    path.join(tmpdir(), 'node-repl-copy-broker-'),
  );
  dirs.push(directory);
  return directory;
}

afterEach(async () => {
  for (const directory of dirs.splice(0)) {
    await rm(directory, { recursive: true, force: true });
  }
});

function descriptor(
  sessionId = 's-00000000-0000-0000-0000-000000000000',
): SessionDescriptor {
  return withSessionHandle({
    hostId: owner.hostId,
    brokerInstance: owner.brokerInstance,
    sessionId,
    generation: 1,
    label: null,
    cwd: process.cwd(),
    envBaselineId: 'env',
    configVersion: 1,
    state: 'open',
    backend: {
      kind: 'node-reference',
      version: '1',
      protocolVersion: '1',
      detail: null,
    } as never,
    capabilities: {} as never,
    limits,
    activeJobs: 0,
    usage: {
      processes: 0,
      streams: 0,
      listeners: 0,
      ptys: 0,
      bytes: 0,
      artifacts: 0,
    } as never,
    protocolVersion: '1',
    createdAt: new Date().toISOString(),
    lastActivityAt: new Date().toISOString(),
    expiresAt: null,
  });
}

const managedHandle = descriptor().handle;

function record(version: number): AdmissionRecord {
  return {
    requestId: copyRequestId,
    kind: 'operation',
    canonicalHash: 'hash',
    owner: { ...owner },
    workerIncarnation: null,
    configVersion: 1,
    lookup: { lookupKind: 'operation', operation: {} as OperationStatus },
    reservations: {},
    version,
    phase: version > 1 ? 'started' : 'admitted',
    requestIdTimestamp: 1_000,
    admittedAt: 1_000,
    lifecycleResolvedAt: null,
    reservationsReleased: false,
  };
}

interface Harness {
  readonly services: CopyBrokerServices;
  readonly broker: ReturnType<typeof createCopyOperationBroker>;
  readonly lease: OperationLease;
  readonly transitions: string[];
  readonly openedStreams: number;
  readonly released: number;
  readonly rollbacks: number;
}

function harness(
  options: {
    borrower?: CopyBrokerServices['endpoints'];
    diagnostics?: CopyBrokerServices['diagnostics'];
    identity?: EndpointIdentityBackend;
    files?: CopyBrokerServices['files'];
    transitions?: string[];
    released?: { count: number };
    rollbacks?: { count: number };
    cwd?: string;
    admit?: OperationLease['admit'];
    dispatch?: OperationLease['dispatch'];
    acquire?: (
      lease: OperationLease,
    ) => ReturnType<CopyBrokerServices['registry']['acquireManagedOperation']>;
    fence?: (
      handle: string,
    ) =>
      | { ok: true; result: SessionDescriptor }
      | { ok: false; error: import('./types.js').OperationError };
    lookup?: () => Promise<AdmissionRecord | null>;
    limits?: import('./types.js').LimitSet;
    ownerExpiry?: () => string | null;
  } = {},
): Harness {
  const transitions = options.transitions ?? [];
  const released = options.released ?? { count: 0 };
  const rollbacks = options.rollbacks ?? { count: 0 };
  const sessionCwd = options.cwd ?? process.cwd();
  const serviceLimits = options.limits ?? limits;
  let stream = 1;
  const lease: OperationLease = {
    operationId: 'op.test',
    requestId: copyRequestId,
    capture: {
      owner: { ...owner },
      configVersion: 1,
      cwd: sessionCwd,
      env: {},
      limits: serviceLimits,
    },
    signal: new AbortController().signal,
    admit:
      options.admit ??
      (async () => ({ kind: 'committed', record: record(1), startToken: 't' })),
    dispatch:
      options.dispatch ??
      (async () => ({ kind: 'committed', record: record(2) })),
    assertLaunchable: () => undefined,
    releaseAdmission: () => undefined,
    rollbackUnsubmitted: () => {
      rollbacks.count += 1;
    },
    releaseAfterResolution: () => {
      released.count += 1;
    },
  };
  const identity: EndpointIdentityBackend =
    options.identity ??
    ({
      clock: () => ({
        capability: { kind: 'monotonic', suspendAware: true },
        nowMs: () => performance.now(),
      }),
      open: async (): Promise<EndpointBinding> => ({
        workerIncarnation: 'w',
        streamNumber: stream++,
      }),
      release: async () => true,
    } as EndpointIdentityBackend);
  const services: CopyBrokerServices = {
    ...(options.diagnostics === undefined
      ? {}
      : { diagnostics: options.diagnostics }),
    registry: {
      describe: (handle: string) =>
        descriptor(
          handle === 'other'
            ? 's-22222222-2222-2222-2222-222222222222'
            : 's-00000000-0000-0000-0000-000000000000',
        ),
      describeOwner: () => ({
        ...descriptor(),
        expiresAt:
          options.ownerExpiry === undefined ? null : options.ownerExpiry(),
      }),
      ...(options.fence === undefined
        ? {}
        : { validateManagedHandle: options.fence }),
      captureManagedConfiguration: () => ({
        ok: true,
        result: {
          owner: { ...owner },
          configVersion: 1,
          cwd: sessionCwd,
          env: {},
          limits: serviceLimits,
        },
      }),
      acquireManagedOperation: async () =>
        options.acquire === undefined
          ? { ok: true as const, result: lease }
          : options.acquire(lease),
    },
    admission: {
      installationId: 'installation',
      retryTimestamp: () => Date.now(),
      admitOrResolve: async () => ({
        kind: 'committed',
        record: record(1),
        startToken: 't',
      }),
      lookup: options.lookup ?? (async () => null),
      transition: async (
        _expected: RecordExpectation,
        event: AdmissionEvent,
      ): Promise<TransitionDecision> => {
        transitions.push(event.kind);
        return {
          kind: 'committed',
          record: record(event.kind === 'resolve' ? 4 : 3),
        };
      },
      recover: async () => ({
        retryTimestamp: 0,
        records: [],
        reservations: {},
      }),
      expire: async () => 0,
      close: async () => undefined,
    } as never,
    endpoints: options.borrower ?? null,
    files:
      options.files ??
      createNodeFileEndpointBackend({ nowMs: () => performance.now() }),
    identity,
  };
  return {
    services,
    broker: createCopyOperationBroker(services),
    lease,
    transitions,
    openedStreams: stream,
    released: released.count,
    rollbacks: rollbacks.count,
  };
}

function request(
  directory: string,
  spec: CopyRunRequest['spec'],
  extra: Partial<CopyRunRequest> = {},
): CopyRunRequest {
  return {
    session: managedHandle,
    requestId: copyRequestId,
    spec,
    owner: { ...owner },
    cwd: directory,
    configVersion: 1,
    limits,
    waitMs: 200,
    ...extra,
  };
}

async function terminal(
  broker: ReturnType<typeof createCopyOperationBroker>,
  operationId: string,
  timeoutMs = 30_000,
): Promise<OperationStatus> {
  const until = Date.now() + timeoutMs;
  for (;;) {
    const status = broker.status(operationId);
    if (status !== null && status.terminal !== null) {
      // Wait for cleanup proof when it can still settle.
      if (status.cleanupComplete || Date.now() > until) return status;
    }
    if (Date.now() > until) {
      throw new Error(
        'copy did not settle: ' + JSON.stringify(broker.status(operationId)),
      );
    }
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

function slowSource(chunks: number, delayMs: number): BorrowedFileSource {
  let index = 0;
  return {
    kind: 'source',
    stream: liveStream('out', 'ep.source'),
    path: 'live-source',
    identity: { kind: 'posix', device: '1', inode: '2' },
    signal: new AbortController().signal,
    offset: () => index,
    settleIo: async () => ({
      complete: true,
      certainty: 'proved' as const,
      pending: [],
    }),
    read: async () => {
      await new Promise((resolve) => setTimeout(resolve, delayMs));
      if (index >= chunks) return { bytes: new Uint8Array(), eof: true };
      index += 1;
      return { bytes: Uint8Array.from([index]), eof: false };
    },
    release: async () => ({ complete: true, certainty: 'proved', pending: [] }),
  };
}

function liveSink(bits: number[]): BorrowedFileSink {
  return {
    kind: 'sink',
    stream: liveStream('in', 'ep.sink'),
    path: 'live-sink',
    signal: new AbortController().signal,
    offset: () => bits.length,
    writtenOffset: () => bits.length,
    settleIo: async () => ({
      complete: true,
      certainty: 'proved',
      pending: [],
    }),
    write: async ({ offset, bytes }) => {
      bits.push(...bytes);
      return {
        kind: 'accepted',
        acceptedBytes: bytes.byteLength,
        writtenBytes: offset + bytes.byteLength,
        nextOffset: offset + bytes.byteLength,
        continued: false,
      };
    },
    release: async () => ({ complete: true, certainty: 'proved', pending: [] }),
  };
}

function liveStream(direction: 'out' | 'in', endpointId: string): StreamRef {
  return {
    owner,
    workerIncarnation: 'w',
    operationId: null,
    endpointId,
    streamNumber: 9,
    kind: direction === 'out' ? 'file-source' : 'file-sink',
    direction,
    media: 'bytes',
    halfClose: 'unsupported',
    finalOffset: null,
  };
}

describe('CopyOperationBroker', () => {
  it('projects the owning-session expiry and drops it after close', async () => {
    const directory = await tempDir();
    let expiry: string | null = '2026-01-02T03:04:05.000Z';
    const bits: number[] = [];
    const source = slowSource(100, 5);
    const sink = liveSink(bits);
    const h = harness({
      borrower: {
        borrow: async (input: { direction: 'out' | 'in' }) => ({
          ok: true as const,
          result: input.direction === 'out' ? source : sink,
        }),
      } as never,
      ownerExpiry: () => expiry,
    });
    const run = await h.broker.run(
      request(directory, {
        source: { stream: source.stream },
        sink: { stream: sink.stream },
      }),
    );
    expect(run.ok).toBe(true);
    if (!run.ok) return;
    const operation = run.value.operation.operationId;
    expect(h.broker.status(operation)?.expiresAt).toBe(
      '2026-01-02T03:04:05.000Z',
    );
    expiry = '2026-01-02T03:09:05.000Z';
    expect(h.broker.status(operation)?.expiresAt).toBe(
      '2026-01-02T03:09:05.000Z',
    );
    expiry = null;
    expect(h.broker.status(operation)?.expiresAt).toBeNull();
    await h.broker.cancel({ session: managedHandle, operation });
    await h.broker.dispose();
  });

  it('re-projects a durable retained copy status from the current owner', async () => {
    const directory = await tempDir();
    let expiry: string | null = '2026-01-02T03:04:05.000Z';
    const h = harness({ cwd: directory, ownerExpiry: () => expiry });
    const spec = {
      kind: 'copy',
      source: { path: 'input.bin' },
      sink: { path: 'out.bin', overwrite: true },
    } as const;
    const status = {
      version: 3,
      owner: { ...owner },
      workerIncarnation: null,
      operationId: 'op.retained',
      requestId: copyRequestId,
      lifetime: 'session',
      state: 'succeeded',
      terminal: 'succeeded',
      terminalCause: { kind: 'completed' },
      secondaryErrors: [],
      cleanupComplete: true,
      cleanupScope: null,
      cleanupCertainty: 'proved',
      outputComplete: true,
      streams: [],
      stages: [],
      startedAt: null,
      deadlineAt: null,
      expiresAt: '2026-01-02T03:04:05.000Z',
      heartbeatAt: null,
      retainedRange: null,
      artifacts: [],
      nativeError: null,
    } as unknown as OperationStatus;
    const durable: AdmissionRecord = {
      requestId: copyRequestId,
      kind: 'operation',
      canonicalHash: callerHash(managedHandle, copyRequestId, spec as never),
      owner: { ...owner },
      workerIncarnation: null,
      configVersion: 1,
      lookup: { lookupKind: 'operation', operation: status },
      reservations: {},
      version: 2,
      phase: 'terminal',
      requestIdTimestamp: 1_000,
      admittedAt: 1_000,
      lifecycleResolvedAt: 1_000,
      reservationsReleased: true,
    };
    (
      h.services.admission as unknown as {
        lookup: (id: string) => Promise<AdmissionRecord | null>;
      }
    ).lookup = async () => durable;
    const recorded = JSON.stringify(durable);
    const transitions = h.transitions.length;
    const first = await h.broker.run(request(directory, spec as never));
    expect(first.ok).toBe(true);
    if (!first.ok) return;
    expect(first.value.status.expiresAt).toBe('2026-01-02T03:04:05.000Z');
    expiry = '2026-01-02T03:09:05.000Z';
    const second = await h.broker.run(request(directory, spec as never));
    expect(second.ok).toBe(true);
    if (!second.ok) return;
    expect(second.value.status.expiresAt).toBe('2026-01-02T03:09:05.000Z');
    expiry = null;
    const closed = await h.broker.run(request(directory, spec as never));
    expect(closed.ok).toBe(true);
    if (!closed.ok) return;
    expect(closed.value.status.expiresAt).toBeNull();
    expect(h.transitions.length).toBe(transitions);
    expect(JSON.stringify(durable)).toBe(recorded);
    await h.broker.dispose();
  });

  it.each([false, true])(
    'I45 records a held copy failure once with observerThrows=%s',
    async (observerThrows) => {
      const directory = await tempDir();
      const facts: DiagnosticErrorFact[] = [];
      let release!: () => void;
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      let reading = false;
      const inputSource = slowSource(1, 0);
      inputSource.read = async () => {
        reading = true;
        await gate;
        throw {
          code: 'ENDPOINT_BROKEN',
          phase: 'read',
          message: 'private-copy-source',
          retryable: false,
          certainty: 'proved',
          nativeCode: 109,
        };
      };
      const outputSink = liveSink([]);
      const released = { count: 0 };
      const h = harness({
        released,
        borrower: {
          borrow: async (input: { direction: 'out' | 'in' }) => ({
            ok: true as const,
            result: input.direction === 'out' ? inputSource : outputSink,
          }),
        } as never,
        diagnostics: {
          error: (fact) => {
            facts.push(fact);
            if (observerThrows) throw new Error('observer failed');
          },
        },
      });
      const input = request(
        directory,
        {
          source: { stream: inputSource.stream },
          sink: { stream: outputSink.stream },
        },
        { waitMs: 0 },
      );
      const run = await h.broker.run(input);
      if (!run.ok) throw run.error;
      while (!reading) await new Promise((resolve) => setTimeout(resolve, 0));
      expect(facts).toEqual([]);
      release();
      const state = await terminal(h.broker, run.value.operation.operationId);
      expect(state.terminal).toBe('failed');
      expect(state.cleanupComplete).toBe(true);
      expect(released.count).toBe(1);
      expect(facts).toHaveLength(1);
      expect(facts[0]).toMatchObject({
        code: 'ENDPOINT_BROKEN',
        phase: 'read',
        requestId: copyRequestId,
        operationId: run.value.operation.operationId,
        owner: { sessionId: owner.sessionId, generation: owner.generation },
        nativeCode: 109,
      });
      expect(JSON.stringify(facts)).not.toContain('private-');
      h.broker.status(run.value.operation.operationId);
      h.broker.lookup(copyRequestId);
      h.broker.list(managedHandle);
      await h.broker.wait({
        session: managedHandle,
        operation: run.value.operation.operationId,
        timeoutMs: 0,
      });
      await h.broker.run(input);
      expect(facts).toHaveLength(1);
      expect((await h.broker.dispose()).pending).toEqual([]);
    },
  );

  it('runs an owned path copy once, exposes copyResult, retained lookup and clean dispose', async () => {
    const directory = await tempDir();
    const payload = Buffer.alloc(1_048_576);
    for (let index = 0; index < payload.length; index++)
      payload[index] = index % 251;
    await writeFile(path.join(directory, 'input.bin'), payload);
    const { broker } = harness({ cwd: directory });
    const run = await broker.run(
      request(directory, {
        source: { path: 'input.bin' },
        sink: { path: 'out.bin' },
        hash: 'sha-256',
      }),
    );
    expect(run.ok).toBe(true);
    if (!run.ok) return;
    const status = await terminal(broker, run.value.operation.operationId);
    expect(status.terminal).toBe('succeeded');
    expect(status.terminalCause).toEqual({ kind: 'completed' });
    expect(status.copyResult?.bytes).toBe(payload.length);
    expect(status.copyResult?.committed).toBe(true);
    expect(status.copyResult?.digest).toEqual({
      algorithm: 'sha-256',
      hex: createHash('sha256').update(payload).digest('hex'),
    });
    expect(
      (await readFile(path.join(directory, 'out.bin'))).equals(payload),
    ).toBe(true);
    expect(broker.lookup(copyRequestId)?.terminal).toBe('succeeded');
    expect(broker.list(managedHandle)).toHaveLength(1);
    expect((await broker.dispose()).pending).toEqual([]);
  });

  // DED-02: REQUEST_CLOCK_SKEW applies to every start before any side effect,
  // through the shared admission precheck.
  it('DED-02 refuses a skewed copy request ID before any provisional owner', async () => {
    const directory = await tempDir();
    await writeFile(path.join(directory, 'input.bin'), 'small');
    let acquired = 0;
    const h = harness({
      cwd: directory,
      acquire: async (lease) => {
        acquired += 1;
        return { ok: true as const, result: lease };
      },
    });
    const prechecked: string[] = [];
    (h.services.admission as AdmissionService).precheckFresh = async (id) => {
      prechecked.push(id);
      return {
        code: 'REQUEST_CLOCK_SKEW',
        phase: 'admission',
        message: 'requestId timestamp is too far in the future',
        retryable: true,
      };
    };
    const run = await h.broker.run(
      request(
        directory,
        { source: { path: 'input.bin' }, sink: { path: 'out.bin' } },
        { waitMs: 1 },
      ),
    );
    expect(run.ok).toBe(false);
    if (run.ok) throw new Error('a skewed request ID was admitted');
    expect(run.error.code).toBe('REQUEST_CLOCK_SKEW');
    expect(prechecked).toEqual([copyRequestId]);
    // No lease, no entry and no sink file: refused before any effect.
    expect(acquired).toBe(0);
    expect(h.broker.list(managedHandle)).toEqual([]);
    expect(h.broker.lookup(copyRequestId)).toBe(null);
    await expect(readFile(path.join(directory, 'out.bin'))).rejects.toThrow();
    expect((await h.broker.dispose()).pending).toEqual([]);
  });

  it('does not recopy an identical duplicate request', async () => {
    const directory = await tempDir();
    await writeFile(path.join(directory, 'input.bin'), 'small');
    let opens = 0;
    const identity = {
      clock: () => ({
        capability: { kind: 'monotonic' as const, suspendAware: true },
        nowMs: () => performance.now(),
      }),
      open: async (): Promise<EndpointBinding> => {
        opens += 1;
        return { workerIncarnation: 'w', streamNumber: opens };
      },
      release: async () => true,
    };
    const { broker } = harness({ identity, cwd: directory });
    const spec = {
      source: { path: 'input.bin' as const },
      sink: { path: 'out.bin' as const },
    };
    const first = await broker.run(request(directory, spec));
    const second = await broker.run(request(directory, spec));
    expect(first.ok && second.ok).toBe(true);
    if (!first.ok || !second.ok) return;
    expect(second.value.operation.operationId).toBe(
      first.value.operation.operationId,
    );
    await terminal(broker, first.value.operation.operationId);
    expect(opens).toBe(2);
    await broker.dispose();
  });

  it('cancels a running borrowed copy and reports exact bytes', async () => {
    const directory = await tempDir();
    const bits: number[] = [];
    const source = slowSource(100, 20);
    const sink = liveSink(bits);
    const borrower = {
      borrow: async (input: { direction: 'out' | 'in' }) => ({
        ok: true as const,
        result: input.direction === 'out' ? source : sink,
      }),
    };
    const { broker } = harness({ borrower: borrower as never });
    const run = await broker.run(
      request(directory, {
        source: { stream: source.stream },
        sink: { stream: sink.stream },
      }),
    );
    expect(run.ok).toBe(true);
    if (!run.ok) return;
    await new Promise((resolve) => setTimeout(resolve, 30));
    const cancelled = await broker.cancel({
      session: managedHandle,
      operation: run.value.operation.operationId,
    });
    expect(cancelled.ok).toBe(true);
    const status = await terminal(broker, run.value.operation.operationId);
    expect(status.terminal).toBe('cancelled');
    expect(status.copyResult?.bytes).toBe(bits.length);
    expect(status.copyResult?.digest).toBeNull();
    // A borrowed sink is never committed here.
    expect(status.copyResult?.committed).toBeNull();
    await broker.dispose();
  });

  it('keeps an open failure visible with cleanup ownership', async () => {
    const directory = await tempDir();
    const { broker } = harness({ cwd: directory });
    const run = await broker.run(
      request(directory, {
        source: { path: 'absent.bin' },
        sink: { path: 'out.bin' },
      }),
    );
    expect(run.ok).toBe(true);
    if (!run.ok) return;
    const status = await terminal(broker, run.value.operation.operationId);
    expect(status.terminal).toBe('failed');
    expect(status.nativeError?.code).toBe('FILE_NOT_FOUND');
    expect(broker.lookup(copyRequestId)).not.toBeNull();
    await broker.dispose();
  });

  it('extends the deadline from admission while the copy is in flight', async () => {
    const directory = await tempDir();
    const bits: number[] = [];
    const source = slowSource(100, 20);
    const sink = liveSink(bits);
    const borrower = {
      borrow: async (input: { direction: 'out' | 'in' }) => ({
        ok: true as const,
        result: input.direction === 'out' ? source : sink,
      }),
    };
    const { broker } = harness({ borrower: borrower as never });
    const run = await broker.run(
      request(
        directory,
        { source: { stream: source.stream }, sink: { stream: sink.stream } },
        { deadlineMs: 1_000 },
      ),
    );
    expect(run.ok).toBe(true);
    if (!run.ok) return;
    const extended = await broker.extendDeadline({
      session: managedHandle,
      operation: run.value.operation.operationId,
      totalMsFromAdmission: 5_000,
    });
    expect(extended.ok).toBe(true);
    if (!extended.ok) return;
    expect(extended.value.accepted).toBe(true);
    const status = broker.status(run.value.operation.operationId);
    expect(status?.deadlineAt).toBe(extended.value.deadlineAt);
    await broker.cancel({
      session: managedHandle,
      operation: run.value.operation.operationId,
    });
    await broker.dispose();
  });

  it('cancels a cell-lifetime copy when the originating cell ends', async () => {
    const directory = await tempDir();
    const bits: number[] = [];
    const source = slowSource(100, 20);
    const sink = liveSink(bits);
    const borrower = {
      borrow: async (input: { direction: 'out' | 'in' }) => ({
        ok: true as const,
        result: input.direction === 'out' ? source : sink,
      }),
    };
    const completion = new AbortController();
    const { broker } = harness({ borrower: borrower as never });
    const run = await broker.run(
      request(
        directory,
        {
          source: { stream: source.stream },
          sink: { stream: sink.stream },
          lifetime: 'cell',
        },
        {
          origin: {
            isActive: () => true,
            completion: completion.signal,
            onOperation: () => undefined,
          },
        },
      ),
    );
    expect(run.ok).toBe(true);
    if (!run.ok) return;
    completion.abort();
    const status = await terminal(broker, run.value.operation.operationId);
    expect(status.terminal).toBe('cancelled');
    await broker.dispose();
  });

  it('rejects a different spec under the same request ID without recopying', async () => {
    const directory = await tempDir();
    await writeFile(path.join(directory, 'input.bin'), 'payload');
    const { broker } = harness({ cwd: directory });
    const first = await broker.run(
      request(directory, {
        source: { path: 'input.bin' },
        sink: { path: 'a.bin' },
      }),
    );
    expect(first.ok).toBe(true);
    if (!first.ok) return;
    const second = await broker.run(
      request(directory, {
        source: { path: 'input.bin' },
        sink: { path: 'b.bin' },
      }),
    );
    expect(second.ok).toBe(false);
    if (second.ok) return;
    expect(second.error.code).toBe('REQUEST_CONFLICT');
    await terminal(broker, first.value.operation.operationId);
    expect((await readdir(directory)).sort()).toEqual(['a.bin', 'input.bin']);
    await broker.dispose();
  });

  it('shares one operation for concurrent identical requests', async () => {
    const directory = await tempDir();
    await writeFile(path.join(directory, 'input.bin'), 'concurrent');
    let opens = 0;
    const identity = {
      clock: () => ({
        capability: { kind: 'monotonic' as const, suspendAware: true },
        nowMs: () => performance.now(),
      }),
      open: async (): Promise<EndpointBinding> => {
        opens += 1;
        return { workerIncarnation: 'w', streamNumber: opens };
      },
      release: async () => true,
    };
    const { broker } = harness({ identity, cwd: directory });
    const spec = {
      source: { path: 'input.bin' as const },
      sink: { path: 'out.bin' as const },
    };
    const [left, right] = await Promise.all([
      broker.run(request(directory, spec)),
      broker.run(request(directory, spec)),
    ]);
    expect(left.ok && right.ok).toBe(true);
    if (!left.ok || !right.ok) return;
    expect(right.value.operation.operationId).toBe(
      left.value.operation.operationId,
    );
    await terminal(broker, left.value.operation.operationId);
    expect(opens).toBe(2);
    expect(broker.list(managedHandle)).toHaveLength(1);
    await broker.dispose();
  });

  it('keeps an uncertain admission owned, resolved and never forgotten', async () => {
    const directory = await tempDir();
    const released = { count: 0 };
    const transitions: string[] = [];
    const { broker } = harness({
      cwd: directory,
      released,
      transitions,
      admit: async () => ({
        kind: 'uncertain',
        record: record(1),
        error: {
          code: 'INTERNAL',
          phase: 'admission',
          message: 'admission outcome unknown',
          retryable: false,
          certainty: 'uncertain',
        },
      }),
    });
    const run = await broker.run(
      request(directory, {
        source: { path: 'input.bin' },
        sink: { path: 'out.bin' },
      }),
    );
    expect(run.ok).toBe(true);
    if (!run.ok) return;
    const id = run.value.operation.operationId;
    const status = await terminal(broker, id);
    expect(status.terminal).toBe('lost');
    expect(transitions).toEqual(['terminal', 'resolve']);
    expect(released.count).toBe(1);
    expect(status.cleanupComplete).toBe(true);
    expect(broker.lookup(copyRequestId)?.operationId).toBe(id);
    expect((await broker.dispose()).pending).toEqual([]);
  });

  it('forgets a rejected admission without rolling back a submitted lease', async () => {
    const directory = await tempDir();
    const rollbacks = { count: 0 };
    const { broker } = harness({
      cwd: directory,
      rollbacks,
      admit: async () => ({
        kind: 'rejected',
        error: {
          code: 'SESSION_RESET',
          phase: 'admission',
          message: 'the session was reset',
          retryable: false,
          certainty: 'proved',
        },
      }),
    });
    const run = await broker.run(
      request(directory, {
        source: { path: 'input.bin' },
        sink: { path: 'out.bin' },
      }),
    );
    expect(run.ok).toBe(false);
    if (run.ok) return;
    expect(run.error.code).toBe('SESSION_RESET');
    // The managed lease releases its own admission on a rejected decision and
    // rejects rollbackUnsubmitted once admit has run.
    expect(rollbacks.count).toBe(0);
    expect(broker.lookup(copyRequestId)).toBeNull();
    expect(broker.list(managedHandle)).toEqual([]);
    expect((await broker.dispose()).pending).toEqual([]);
  });

  it('rolls back the lease when the copy is cancelled before admission', async () => {
    const directory = await tempDir();
    const rollbacks = { count: 0 };
    let openAcquire: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      openAcquire = resolve;
    });
    const refs: OperationRef[] = [];
    const { broker } = harness({
      cwd: directory,
      rollbacks,
      acquire: async (lease) => {
        await gate;
        return { ok: true as const, result: lease };
      },
    });
    const running = broker.run(
      request(
        directory,
        { source: { path: 'input.bin' }, sink: { path: 'out.bin' } },
        {
          origin: {
            isActive: () => true,
            onOperation: (ref) => refs.push(ref),
          },
        },
      ),
    );
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(refs).toHaveLength(1);
    const operation = refs[0]?.operationId ?? '';
    const cancelling = broker.cancel({ session: managedHandle, operation });
    openAcquire();
    const [run, cancelled] = await Promise.all([running, cancelling]);
    expect(run.ok).toBe(false);
    if (run.ok) return;
    expect(run.error.code).toBe('OPERATION_TERMINAL');
    expect(cancelled.ok).toBe(true);
    expect(rollbacks.count).toBe(1);
    await broker.dispose();
  });

  it('publishes the operation reference before admission completes', async () => {
    const directory = await tempDir();
    let settleAdmit: (decision: AdmissionDecision) => void = () => undefined;
    const gate = new Promise<AdmissionDecision>((resolve) => {
      settleAdmit = resolve;
    });
    const { broker } = harness({ cwd: directory, admit: () => gate });
    const refs: OperationRef[] = [];
    const running = broker.run(
      request(
        directory,
        { source: { path: 'input.bin' }, sink: { path: 'out.bin' } },
        {
          origin: {
            isActive: () => true,
            onOperation: (ref) => refs.push(ref),
          },
        },
      ),
    );
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(refs).toHaveLength(1);
    expect(refs[0]?.state).toBe('queued');
    settleAdmit({ kind: 'committed', record: record(1), startToken: 't' });
    await running;
    await broker.dispose();
  });

  it('refuses deadline extensions once the copy terminated or elapsed', async () => {
    const directory = await tempDir();
    await writeFile(path.join(directory, 'input.bin'), 'payload');
    const bits: number[] = [];
    const source = slowSource(100, 20);
    const sink = liveSink(bits);
    const borrower = {
      borrow: async (input: { direction: 'out' | 'in' }) => ({
        ok: true as const,
        result: input.direction === 'out' ? source : sink,
      }),
    };
    const { broker } = harness({ borrower: borrower as never });
    const running = await broker.run(
      request(
        directory,
        { source: { stream: source.stream }, sink: { stream: sink.stream } },
        { deadlineMs: 1 },
      ),
    );
    expect(running.ok).toBe(true);
    if (!running.ok) return;
    await new Promise((resolve) => setTimeout(resolve, 10));
    const refused = await broker.extendDeadline({
      session: managedHandle,
      operation: running.value.operation.operationId,
      totalMsFromAdmission: 5_000,
    });
    expect(refused.ok).toBe(false);
    if (refused.ok) return;
    expect(refused.error.code).toBe('DEADLINE_EXTENSION_REFUSED');

    const completed = harness({ cwd: directory });
    const finished = await completed.broker.run(
      request(directory, {
        source: { path: 'input.bin' },
        sink: { path: 'out.bin' },
      }),
    );
    expect(finished.ok).toBe(true);
    if (!finished.ok) return;
    await terminal(completed.broker, finished.value.operation.operationId);
    const afterTerminal = await completed.broker.extendDeadline({
      session: managedHandle,
      operation: finished.value.operation.operationId,
      totalMsFromAdmission: 5_000,
    });
    expect(afterTerminal.ok).toBe(false);
    await completed.broker.dispose();
    await broker.dispose();
  });

  it('keeps a record-less uncertain admission pending and reconciles a late record', async () => {
    const directory = await tempDir();
    const released = { count: 0 };
    const transitions: string[] = [];
    let late: AdmissionRecord | null = null;
    const h = harness({
      cwd: directory,
      released,
      transitions,
      admit: async () => ({
        kind: 'uncertain',
        record: null,
        error: {
          code: 'INTERNAL',
          phase: 'admission',
          message: 'journal outcome unknown',
          retryable: false,
          certainty: 'uncertain',
        },
      }),
    });
    (
      h.services.admission as unknown as {
        lookup: (id: string) => Promise<AdmissionRecord | null>;
      }
    ).lookup = async () => late;
    const spec = {
      kind: 'copy',
      source: { path: 'input.bin' },
      sink: { path: 'out.bin', overwrite: true },
    } as const;
    const run = await h.broker.run(request(directory, spec as never));
    expect(run.ok).toBe(true);
    if (!run.ok) return;
    const id = run.value.operation.operationId;
    for (let i = 0; i < 50; i += 1) {
      if (h.broker.status(id)?.terminal !== null) break;
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    const stuck = h.broker.status(id);
    expect(stuck?.terminal).toBe('lost');
    expect(stuck?.cleanupComplete).toBe(false);
    expect(stuck?.cleanupCertainty).toBe('uncertain');
    const pendingBefore = (await h.broker.dispose()).pending;
    expect(pendingBefore.some((item) => item.startsWith('admission:'))).toBe(
      true,
    );
    expect(released.count).toBe(0);
    // The exact record appears later; reconciliation adopts it without a
    // dispatch or a second admission.
    late = {
      requestId: copyRequestId,
      kind: 'operation',
      canonicalHash: callerHash(managedHandle, copyRequestId, spec as never),
      owner: { ...owner },
      workerIncarnation: null,
      configVersion: 1,
      lookup: {
        lookupKind: 'operation',
        operation: { operationId: id } as never,
      },
      reservations: {},
      version: 1,
      phase: 'admitted',
      requestIdTimestamp: 1_000,
      admittedAt: 1_000,
      lifecycleResolvedAt: null,
      reservationsReleased: false,
    };
    for (let i = 0; i < 100; i += 1) {
      const status = h.broker.status(id);
      if (status?.cleanupComplete === true) break;
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    expect(h.broker.status(id)?.cleanupComplete).toBe(true);
    expect(released.count).toBe(1);
    expect(h.broker.lookup(copyRequestId)?.operationId).toBe(id);
    expect((await h.broker.dispose()).pending).toEqual([]);
  });

  it('never adopts a late record with a foreign identity', async () => {
    const directory = await tempDir();
    const released = { count: 0 };
    let late: AdmissionRecord | null = null;
    const h = harness({
      cwd: directory,
      released,
      admit: async () => ({
        kind: 'uncertain',
        record: null,
        error: {
          code: 'INTERNAL',
          phase: 'admission',
          message: 'journal outcome unknown',
          retryable: false,
          certainty: 'uncertain',
        },
      }),
    });
    (
      h.services.admission as unknown as {
        lookup: (id: string) => Promise<AdmissionRecord | null>;
      }
    ).lookup = async () => late;
    const run = await h.broker.run(
      request(directory, {
        kind: 'copy',
        source: { path: 'input.bin' },
        sink: { path: 'out.bin', overwrite: true },
      } as never),
    );
    if (!run.ok) throw run.error;
    const id = run.value.operation.operationId;
    late = {
      requestId: copyRequestId,
      kind: 'operation',
      canonicalHash: 'hash',
      owner: { ...owner },
      workerIncarnation: null,
      configVersion: 1,
      lookup: {
        lookupKind: 'operation',
        operation: { operationId: id } as never,
      },
      reservations: {},
      version: 1,
      phase: 'admitted',
      requestIdTimestamp: 1_000,
      admittedAt: 1_000,
      lifecycleResolvedAt: null,
      reservationsReleased: false,
    };
    for (let i = 0; i < 30; i += 1) {
      h.broker.status(id);
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    expect(released.count).toBe(0);
    expect(h.broker.status(id)?.cleanupComplete).toBe(false);
    expect((await h.broker.dispose()).pending.length).toBeGreaterThan(0);
  });

  it('publishes a rejection that lands after the provisional handle returned', async () => {
    const directory = await tempDir();
    const rollbacks = { count: 0 };
    let releaseAdmit: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      releaseAdmit = resolve;
    });
    const h = harness({
      cwd: directory,
      rollbacks,
      admit: async () => {
        await gate;
        return {
          kind: 'rejected',
          error: {
            code: 'SESSION_RESET',
            phase: 'admission',
            message: 'rejected after the window',
            retryable: false,
            certainty: 'proved',
          },
        };
      },
    });
    const run = await h.broker.run(
      request(
        directory,
        {
          kind: 'copy',
          source: { path: 'input.bin' },
          sink: { path: 'out.bin', overwrite: true },
        } as never,
        { waitMs: 0 },
      ),
    );
    expect(run.ok).toBe(true);
    if (!run.ok) return;
    const id = run.value.operation.operationId;
    releaseAdmit();
    for (let i = 0; i < 50; i += 1) {
      const status = h.broker.status(id);
      if (status?.terminal === 'failed') break;
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    const status = h.broker.status(id);
    expect(status?.terminal).toBe('failed');
    expect(status?.terminalCause?.kind).toBe('launch-failure');
    expect(status?.cleanupComplete).toBe(true);
    expect(rollbacks.count).toBe(0);
    expect((await h.broker.dispose()).pending).toEqual([]);
  });

  it('refuses a shortening extension with the refusal envelope', async () => {
    const directory = await tempDir();
    const source = slowSource(4, 25);
    const bits: number[] = [];
    const h = harness({
      cwd: directory,
      borrower: {
        borrow: async ({ direction }: { direction: 'out' | 'in' }) =>
          direction === 'out'
            ? { ok: true as const, result: source }
            : { ok: true as const, result: liveSink(bits) },
      } as never,
    });
    const running = h.broker.run(
      request(
        directory,
        {
          kind: 'copy',
          source: { stream: source.stream },
          sink: { stream: liveSink(bits).stream },
        } as never,
        { waitMs: 50 },
      ),
    );
    await new Promise((resolve) => setTimeout(resolve, 30));
    const id = h.broker.list(managedHandle)[0]?.operationId ?? '';
    const extended = await h.broker.extendDeadline({
      session: managedHandle,
      operation: id,
      totalMsFromAdmission: 10,
    });
    expect(extended).toMatchObject({
      ok: false,
      error: { code: 'DEADLINE_EXTENSION_REFUSED' },
    });
    await running;
    await h.broker.dispose();
  });

  it('holds resolution and lease release until cleanup is proved', async () => {
    const directory = await tempDir();
    const released = { count: 0 };
    let pendingRelease = true;
    const source = slowSource(2, 5);
    const gateRelease = () => ({
      complete: false,
      certainty: 'uncertain' as const,
      pending: ['borrow:ep.source'],
    });
    const cleanRelease = () => ({
      complete: true,
      certainty: 'proved' as const,
      pending: [] as [],
    });
    const borrower = {
      borrow: async ({ direction }: { direction: 'out' | 'in' }) =>
        direction === 'out'
          ? {
              ok: true as const,
              result: {
                ...source,
                release: async () =>
                  pendingRelease ? gateRelease() : cleanRelease(),
              },
            }
          : { ok: true as const, result: liveSink([]) },
    };
    const h = harness({
      cwd: directory,
      released,
      borrower: borrower as never,
    });
    const run = await h.broker.run(
      request(
        directory,
        {
          kind: 'copy',
          source: { stream: source.stream },
          sink: { stream: liveSink([]).stream },
        } as never,
        { waitMs: 500 },
      ),
    );
    if (!run.ok) throw run.error;
    const id = run.value.operation.operationId;
    for (let i = 0; i < 100; i += 1) {
      if (h.broker.status(id)?.terminal !== null) break;
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    const held = h.broker.status(id);
    expect(held?.terminal).toBe('succeeded');
    expect(held?.cleanupComplete).toBe(false);
    expect(released.count).toBe(0);
    const pending = (await h.broker.dispose()).pending;
    expect(pending).toContain('borrow:ep.source');
    expect(released.count).toBe(0);
    pendingRelease = false;
    for (let i = 0; i < 100; i += 1) {
      const status = h.broker.status(id);
      if (status?.cleanupComplete === true) break;
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    expect(h.broker.status(id)?.cleanupComplete).toBe(true);
    expect(released.count).toBe(1);
  });

  it('replaces stale cleanup pending with fresh proof on retry', async () => {
    const directory = await tempDir();
    const bits: number[] = [];
    let proved = false;
    const release = async () =>
      proved
        ? {
            complete: true,
            certainty: 'proved' as const,
            pending: [] as string[],
          }
        : {
            complete: false,
            certainty: 'uncertain' as const,
            pending: ['stale-cleanup'],
          };
    const source: BorrowedFileSource = { ...slowSource(2, 1), release };
    const sink: BorrowedFileSink = { ...liveSink(bits), release };
    const borrower = {
      borrow: async (input: { direction: 'out' | 'in' }) => ({
        ok: true as const,
        result: input.direction === 'out' ? source : sink,
      }),
    };
    const { broker } = harness({ borrower: borrower as never });
    const run = await broker.run(
      request(directory, {
        source: { stream: source.stream },
        sink: { stream: sink.stream },
      }),
    );
    expect(run.ok).toBe(true);
    if (!run.ok) return;
    const id = run.value.operation.operationId;
    const until = Date.now() + 30_000;
    let status = broker.status(id);
    while (
      (status === null || status.terminal === null || status.cleanupComplete) &&
      Date.now() < until
    ) {
      await new Promise((resolve) => setTimeout(resolve, 10));
      status = broker.status(id);
    }
    expect(status?.terminal).toBe('succeeded');
    expect(status?.cleanupComplete).toBe(false);
    proved = true;
    while ((status === null || !status.cleanupComplete) && Date.now() < until) {
      await new Promise((resolve) => setTimeout(resolve, 10));
      status = broker.status(id);
    }
    expect(status?.cleanupComplete).toBe(true);
    expect((await broker.dispose()).pending).toEqual([]);
  });

  it('rechecks the current generation after a held retained lookup', async () => {
    const directory = await tempDir();
    await writeFile(path.join(directory, 'input.bin'), 'held');
    let releaseLookup!: () => void;
    let lookupStarted!: () => void;
    const gate = new Promise<void>((resolve) => {
      releaseLookup = resolve;
    });
    const started = new Promise<void>((resolve) => {
      lookupStarted = resolve;
    });
    let current = 1;
    const harnessed = harness({
      cwd: directory,
      lookup: async () => {
        lookupStarted();
        await gate;
        return null;
      },
      fence: () =>
        current === 1
          ? { ok: true, result: descriptor() }
          : {
              ok: false,
              error: {
                code: 'SESSION_GENERATION_STALE',
                phase: 'admission',
                message: 'stale',
                retryable: false,
                certainty: 'proved',
              },
            },
    });
    const pending = harnessed.broker.run(
      request(directory, {
        source: { path: 'input.bin' },
        sink: { path: 'out.bin' },
      }),
    );
    await started;
    current = 2;
    releaseLookup();
    const result = await pending;
    expect(result.ok).toBe(false);
    if (!result.ok) {
      expect(result.error.code).toBe('SESSION_GENERATION_STALE');
    }
    expect(harnessed.broker.lookup(copyRequestId)).toBeNull();
    await harnessed.broker.dispose();
  });

  it('I44 rejects malformed copy unions before lookup or acquisition on the direct copy seam', async () => {
    let lookups = 0;
    let acquisitions = 0;
    const h = harness({
      lookup: async () => {
        lookups += 1;
        return null;
      },
      acquire: async () => {
        acquisitions += 1;
        throw new Error('unexpected acquisition');
      },
    });
    const stream = slowSource(1, 0).stream;
    for (const source of [{ path: null, stream }, { stream: {} }]) {
      await expect(
        h.broker.run(
          request(process.cwd(), {
            source,
            sink: { path: 'unused-output.bin' },
          } as never),
        ),
      ).resolves.toMatchObject({
        ok: false,
        error: { code: 'ARGUMENT_INVALID' },
      });
    }
    expect(lookups).toBe(0);
    expect(acquisitions).toBe(0);
    expect((await h.broker.dispose()).pending).toEqual([]);
  });
});

describe('copy drain subject source hooks', () => {
  const authority = (
    decisionVersion = 1,
    drainId = 'copy-drain',
    brokerInstance = owner.brokerInstance,
  ) => ({
    identity: {
      installationId: 'installation',
      brokerInstance,
      epoch: 'epoch-1',
      drainId,
      requestId: `r1.1000.${'c'.repeat(32)}`,
    },
    decisionVersion,
  });
  const until = async (predicate: () => boolean, timeoutMs = 30_000) => {
    const deadline = Date.now() + timeoutMs;
    while (!predicate()) {
      if (Date.now() > deadline) throw new Error('condition was not met');
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
  };

  it('captures a held provisional copy target and cancels it by exact identity', async () => {
    const directory = await tempDir();
    await writeFile(path.join(directory, 'input.bin'), 'payload');
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const h = harness({
      cwd: directory,
      admit: async () => {
        await gate;
        return { kind: 'committed', record: record(1), startToken: 't' };
      },
    });
    const run = await h.broker.run(
      request(
        directory,
        { source: { path: 'input.bin' }, sink: { path: 'out.bin' } },
        { waitMs: 0 },
      ),
    );
    expect(run.ok).toBe(true);
    if (!run.ok) return;
    const source = h.broker.drainSource();
    const captured = source.capture();
    expect(captured).toHaveLength(1);
    const target = captured[0]!;
    expect(target).toMatchObject({
      producer: 'copy',
      kind: 'copy',
      operationId: run.value.operation.operationId,
      requestId: copyRequestId,
      owner: { sessionId: owner.sessionId, generation: owner.generation },
      workerIncarnation: null,
    });
    expect(source.observeCaptured(target)).toMatchObject({
      kind: 'observed',
      lifecycleResolved: false,
      terminal: null,
      cleanup: { complete: false, scope: null },
    });
    expect(
      source.observeCaptured({
        ...target,
        owner: { ...target.owner, generation: target.owner.generation + 1 },
      }),
    ).toMatchObject({ kind: 'unavailable', reason: 'identity-mismatch' });
    expect(
      await source.cancelCaptured({ ...target, kind: 'spawn' }, authority()),
    ).toMatchObject({
      kind: 'unavailable',
      error: { code: 'OPERATION_NOT_OWNED', phase: 'drain' },
    });
    expect(
      await source.cancelCaptured(target, authority(1, 'copy-drain', 'other')),
    ).toMatchObject({
      kind: 'unavailable',
      error: { code: 'SESSION_WRONG_BROKER' },
    });
    expect(await source.cancelCaptured(target, authority())).toEqual({
      kind: 'requested',
    });
    expect(await source.cancelCaptured(target, authority())).toEqual({
      kind: 'already-requested',
    });
    expect(
      await source.cancelCaptured(target, authority(2, 'copy-drain')),
    ).toMatchObject({
      kind: 'unavailable',
      error: { code: 'DRAIN_EPOCH_STALE' },
    });
    release();
    const status = await terminal(h.broker, run.value.operation.operationId);
    expect(status.terminal).toBe('cancelled');
    expect((await h.broker.dispose()).pending).toEqual([]);
  });

  it('excludes finalized copy history from capture but keeps an exact completed observation', async () => {
    const directory = await tempDir();
    await writeFile(path.join(directory, 'input.bin'), 'payload');
    const fastLimits = {
      ...limits,
      records: { ...limits.records, completedRetentionMs: 0 },
    };
    const h = harness({ cwd: directory, limits: fastLimits });
    const run = await h.broker.run(
      request(
        directory,
        { source: { path: 'input.bin' }, sink: { path: 'out.bin' } },
        { waitMs: 0, limits: fastLimits },
      ),
    );
    expect(run.ok).toBe(true);
    if (!run.ok) return;
    const source = h.broker.drainSource();
    const target = source
      .capture()
      .find(
        (candidate) =>
          candidate.operationId === run.value.operation.operationId,
      );
    expect(target).toBeDefined();
    const status = await terminal(h.broker, run.value.operation.operationId);
    expect(status.terminal).toBe('succeeded');
    await until(() =>
      source
        .capture()
        .every(
          (candidate) =>
            candidate.operationId !== run.value.operation.operationId,
        ),
    );
    const frozenKey = JSON.stringify(target);
    const retained = source.observeCaptured(target!);
    expect(retained).toMatchObject({
      kind: 'observed',
      lifecycleResolved: true,
      terminal: 'succeeded',
      cleanup: { complete: true, certainty: 'proved', scope: null },
    });
    expect(retained.kind).toBe('observed');
    if (retained.kind === 'observed') {
      expect(JSON.stringify(retained.target)).toBe(frozenKey);
      (retained.cleanup as { complete: boolean }).complete = false;
      (retained.target.owner as { sessionId: string }).sessionId = 'mutated';
    }
    const afterMutation = source.observeCaptured(target!);
    expect(afterMutation).toMatchObject({
      kind: 'observed',
      cleanup: { complete: true, certainty: 'proved', scope: null },
      target: { owner: { sessionId: owner.sessionId } },
    });

    const second = await h.broker.run(
      request(
        directory,
        { source: { path: 'input.bin' }, sink: { path: 'out2.bin' } },
        {
          requestId: `r1.1000.${'b'.repeat(32)}`,
          waitMs: 0,
          limits: fastLimits,
        },
      ),
    );
    expect(second.ok).toBe(true);
    if (!second.ok) return;
    // The zero completed-retention window lets the next run prune the first
    // exact entry; the completed observation must survive it and stay detached.
    expect(h.broker.status(run.value.operation.operationId)).toBeNull();
    const completed = source.observeCaptured(target!);
    expect(completed).toMatchObject({
      kind: 'observed',
      lifecycleResolved: true,
      terminal: 'succeeded',
      cleanup: { complete: true, certainty: 'proved', scope: null },
    });
    expect(completed.kind).toBe('observed');
    if (completed.kind === 'observed') {
      expect(JSON.stringify(completed.target)).toBe(frozenKey);
      (completed.cleanup as { complete: boolean }).complete = false;
      (completed.target.owner as { sessionId: string }).sessionId = 'mutated';
    }
    const afterCompletedMutation = source.observeCaptured(target!);
    expect(afterCompletedMutation).toMatchObject({
      kind: 'observed',
      cleanup: { complete: true, certainty: 'proved', scope: null },
      target: { owner: { sessionId: owner.sessionId } },
    });
    if (afterCompletedMutation.kind === 'observed')
      expect(JSON.stringify(afterCompletedMutation.target)).toBe(frozenKey);
    expect(await source.cancelCaptured(target!, authority())).toEqual({
      kind: 'already-resolved',
    });
    expect(
      source.observeCaptured({
        ...target!,
        requestId: `r1.1000.${'a'.repeat(31)}9`,
      }),
    ).toMatchObject({ kind: 'unavailable', reason: 'identity-mismatch' });
    await terminal(h.broker, second.value.operation.operationId);
    expect((await h.broker.dispose()).pending).toEqual([]);
  });
});

describe('I50 copy error facts', () => {
  it('adds the release cleanup proof to a resolve failure it observed', async () => {
    const directory = await tempDir();
    await writeFile(path.join(directory, 'input.bin'), 'payload');
    const h = harness({ cwd: directory });
    let resolveCalls = 0;
    const broker = createCopyOperationBroker({
      ...h.services,
      admission: {
        ...h.services.admission,
        transition: async (
          _expected: RecordExpectation,
          event: AdmissionEvent,
        ) => {
          if (event.kind === 'resolve') {
            resolveCalls += 1;
            throw new Error('resolve transport lost');
          }
          return {
            kind: 'committed' as const,
            record: record(3),
          };
        },
      },
    });
    const run = await broker.run(
      request(directory, {
        source: { path: 'input.bin' },
        sink: { path: 'out.bin' },
      }),
    );
    expect(run.ok).toBe(true);
    if (!run.ok) return;
    const operation = run.value.operation.operationId;
    await terminal(broker, operation);
    const until = Date.now() + 30_000;
    while (resolveCalls === 0 && Date.now() < until) {
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    expect(resolveCalls).toBeGreaterThan(0);
    const observed = broker.status(operation);
    expect(observed?.nativeError).toMatchObject({
      phase: 'cleanup',
      cleanup: { scope: null, complete: true },
    });
    expect(observed?.nativeError).not.toHaveProperty('drainId');
    // The lost resolve keeps one exact owner reachable, so disposal reports one
    // pending item rather than pretending the durable outcome was proved.
    expect((await broker.dispose()).pending).toHaveLength(1);
  });
});
