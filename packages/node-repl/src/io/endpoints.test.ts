import type { DiagnosticErrorFact } from './diagnostics.js';
import { withSessionHandle } from '../sessions/handles.js';
/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { afterEach, describe, expect, it } from 'vitest';

import type {
  AdmissionCandidate,
  AdmissionDecision,
  AdmissionEvent,
  AdmissionRecord,
  AdmissionService,
  AdmissionSnapshot,
  RecordExpectation,
  TransitionDecision,
} from './admission-types.js';
import type {
  EndpointBinding,
  EndpointIdentityBackend,
  FileCleanupObservation,
  FileEndpointBackend,
  FileSinkCommit,
  FileSinkHandle,
  FileSourceHandle,
} from './endpoint-contract.js';
import { EndpointRegistry } from './endpoints.js';
import type {
  BorrowedFileEndpoint,
  BorrowedFileSource,
} from './endpoint-borrow-contract.js';
import type { EndpointSessionRegistry } from './endpoints.js';
import { createNodeFileEndpointBackend } from './file-backend.js';
import { createDefaultLimits } from './limits.js';
import { openOutputStore } from './output/store.js';
import type { OutputReservation, OutputStore } from './output-contract.js';
import type {
  EndpointDescriptor,
  LimitSet,
  OperationError,
  Owner,
  SessionDescriptor,
  StreamRef,
} from './types.js';
import type {
  EndpointClaimHandle,
  ManagedCapture,
} from '../sessions/managed-operations.js';
import type { SessionResult } from '../sessions/registry.js';

const owner: Owner = {
  hostId: 'host',
  brokerInstance: 'broker',
  sessionId: 'session',
  generation: 1,
};
const handle = 'handle';
const directories: string[] = [];

afterEach(async () => {
  for (const directory of directories.splice(0)) {
    await rm(directory, { recursive: true, force: true }).catch(
      () => undefined,
    );
  }
});

class FakeAdmission implements AdmissionService {
  readonly installationId = 'installation';
  now = 1_000;
  readonly records = new Map<string, AdmissionRecord>();

  retryTimestamp(): number {
    this.now += 1;
    return this.now;
  }

  async admitOrResolve(
    candidate: AdmissionCandidate,
  ): Promise<AdmissionDecision> {
    const existing = this.records.get(candidate.requestId);
    if (existing !== undefined) {
      return { kind: 'retained', record: existing };
    }
    const record: AdmissionRecord = {
      ...candidate,
      version: 1,
      phase: 'admitted',
      requestIdTimestamp: 1_000,
      admittedAt: 1_000,
      lifecycleResolvedAt: null,
      reservationsReleased: false,
    };
    this.records.set(candidate.requestId, record);
    return {
      kind: 'committed',
      record,
      startToken: `token-${candidate.requestId}`,
    };
  }

  async lookup(requestId: string): Promise<AdmissionRecord | null> {
    return this.records.get(requestId) ?? null;
  }

  async transition(
    expected: RecordExpectation,
    event: AdmissionEvent,
  ): Promise<TransitionDecision> {
    const current = this.records.get(expected.requestId);
    if (current === undefined || current.version !== expected.version) {
      return {
        kind: 'rejected',
        error: {
          code: 'REQUEST_CONFLICT',
          phase: 'admission',
          message: 'version mismatch',
          retryable: false,
        },
      };
    }
    const next: AdmissionRecord = {
      ...current,
      version: current.version + 1,
      lookup: event.lookup,
      phase:
        event.kind === 'terminal'
          ? 'terminal'
          : event.kind === 'lost'
            ? 'lost'
            : event.kind === 'dispatch'
              ? 'started'
              : current.phase,
      lifecycleResolvedAt:
        event.kind === 'resolve'
          ? this.retryTimestamp()
          : current.lifecycleResolvedAt,
      reservationsReleased:
        event.kind === 'resolve' ? true : current.reservationsReleased,
    };
    this.records.set(expected.requestId, next);
    return { kind: 'committed', record: next };
  }

  async recover(): Promise<AdmissionSnapshot> {
    return { retryTimestamp: this.now, records: [], reservations: {} };
  }

  async expire(): Promise<number> {
    return 0;
  }

  async close(): Promise<void> {
    return undefined;
  }
}

class FakeSessions implements EndpointSessionRegistry {
  lastClaim: AbortController | null = null;
  releaseCalls = 0;

  constructor(
    private readonly admission: FakeAdmission,
    private readonly effective: LimitSet,
  ) {}

  describe(_handle: string): SessionDescriptor | null {
    const base = withSessionHandle({
      hostId: owner.hostId,
      brokerInstance: owner.brokerInstance,
      sessionId: owner.sessionId,
      generation: owner.generation,
      label: null,
      cwd: process.cwd(),
      envBaselineId: 'env',
      configVersion: 1,
      state: 'open' as const,
      backend: {
        broker: { kind: 'typescript' as const, version: 'test' },
        kernel: { kind: 'node-persistent' as const, nodeVersion: 'v22' },
        native: {
          kind: 'node-reference' as const,
          version: 'test',
          workerIncarnation: 'w1',
          cleanupScope: 'job' as const,
        },
      },
      capabilities: {
        features: {} as SessionDescriptor['capabilities']['features'],
      },
      limits: this.effective,
      activeJobs: 0,
      usage: { rssBytes: null, cpuMs: null, openHandles: null },
      protocolVersion: '1.0',
      createdAt: '2026-01-01T00:00:00.000Z',
      lastActivityAt: '2026-01-01T00:00:00.000Z',
      expiresAt: '2026-01-01T01:00:00.000Z',
    });
    void this.admission;
    return base;
  }

  captureManagedConfiguration(
    _handle: string,
  ):
    | { ok: true; result: ManagedCapture }
    | { ok: false; error: import('./types.js').OperationError } {
    return {
      ok: true,
      result: {
        owner,
        configVersion: 1,
        cwd: process.cwd(),
        env: {},
        limits: this.effective,
      },
    };
  }

  async acquireEndpoint(
    _handle: string,
    endpointId: string,
    requestId: string,
    _resources: { processes: number; streams: number; ptys: number },
  ): Promise<SessionResult<EndpointClaimHandle>> {
    const controller = new AbortController();
    this.lastClaim = controller;
    let held = true;
    return {
      ok: true,
      result: {
        endpointId,
        requestId,
        capture: {
          owner,
          configVersion: 1,
          cwd: process.cwd(),
          env: {},
          limits: this.effective,
        },
        signal: controller.signal,
        release: () => {
          if (!held) return;
          held = false;
          this.releaseCalls += 1;
        },
      },
    };
  }
}

class FakeIdentity implements EndpointIdentityBackend {
  diagnosticNativeEndpoint?: import('./native-diagnostics.js').NativeEndpointDiagnosticProvider['diagnosticNativeEndpoint'];
  private next = 10;
  private now = 1_000;
  readonly released: string[] = [];
  failOpen: import('./types.js').OperationError | null = null;

  clock() {
    return {
      capability: { kind: 'monotonic' as const, suspendAware: true },
      nowMs: () => this.now,
    };
  }

  async open(): Promise<EndpointBinding> {
    if (this.failOpen !== null) throw this.failOpen;
    return { workerIncarnation: 'w1', streamNumber: this.next++ };
  }

  async release(input: { endpointId: string }): Promise<boolean> {
    this.released.push(input.endpointId);
    return true;
  }
}

class FakeFiles implements FileEndpointBackend {
  readonly contents = new Map<string, Buffer>();
  readonly partials = new Map<string, Buffer>();
  deletes = 0;
  closeObservation: FileCleanupObservation = {
    complete: true,
    certainty: 'proved',
    pending: [],
  };
  cleanupObservation: FileCleanupObservation = {
    complete: true,
    certainty: 'proved',
    pending: [],
  };
  cleanupOpenCalls = 0;
  failSourceOpen = false;
  openSourceGate: Promise<void> | null = null;
  ioObservation: FileCleanupObservation = {
    complete: true,
    certainty: 'proved',
    pending: [],
  };
  readonly writeGateBox: { current: Promise<void> | null } = { current: null };
  readonly readGateBox: { current: Promise<void> | null } = { current: null };
  readonly readDeadlineBox: { once: boolean } = { once: false };
  readonly progressBox: {
    current:
      | ((facts: { writtenBytes: number; discardedBytes: number }) => void)
      | null;
  } = { current: null };
  readonly lateProgressBox: { bytes: number | null } = { bytes: null };
  readonly hooks = {
    commitUncertain: false,
    lateCommitted: false,
    commitCalls: 0,
    cancelCalls: 0,
  };

  capabilities() {
    return { fileSource: true, fileSink: true, detail: null };
  }

  async targetIdentity(): Promise<
    import('./endpoint-contract.js').FileHandleIdentity | null
  > {
    return null;
  }

  async cleanupOpen(): Promise<FileCleanupObservation> {
    this.cleanupOpenCalls += 1;
    return this.cleanupObservation;
  }

  async openSource(input: { path: string }): Promise<FileSourceHandle> {
    if (this.openSourceGate !== null) {
      const gate = this.openSourceGate;
      this.openSourceGate = null;
      await gate;
    }
    if (this.failSourceOpen) {
      throw {
        code: 'ENDPOINT_BROKEN',
        phase: 'launch',
        message: 'source open timed out',
        retryable: true,
        certainty: 'uncertain',
      };
    }
    const bytes = this.contents.get(input.path) ?? Buffer.alloc(0);
    const observation = this.closeObservation;
    const readGate = this.readGateBox;
    const deadlineBox = this.readDeadlineBox;
    return {
      path: input.path,
      identity: { kind: 'unknown' },
      async read({ cursor, maxBytes }) {
        if (deadlineBox.once) {
          deadlineBox.once = false;
          throw {
            code: 'DEADLINE_EXPIRED',
            phase: 'read',
            message: 'read deadline elapsed',
            retryable: true,
            certainty: 'proved',
          };
        }
        if (readGate.current !== null) {
          const wait = readGate.current;
          readGate.current = null;
          await wait;
        }
        const slice = bytes.subarray(cursor, cursor + maxBytes);
        return {
          bytes: new Uint8Array(slice),
          eof: cursor + slice.length >= bytes.length,
        };
      },
      async settleIo() {
        return observation;
      },
      async close() {
        return observation;
      },
    };
  }

  async openSink(input: {
    path: string;
    onWriteProgress?: (facts: {
      writtenBytes: number;
      discardedBytes: number;
    }) => void;
  }): Promise<FileSinkHandle> {
    const partialPath = `${input.path}.partial`;
    const chunks: Buffer[] = [];
    let written = 0;
    const observation = this.ioObservation;
    const contents = this.contents;
    const partials = this.partials;
    const gateBox = this.writeGateBox;
    const lateBox = this.lateProgressBox;
    const hooks = this.hooks;
    const progressBox = this.progressBox;
    progressBox.current = input.onWriteProgress ?? null;
    return {
      path: input.path,
      partialPath,
      identity: { kind: 'unknown' },
      async settleIo() {
        return observation;
      },
      async write({ offset, bytes }) {
        if (lateBox.bytes !== null) {
          const late = lateBox.bytes;
          lateBox.bytes = null;
          setTimeout(
            () =>
              progressBox.current?.({ writtenBytes: late, discardedBytes: 0 }),
            0,
          );
          return {
            kind: 'rejected' as const,
            acceptedBytes: 0,
            writtenBytes: 0,
            certainty: 'uncertain' as const,
            error: {
              code: 'NATIVE_ERROR' as const,
              phase: 'write' as const,
              message: 'write timed out',
              retryable: true,
              certainty: 'uncertain' as const,
            },
          };
        }
        if (gateBox.current !== null) {
          const wait = gateBox.current;
          gateBox.current = null;
          await wait;
        }
        chunks.push(Buffer.from(bytes));
        written += bytes.length;
        return {
          kind: 'accepted' as const,
          acceptedBytes: bytes.length,
          writtenBytes: written,
          nextOffset: offset + bytes.length,
          continued: false as const,
        };
      },
      async commit(): Promise<FileSinkCommit> {
        hooks.commitCalls += 1;
        if (hooks.commitUncertain) {
          return {
            committed: false,
            bytes: written,
            partialPath,
            certainty: 'uncertain' as const,
            error: {
              code: 'DEADLINE_EXPIRED' as const,
              phase: 'close' as const,
              message: 'publication observer timed out',
              retryable: false,
              certainty: 'uncertain' as const,
            },
          };
        }
        contents.set(input.path, Buffer.concat(chunks));
        return {
          committed: true,
          bytes: written,
          partialPath: null,
          certainty: 'proved',
          error: null,
        };
      },
      async cancel(): Promise<FileSinkCommit> {
        hooks.cancelCalls += 1;
        if (hooks.lateCommitted) {
          return {
            committed: true,
            bytes: written,
            partialPath: null,
            certainty: 'proved' as const,
            error: null,
          };
        }
        partials.set(partialPath, Buffer.concat(chunks));
        return {
          committed: false,
          bytes: written,
          partialPath,
          certainty: 'proved',
          error: null,
        };
      },
      async close(): Promise<FileCleanupObservation> {
        return observation;
      },
    };
  }
}

function source(path: string): { kind: 'file-source'; path: string } {
  return { kind: 'file-source', path };
}

function sink(
  path: string,
  overwrite?: boolean,
): {
  kind: 'file-sink';
  path: string;
  overwrite?: boolean;
} {
  return {
    kind: 'file-sink',
    path,
    ...(overwrite === undefined ? {} : { overwrite }),
  };
}

async function harness(
  mutateLimits?: (value: LimitSet) => void,
  filesOverride?: FileEndpointBackend,
  wrapStore?: (store: OutputStore) => OutputStore,
  diagnostics?: { error(fact: DiagnosticErrorFact): void },
) {
  const directory = await mkdtemp(join(tmpdir(), 'node-repl-endpoints-'));
  directories.push(directory);
  const effective = createDefaultLimits();
  mutateLimits?.(effective);
  const output = await openOutputStore({
    directory,
    installationId: 'installation',
    hostId: owner.hostId,
    brokerInstance: owner.brokerInstance,
    limits: effective,
    retryTimestamp: () => 1_000,
    backend: 'node-reference',
    version: 'test',
  });
  const admission = new FakeAdmission();
  const files = (filesOverride ?? new FakeFiles()) as FakeFiles;
  const identity = new FakeIdentity();
  const sessions = new FakeSessions(admission, effective);
  const store = wrapStore === undefined ? output : wrapStore(output);
  const registry = new EndpointRegistry({
    ...(diagnostics === undefined ? {} : { diagnostics }),
    registry: sessions,
    admission,
    output: store,
    identity,
    files,
  });
  return {
    registry,
    admission,
    files,
    identity,
    sessions,
    output,
    limits: effective,
    directory,
  };
}

async function waitUntil(
  predicate: () => boolean,
  timeoutMs = 30_000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error('condition was not met in time');
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

interface StoreHooks {
  closeSinks: Array<{ complete: boolean; pending: [] }>;
  releaseFailure: OperationError | null;
}

function hookedStore(real: OutputStore, hooks: StoreHooks): OutputStore {
  const wrap = (reservation: OutputReservation): OutputReservation => ({
    captures: reservation.captures,
    settleAdmission: (decision) => reservation.settleAdmission(decision),
    rollbackUnsubmitted: () => reservation.rollbackUnsubmitted(),
    openSinks: (dispatch, signal) => reservation.openSinks(dispatch, signal),
    closeSinks: async () => ({
      ok: true,
      value: hooks.closeSinks.shift() ?? { complete: true, pending: [] },
    }),
    releaseAfterResolution: async (record) =>
      hooks.releaseFailure === null
        ? reservation.releaseAfterResolution(record)
        : { ok: false, error: hooks.releaseFailure },
  });
  return {
    prepare: (captures) => {
      const prepared = real.prepare(captures);
      return prepared.ok ? { ok: true, value: wrap(prepared.value) } : prepared;
    },
    read: (request) => real.read(request),
    preview: (request) => real.preview(request),
    artifact: (receipt) => real.artifact(receipt),
    readArtifact: (request) => real.readArtifact(request),
    listArtifacts: (request) => real.listArtifacts(request),
    exportArtifact: (request) => real.exportArtifact(request),
    releaseArtifact: (receipt) => real.releaseArtifact(receipt),
    expireArtifacts: () => real.expireArtifacts(),
    expireCaptures: () => real.expireCaptures(),
    close: () => real.close(),
  };
}

function realFiles(identityClock: () => number): FileEndpointBackend {
  return createNodeFileEndpointBackend({ nowMs: identityClock });
}

function asSource(endpoint: BorrowedFileEndpoint): BorrowedFileSource {
  if (endpoint.kind !== 'source') {
    throw new Error('expected a source borrow');
  }
  return endpoint;
}

function requestId(suffix: string): string {
  const hex = Buffer.from(suffix).toString('hex');
  return 'r1.1700000000000.' + hex.padEnd(32, '0').slice(0, 32);
}

describe('file endpoints', () => {
  // DED-02: REQUEST_CLOCK_SKEW applies to every start and endpoint creation
  // before any side effect, through the shared admission precheck.
  it('DED-02 refuses a skewed endpoint request ID before any provisional owner', async () => {
    const h = await harness();
    const skewed = requestId('skewed-endpoint');
    const prechecked: string[] = [];
    let admitted = 0;
    const admit = h.admission.admitOrResolve.bind(h.admission);
    h.admission.admitOrResolve = async (candidate) => {
      admitted++;
      return admit(candidate);
    };
    (h.admission as AdmissionService).precheckFresh = async (id) => {
      prechecked.push(id);
      return {
        code: 'REQUEST_CLOCK_SKEW',
        phase: 'admission',
        message: 'requestId timestamp is too far in the future',
        retryable: true,
      };
    };
    const refused = await h.registry.create({
      session: handle,
      requestId: skewed,
      spec: source(join(h.directory, 'input.bin')),
      consumerMode: 'live',
      waitMs: 1,
    });
    expect(refused.ok).toBe(false);
    if (refused.ok) throw new Error('a skewed request ID was admitted');
    expect(refused.error.code).toBe('REQUEST_CLOCK_SKEW');
    expect(prechecked).toEqual([skewed]);
    // No claim, no admission and no listed endpoint: refused before effects.
    expect(h.sessions.lastClaim).toBe(null);
    expect(admitted).toBe(0);
    expect(h.registry.list(handle)).toEqual([]);
    await h.registry.dispose();
    await h.output.close();
  });

  it('I45 records only public scalar error fields from a malformed failure payload', async () => {
    const facts: DiagnosticErrorFact[] = [];
    const files = new FakeFiles();
    files.openSource = async () => {
      throw {
        code: 'ENDPOINT_BROKEN',
        phase: 'launch',
        message: 'private-message',
        retryable: false,
        nativeCode: 'private-native',
        certainty: 'private-certainty',
        cleanup: { scope: 'private-scope', complete: true },
        partialOutput: {
          retainedBytes: 'private-count',
          artifact: { path: 'private-artifact' },
        },
      };
    };
    const h = await harness(undefined, files, undefined, {
      error: (fact) => facts.push(fact),
    });
    await h.registry.create({
      session: handle,
      requestId: requestId('diag-fields'),
      spec: source(join(h.directory, 'input.bin')),
      consumerMode: 'live',
      waitMs: 100,
    });
    await waitUntil(() => h.sessions.releaseCalls === 1);
    expect(facts).toHaveLength(1);
    expect(Object.keys(facts[0]!).sort()).toEqual([
      'at',
      'code',
      'owner',
      'phase',
      'requestId',
    ]);
    expect(JSON.stringify(facts)).not.toContain('private-');
    await h.registry.dispose();
    await h.output.close();
  });
  it('I45 records distinct write failures while replay adds no event', async () => {
    const facts: DiagnosticErrorFact[] = [];
    const files = new FakeFiles();
    const openSink = files.openSink.bind(files);
    let attempts = 0;
    const repeated: OperationError = {
      code: 'ENDPOINT_BROKEN',
      phase: 'write',
      message: 'private-write-payload',
      retryable: false,
      nativeCode: 109,
      cleanup: { scope: 'job', complete: false },
      partialOutput: { retainedBytes: 2 },
    };
    files.openSink = async (input) => ({
      ...(await openSink(input)),
      write: async () => {
        attempts++;
        return {
          kind: 'rejected',
          acceptedBytes: 0,
          writtenBytes: 0,
          certainty: 'proved',
          error: attempts < 3 ? repeated : { ...repeated, nativeCode: 'EPIPE' },
        };
      },
    });
    const h = await harness(undefined, files, undefined, {
      error: (fact) => facts.push(fact),
    });
    const opened = await h.registry.create({
      session: handle,
      requestId: requestId('diag-writes'),
      spec: sink(join(h.directory, 'sink.bin')),
      waitMs: 100,
    });
    if (!opened.ok) throw opened.error;
    const input = {
      session: handle,
      endpointId: opened.result.endpointId,
      streamNumber: opened.result.streams[0]!.streamNumber,
      direction: 'in' as const,
      writeId: 'write-one',
      offset: 0,
      bytes: Uint8Array.of(1),
    };
    await h.registry.write(input);
    await h.registry.write({ ...input, writeId: 'write-two' });
    await h.registry.write({ ...input, writeId: 'write-three' });
    expect(attempts).toBe(3);
    expect(facts).toHaveLength(3);
    expect(facts.map((fact) => fact.code)).toEqual([
      'ENDPOINT_BROKEN',
      'ENDPOINT_BROKEN',
      'ENDPOINT_BROKEN',
    ]);
    expect(facts.map((fact) => fact.nativeCode)).toEqual([109, 109, 'EPIPE']);
    expect(facts[1]).toMatchObject({
      cleanup: { scope: 'job', complete: false },
      partialOutput: { retainedBytes: 2 },
    });
    await h.registry.write(input);
    await h.registry.write({ ...input, writeId: 'write-two' });
    await h.registry.write({ ...input, writeId: 'write-three' });
    expect(attempts).toBe(3);
    expect(facts).toHaveLength(3);
    await h.registry.dispose();
    await h.output.close();
  });
  it.each([false, true])(
    'I45 records held asynchronous endpoint failure once with observerThrows=%s',
    async (observerThrows) => {
      const facts: DiagnosticErrorFact[] = [];
      let release!: () => void;
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      const files = new FakeFiles();
      files.openSource = async () => {
        await gate;
        throw {
          code: 'ENDPOINT_BROKEN',
          phase: 'launch',
          message: 'private-output-and-path',
          retryable: false,
          certainty: 'uncertain',
          nativeCode: 5,
          extra: 'private-source',
        };
      };
      const h = await harness(undefined, files, undefined, {
        error: (fact) => {
          facts.push(fact);
          if (observerThrows) throw new Error('observer failed');
        },
      });
      const input = {
        session: handle,
        requestId: requestId('diag-async'),
        spec: source(join(h.directory, 'source.bin')),
        waitMs: 0,
      };
      const opened = await h.registry.create(input);
      if (!opened.ok) throw opened.error;
      expect(opened.result.state).toBe('opening');
      expect(facts).toEqual([]);
      release();
      await waitUntil(() => h.sessions.releaseCalls === 1);
      expect(facts).toHaveLength(1);
      expect(facts[0]).toMatchObject({
        code: 'ENDPOINT_BROKEN',
        phase: 'launch',
        requestId: input.requestId,
        owner: { sessionId: owner.sessionId, generation: owner.generation },
        certainty: 'uncertain',
        nativeCode: 5,
      });
      expect(Number.isNaN(Date.parse(facts[0]!.at))).toBe(false);
      expect(JSON.stringify(facts)).not.toContain('private-');
      h.registry.status({
        session: handle,
        endpointId: opened.result.endpointId,
      });
      h.registry.lookup(input.requestId);
      h.registry.list(handle);
      await h.registry.create(input);
      expect(facts).toHaveLength(1);
      expect(h.registry.lookup(input.requestId)?.state).toBe('failed');
      expect((await h.registry.dispose()).pending).toEqual([]);
      await h.output.close();
    },
  );

  it('I45 diagnostics retain identity intent and distinguish granular proof from worker retirement', async () => {
    const { registry, identity, output, directory } = await harness();
    const created = await registry.create({
      session: handle,
      requestId: requestId('diag-identity'),
      spec: source(join(directory, 'observed.bin')),
      consumerMode: 'live',
      waitMs: 100,
    });
    if (!created.ok) throw created.error;
    expect(registry.diagnosticNativeEndpoints()).toEqual({
      available: true,
      value: [
        {
          owner: { sessionId: owner.sessionId, generation: owner.generation },
          endpointId: created.result.endpointId,
          scope: 'identity',
          requested: false,
          proved: false,
        },
      ],
    });
    let completeRelease!: () => void;
    const gate = new Promise<void>((resolve) => {
      completeRelease = resolve;
    });
    let releaseCalls = 0;
    identity.release = async () => {
      releaseCalls++;
      await gate;
      return false;
    };
    const closing = registry.close({
      session: handle,
      endpointId: created.result.endpointId,
    });
    await waitUntil(() => releaseCalls === 1);
    expect(registry.diagnosticNativeEndpoints()).toEqual({
      available: false,
      reason: 'not-instrumented',
    });
    let identityProved = false;
    identity.diagnosticNativeEndpoint = () => ({
      available: true,
      value: { proved: identityProved },
    });
    const requested = registry.diagnosticNativeEndpoints();
    expect(requested).toMatchObject({
      available: true,
      value: [{ requested: true, proved: false }],
    });
    identityProved = true;
    expect(registry.diagnosticNativeEndpoints()).toMatchObject({
      available: true,
      value: [{ requested: true, proved: true }],
    });
    expect(releaseCalls).toBe(1);
    completeRelease();
    const result = await closing;
    expect(result.ok && result.result.closed).toBe(false);
    identity.diagnosticNativeEndpoint = undefined;
    const retained = registry.diagnosticNativeEndpoints();
    expect(retained).toMatchObject({
      available: true,
      value: [{ requested: true, proved: true }],
    });
    if (retained.available)
      Object.assign(retained.value[0]!.owner, { generation: 999 });
    expect(registry.diagnosticNativeEndpoints(owner)).toMatchObject({
      available: true,
      value: [{ owner: { generation: 1 } }],
    });
    expect(
      registry.diagnosticNativeEndpoints({
        sessionId: owner.sessionId,
        generation: 2,
      }),
    ).toEqual({ available: true, value: [] });
    identity.release = async () => true;
    await registry.close({
      session: handle,
      endpointId: created.result.endpointId,
    });
    await output.close();
  });

  it('I45 diagnostics keep a late identity/file opening barrier pending before cleanup waits', async () => {
    const { registry, files, output, directory } = await harness();
    let finishOpen!: () => void;
    files.openSourceGate = new Promise<void>((resolve) => {
      finishOpen = resolve;
    });
    const created = await registry.create({
      session: handle,
      requestId: requestId('diag-opening'),
      spec: source(join(directory, 'opening.bin')),
      consumerMode: 'live',
      waitMs: 0,
    });
    if (!created.ok) throw created.error;
    await waitUntil(
      () => registry.lookup(requestId('diag-opening'))?.streams.length === 1,
    );
    const closing = registry.close({
      session: handle,
      endpointId: created.result.endpointId,
      drainDeadlineMs: 1,
    });
    expect(registry.diagnosticNativeEndpoints()).toMatchObject({
      available: true,
      value: [{ requested: true, proved: false }],
    });
    const first = await closing;
    expect(first.ok && first.result.closed).toBe(false);
    finishOpen();
    await waitUntil(
      () => registry.lookup(requestId('diag-opening'))?.state !== 'opening',
    );
    await registry.close({
      session: handle,
      endpointId: created.result.endpointId,
    });
    expect(registry.diagnosticNativeEndpoints()).toMatchObject({
      available: true,
      value: [{ requested: true, proved: true }],
    });
    await output.close();
  });

  it('I45 diagnostics exclude sink-only retention after proved identity cleanup', async () => {
    const hooks: StoreHooks = {
      closeSinks: Array.from({ length: 500 }, () => ({
        complete: false,
        pending: [] as [],
      })),
      releaseFailure: null,
    };
    const { registry, files, sessions, output, directory } = await harness(
      undefined,
      undefined,
      (store) => hookedStore(store, hooks),
    );
    const path = join(directory, 'retained.bin');
    files.contents.set(path, Buffer.from('data'));
    const created = await registry.create({
      session: handle,
      requestId: requestId('diag-sink'),
      spec: source(path),
      consumerMode: 'retained',
      waitMs: 100,
    });
    if (!created.ok) throw created.error;
    await waitUntil(
      () =>
        (registry.lookup(requestId('diag-sink'))?.retainedRange?.end ?? 0) ===
        4,
    );
    await registry.close({
      session: handle,
      endpointId: created.result.endpointId,
      drainDeadlineMs: 10,
    });
    expect(sessions.releaseCalls).toBe(0);
    expect(registry.diagnosticNativeEndpoints()).toMatchObject({
      available: true,
      value: [{ requested: true, proved: true }],
    });
    hooks.closeSinks = [];
    await registry.close({
      session: handle,
      endpointId: created.result.endpointId,
    });
    await output.close();
  });

  it('spools and replays a real file through the node backend', async () => {
    const { registry, output, directory } = await harness(
      undefined,
      realFiles(() => 1_000),
    );
    const path = join(directory, 'real.bin');
    const payload = Buffer.from('real-file-bytes');
    await writeFile(path, payload);
    const created = await registry.create({
      session: handle,
      requestId: requestId('s'),
      spec: source(path),
      consumerMode: 'retained',
    });
    if (!created.ok) throw created.error;
    await waitUntil(
      () =>
        (registry.lookup(requestId('s'))?.retainedRange?.end ?? 0) ===
        payload.length,
    );
    const stream = registry.lookup(requestId('s'))?.streams[0];
    const read = await registry.read({
      session: handle,
      endpointId: created.result.endpointId,
      streamNumber: stream?.streamNumber ?? 0,
      direction: 'out',
      cursor: 0,
      maxBytes: payload.length,
      decoder: 'utf-8',
    });
    expect(read.ok).toBe(true);
    if (read.ok) {
      expect((read.result as { data: string }).data).toBe(payload.toString());
    }
    const closed = await registry.close({
      session: handle,
      endpointId: created.result.endpointId,
    });
    expect(closed.ok && closed.result.closed).toBe(true);
    expect((await readFile(path)).equals(payload)).toBe(true);
    await output.close();
  });

  it('commits a real sink and keeps the partial on cancel', async () => {
    const { registry, output, directory } = await harness(
      undefined,
      realFiles(() => 1_000),
    );
    const target = join(directory, 'committed.bin');
    const created = await registry.create({
      session: handle,
      requestId: requestId('t'),
      spec: sink(target),
    });
    if (!created.ok) throw created.error;
    await waitUntil(() => registry.lookup(requestId('t'))?.state === 'ready');
    const stream = registry.lookup(requestId('t'))?.streams[0];
    const written = await registry.write({
      session: handle,
      endpointId: created.result.endpointId,
      streamNumber: stream?.streamNumber ?? 0,
      direction: 'in',
      writeId: 'w',
      offset: 0,
      bytes: new Uint8Array(Buffer.from('committed')),
    });
    expect(written.ok).toBe(true);
    const closed = await registry.close({
      session: handle,
      endpointId: created.result.endpointId,
    });
    expect(closed.ok).toBe(true);
    if (closed.ok) expect(closed.result.committed).toBe(true);
    expect((await readFile(target)).toString()).toBe('committed');

    const second = join(directory, 'cancelled.bin');
    const created2 = await registry.create({
      session: handle,
      requestId: requestId('u'),
      spec: sink(second),
    });
    if (!created2.ok) throw created2.error;
    await waitUntil(() => registry.lookup(requestId('u'))?.state === 'ready');
    const stream2 = registry.lookup(requestId('u'))?.streams[0];
    await registry.write({
      session: handle,
      endpointId: created2.result.endpointId,
      streamNumber: stream2?.streamNumber ?? 0,
      direction: 'in',
      writeId: 'w',
      offset: 0,
      bytes: new Uint8Array(Buffer.from('partial')),
    });
    const cancelled = await registry.close({
      session: handle,
      endpointId: created2.result.endpointId,
      disposition: 'discarded',
    });
    expect(cancelled.ok).toBe(true);
    if (!cancelled.ok) return;
    expect(cancelled.result.committed).toBe(false);
    await expect(readFile(second)).rejects.toMatchObject({ code: 'ENOENT' });
    expect(cancelled.result.partialPath).not.toBeNull();
    expect(
      (await readFile(cancelled.result.partialPath as string)).toString(),
    ).toBe('partial');
    await output.close();
  });

  it('spools a retained source from byte zero and replays it', async () => {
    const { registry, files, output } = await harness();
    const payload = Buffer.from('retained-endpoint-bytes\n'.repeat(64));
    files.contents.set('data.bin', payload);
    const created = await registry.create({
      session: handle,
      requestId: requestId('a'),
      spec: source('data.bin'),
      consumerMode: 'retained',
    });
    expect(created.ok).toBe(true);
    if (!created.ok) return;
    const endpointId = created.result.endpointId;
    await waitUntil(() => {
      const descriptor = registry.lookup(requestId('a'));
      return (
        descriptor !== null &&
        descriptor.retainedRange !== null &&
        descriptor.retainedRange.end === payload.length
      );
    });
    const stream = created.result.streams[0];
    expect(stream.operationId).toBeNull();
    expect(stream.endpointId).toBe(endpointId);
    expect(stream.direction).toBe('out');
    const read = await registry.read({
      session: handle,
      endpointId,
      streamNumber: stream.streamNumber,
      direction: 'out',
      cursor: 0,
      maxBytes: payload.length,
      decoder: 'utf-8',
    });
    expect(read.ok).toBe(true);
    if (read.ok) {
      expect((read.result as { data: string }).data).toBe(
        payload.toString('utf8'),
      );
      expect((read.result as { retained: boolean }).retained).toBe(true);
    }
    const closed = await registry.close({ session: handle, endpointId });
    expect(closed.ok).toBe(true);
    if (closed.ok) expect(closed.result.closed).toBe(true);
    const after = await registry.read({
      session: handle,
      endpointId,
      streamNumber: stream.streamNumber,
      direction: 'out',
      cursor: 0,
      maxBytes: payload.length,
      decoder: 'utf-8',
    });
    expect(after.ok).toBe(true);
    await output.close();
  });

  it('refuses a retained read of a live source', async () => {
    const { registry, files, output } = await harness();
    files.contents.set('live.bin', Buffer.from('live'));
    const created = await registry.create({
      session: handle,
      requestId: requestId('b'),
      spec: source('live.bin'),
    });
    expect(created.ok).toBe(true);
    if (!created.ok) return;
    await waitUntil(() => registry.lookup(requestId('b'))?.state === 'ready');
    const stream = registry.lookup(requestId('b'))?.streams[0];
    const read = await registry.read({
      session: handle,
      endpointId: created.result.endpointId,
      streamNumber: stream?.streamNumber ?? 0,
      direction: 'out',
      cursor: 0,
      maxBytes: 16,
      decoder: 'utf-8',
    });
    expect(read).toMatchObject({
      ok: false,
      error: { code: 'OUTPUT_NOT_RETAINED' },
    });
    await registry.dispose();
    await output.close();
  });

  it('refuses a retained consumption mode for a file sink', async () => {
    const { registry, output } = await harness();
    const created = await registry.create({
      session: handle,
      requestId: requestId('retained-sink'),
      spec: sink('retained.bin'),
      consumerMode: 'retained',
    });
    expect(created).toMatchObject({
      ok: false,
      error: { code: 'CONSUMER_MODE_UNSUPPORTED', phase: 'admission' },
    });
    await registry.dispose();
    await output.close();
  });

  it('refuses a write to a file source endpoint', async () => {
    const { registry, files, output } = await harness();
    files.contents.set('write-refused.bin', Buffer.from('data'));
    const created = await registry.create({
      session: handle,
      requestId: requestId('write-refused'),
      spec: source('write-refused.bin'),
      consumerMode: 'live',
    });
    expect(created.ok).toBe(true);
    if (!created.ok) return;
    await waitUntil(
      () => registry.lookup(requestId('write-refused'))?.state === 'ready',
    );
    const stream = registry.lookup(requestId('write-refused'))?.streams[0];
    const write = await registry.write({
      session: handle,
      endpointId: created.result.endpointId,
      streamNumber: stream?.streamNumber ?? 0,
      direction: 'in',
      writeId: 'write-refused-1',
      offset: 0,
      bytes: Uint8Array.from([1]),
    });
    expect(write).toMatchObject({
      ok: false,
      error: { code: 'ENDPOINT_UNSUPPORTED', phase: 'write' },
    });
    await registry.dispose();
    await output.close();
  });

  it('writes exact sink bytes, replays an identical write and commits on close', async () => {
    const { registry, files, output } = await harness();
    const created = await registry.create({
      session: handle,
      requestId: requestId('c'),
      spec: sink('out.bin'),
    });
    expect(created.ok).toBe(true);
    if (!created.ok) return;
    const endpointId = created.result.endpointId;
    await waitUntil(() => registry.lookup(requestId('c'))?.state === 'ready');
    const stream = registry.lookup(requestId('c'))?.streams[0];
    const write = {
      session: handle,
      endpointId,
      streamNumber: stream?.streamNumber ?? 0,
      direction: 'in' as const,
      writeId: 'w1',
      offset: 0,
      bytes: new Uint8Array(Buffer.from('hello')),
    };
    const first = await registry.write(write);
    expect(first.ok).toBe(true);
    if (first.ok) {
      expect(first.result).toMatchObject({ acceptedBytes: 5, replayed: false });
    }
    const replay = await registry.write(write);
    expect(replay.ok).toBe(true);
    if (replay.ok) expect(replay.result).toMatchObject({ replayed: true });
    const conflict = await registry.write({
      ...write,
      bytes: new Uint8Array(Buffer.from('other')),
    });
    expect(conflict).toMatchObject({
      ok: false,
      error: { code: 'REQUEST_CONFLICT' },
    });
    const closed = await registry.close({ session: handle, endpointId });
    expect(closed.ok).toBe(true);
    if (closed.ok) {
      expect(closed.result).toMatchObject({
        closed: true,
        committed: true,
        bytes: 5,
      });
    }
    expect(files.contents.get('out.bin')?.toString('utf8')).toBe('hello');
    await output.close();
  });

  it('keeps a partial user file when a sink is cancelled', async () => {
    const { registry, files, output } = await harness();
    const created = await registry.create({
      session: handle,
      requestId: requestId('d'),
      spec: sink('partial.bin'),
    });
    if (!created.ok) throw created.error;
    const endpointId = created.result.endpointId;
    await waitUntil(() => registry.lookup(requestId('d'))?.state === 'ready');
    const stream = registry.lookup(requestId('d'))?.streams[0];
    await registry.write({
      session: handle,
      endpointId,
      streamNumber: stream?.streamNumber ?? 0,
      direction: 'in',
      writeId: 'w1',
      offset: 0,
      bytes: new Uint8Array(Buffer.from('abc')),
    });
    const closed = await registry.close({
      session: handle,
      endpointId,
      disposition: 'discarded',
    });
    expect(closed.ok).toBe(true);
    if (closed.ok) {
      expect(closed.result).toMatchObject({
        committed: false,
        bytes: 3,
      });
      expect(closed.result.partialPath).toBe('partial.bin.partial');
    }
    expect(files.partials.get('partial.bin.partial')?.toString('utf8')).toBe(
      'abc',
    );
    expect(files.deletes).toBe(0);
    expect(
      (registry.lookup(requestId('d')) as { partialPath?: string | null })
        ?.partialPath,
    ).toBe('partial.bin.partial');
    await output.close();
  });

  it('deduplicates a creation request and conflicts on changed arguments', async () => {
    const { registry, files, output } = await harness();
    files.contents.set('same.bin', Buffer.from('x'));
    const first = await registry.create({
      session: handle,
      requestId: requestId('e'),
      spec: source('same.bin'),
      consumerMode: 'retained',
    });
    if (!first.ok) throw first.error;
    const again = await registry.create({
      session: handle,
      requestId: requestId('e'),
      spec: source('same.bin'),
      consumerMode: 'retained',
    });
    expect(again.ok).toBe(true);
    if (again.ok) {
      expect(again.result.endpointId).toBe(first.result.endpointId);
    }
    const conflict = await registry.create({
      session: handle,
      requestId: requestId('e'),
      spec: source('other.bin'),
      consumerMode: 'retained',
    });
    expect(conflict).toMatchObject({
      ok: false,
      error: { code: 'REQUEST_CONFLICT' },
    });
    await registry.dispose();
    await output.close();
  });

  it('creates an endpoint at zero operation capacity because it uses no operation slot', async () => {
    const { registry, files, output } = await harness((value) => {
      value.operations.activePerSession = 0;
    });
    files.contents.set('budget.bin', Buffer.from('y'));
    const created = await registry.create({
      session: handle,
      requestId: requestId('f'),
      spec: source('budget.bin'),
      consumerMode: 'retained',
    });
    expect(created.ok).toBe(true);
    await registry.dispose();
    await output.close();
  });

  it('cancels on revocation and keeps incomplete cleanup owned', async () => {
    const { registry, files, sessions, output } = await harness();
    files.closeObservation = {
      complete: false,
      certainty: 'uncertain',
      pending: ['handle-1'],
    };
    files.contents.set('revoked.bin', Buffer.from('z'));
    const created = await registry.create({
      session: handle,
      requestId: requestId('g'),
      spec: source('revoked.bin'),
    });
    if (!created.ok) throw created.error;
    await waitUntil(() => registry.lookup(requestId('g'))?.state === 'ready');
    const descriptor = registry.lookup(requestId('g')) as EndpointDescriptor;
    expect(descriptor.state).toBe('ready');
    sessions.lastClaim?.abort({
      code: 'SESSION_RESET',
      phase: 'cleanup',
      message: 'session revoked the endpoint',
      retryable: false,
    });
    await waitUntil(() => {
      const listed = registry.lookup(requestId('g'));
      return listed !== null && listed.state === 'closed';
    });
    const listed = registry.lookup(requestId('g'));
    expect(listed?.state).toBe('closed');
    expect(sessions.releaseCalls).toBe(0);
    expect(registry.lookup(requestId('g'))?.counters.accepted).toBe(0);
    await output.close();
  });

  it('releases capacity when the native identity open fails', async () => {
    const { registry, identity, sessions, files, output } = await harness();
    files.contents.set('denied.bin', Buffer.from('x'));
    identity.failOpen = {
      code: 'FILE_PERMISSION',
      phase: 'launch',
      message: 'permission denied',
      retryable: false,
      certainty: 'proved',
    };
    const created = await registry.create({
      session: handle,
      requestId: requestId('i'),
      spec: source('denied.bin'),
    });
    expect(created.ok).toBe(true);
    await waitUntil(() => {
      const descriptor = registry.lookup(requestId('i'));
      return descriptor !== null && descriptor.state === 'failed';
    });
    await waitUntil(() => sessions.releaseCalls === 1);
    const descriptor = registry.lookup(requestId('i'));
    expect(descriptor?.error?.code).toBe('FILE_PERMISSION');
    await output.close();
  });

  it('reconciles a failed open and keeps capacity while the backend reports pending', async () => {
    const { registry, files, sessions, output } = await harness();
    files.contents.set('race.bin', Buffer.from('x'));
    files.failSourceOpen = true;
    files.cleanupObservation = {
      complete: false,
      certainty: 'uncertain',
      pending: ['late-handle'],
    };
    const created = await registry.create({
      session: handle,
      requestId: requestId('k'),
      spec: source('race.bin'),
    });
    expect(created.ok).toBe(true);
    await waitUntil(() => {
      const descriptor = registry.lookup(requestId('k'));
      return descriptor !== null && descriptor.state === 'failed';
    });
    expect(files.cleanupOpenCalls).toBe(1);
    expect(sessions.releaseCalls).toBe(0);
    await output.close();
  });

  it('returns one endpoint identity for two identical concurrent starts', async () => {
    const { registry, files, output } = await harness();
    files.contents.set('race-create.bin', Buffer.from('r'));
    const input = {
      session: handle,
      requestId: requestId('n'),
      spec: source('race-create.bin'),
    };
    const [left, right] = await Promise.all([
      registry.create(input),
      registry.create(input),
    ]);
    expect(left.ok && right.ok).toBe(true);
    if (!left.ok || !right.ok) return;
    expect(left.result.endpointId).toBe(right.result.endpointId);
    expect(registry.list(handle)).toHaveLength(1);
    await registry.dispose();
    await output.close();
  });

  it('lets a retained request conflict win over a fresh consumer-mode failure', async () => {
    const { registry, admission, output } = await harness();
    const id = requestId('o');
    admission.records.set(id, {
      requestId: id,
      kind: 'endpoint',
      canonicalHash: 'a-different-payload',
      owner,
      workerIncarnation: null,
      configVersion: 1,
      lookup: {
        lookupKind: 'endpoint',
        endpoint: {
          endpointId: 'ep.retained',
          requestId: id,
          owner,
          workerIncarnation: null,
          state: 'closed',
          kind: 'file-sink',
          listenerId: null,
          endpoint: null,
          streams: [],
          consumerMode: null,
          retainedRange: null,
          capture: null,
          createdAt: '2026-01-01T00:00:00.000Z',
          deadlineAt: null,
          counters: {
            accepted: 0,
            written: 0,
            peerRead: null,
            retained: 0,
            discarded: 0,
          },
          error: null,
        },
      },
      reservations: {},
      version: 2,
      phase: 'terminal',
      requestIdTimestamp: 1,
      admittedAt: 1,
      lifecycleResolvedAt: 2,
      reservationsReleased: true,
    });
    const result = await registry.create({
      session: handle,
      requestId: id,
      spec: sink('never.bin'),
      consumerMode: 'retained',
    });
    expect(result).toMatchObject({
      ok: false,
      error: { code: 'REQUEST_CONFLICT' },
    });
    await output.close();
  });

  it('waits for an in-flight open before closing and releasing capacity', async () => {
    const { registry, files, sessions, output } = await harness();
    files.contents.set('slow-open.bin', Buffer.from('s'));
    let release: () => void = () => undefined;
    files.openSourceGate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const created = await registry.create({
      session: handle,
      requestId: requestId('p'),
      spec: source('slow-open.bin'),
      waitMs: 0,
    });
    if (!created.ok) throw created.error;
    const closed = registry.close({
      session: handle,
      endpointId: created.result.endpointId,
    });
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(sessions.releaseCalls).toBe(0);
    release();
    await closed;
    await waitUntil(() => sessions.releaseCalls === 1);
    expect(
      registry.status({
        session: handle,
        endpointId: created.result.endpointId,
      }),
    ).toMatchObject({
      ok: true,
      result: { state: 'closed' },
    });
    await output.close();
  });

  it('treats a changed deadline as a different retained payload', async () => {
    const { registry, files, output } = await harness();
    files.contents.set('deadline.bin', Buffer.from('d'));
    const first = await registry.create({
      session: handle,
      requestId: requestId('r'),
      spec: source('deadline.bin'),
      deadlineMs: 1_000,
    });
    if (!first.ok) throw first.error;
    const conflict = await registry.create({
      session: handle,
      requestId: requestId('r'),
      spec: source('deadline.bin'),
      deadlineMs: 2_000,
    });
    expect(conflict).toMatchObject({
      ok: false,
      error: { code: 'REQUEST_CONFLICT' },
    });
    await registry.dispose();
    await output.close();
  });

  it('reports owner-validated status by endpoint or request ID', async () => {
    const { registry, files, output } = await harness();
    files.contents.set('status.bin', Buffer.from('t'));
    const created = await registry.create({
      session: handle,
      requestId: requestId('q'),
      spec: source('status.bin'),
    });
    if (!created.ok) throw created.error;
    const byId = registry.status({
      session: handle,
      endpointId: created.result.endpointId,
    });
    expect(byId).toMatchObject({
      ok: true,
      result: { endpointId: created.result.endpointId },
    });
    const byRequest = registry.status({
      session: handle,
      requestId: requestId('q'),
    });
    expect(byRequest).toMatchObject({
      ok: true,
      result: { endpointId: created.result.endpointId },
    });
    expect(
      registry.status({ session: handle, endpointId: 'ep.missing' }),
    ).toMatchObject({
      ok: false,
      error: { code: 'ENDPOINT_MISSING' },
    });
    await registry.dispose();
    await output.close();
  });

  it('keeps the claim until capture sink closure is proved', async () => {
    const hooks: StoreHooks = {
      closeSinks: Array.from({ length: 500 }, () => ({
        complete: false,
        pending: [] as [],
      })),
      releaseFailure: null,
    };
    const { registry, output, directory, sessions } = await harness(
      undefined,
      realFiles(() => 1_000),
      (store) => hookedStore(store, hooks),
    );
    const path = join(directory, 'sink-gated.bin');
    await writeFile(path, Buffer.from('gated'));
    const created = await registry.create({
      session: handle,
      requestId: requestId('v'),
      spec: source(path),
      consumerMode: 'retained',
    });
    if (!created.ok) throw created.error;
    await waitUntil(
      () => (registry.lookup(requestId('v'))?.retainedRange?.end ?? 0) === 5,
    );
    const first = await registry.close({
      session: handle,
      endpointId: created.result.endpointId,
      drainDeadlineMs: 30,
    });
    expect(first.ok).toBe(true);
    expect(sessions.releaseCalls).toBe(0);
    expect(registry.lookup(requestId('v'))?.state).toBe('closed');
    hooks.closeSinks = [];
    await registry.close({
      session: handle,
      endpointId: created.result.endpointId,
    });
    await waitUntil(() => sessions.releaseCalls === 1);
    await output.close();
  });

  it('treats a drain-budget expiry as pending cleanup, not a failure', async () => {
    const hooks: StoreHooks = {
      closeSinks: Array.from({ length: 500 }, () => ({
        complete: false,
        pending: [] as [],
      })),
      releaseFailure: null,
    };
    const { registry, output, directory } = await harness(
      undefined,
      realFiles(() => 1_000),
      (store) => hookedStore(store, hooks),
    );
    const path = join(directory, 'expired-budget.bin');
    await writeFile(path, Buffer.from('budget'));
    const created = await registry.create({
      session: handle,
      requestId: requestId('ab'),
      spec: source(path),
      consumerMode: 'retained',
    });
    if (!created.ok) throw created.error;
    await waitUntil(
      () => (registry.lookup(requestId('ab'))?.retainedRange?.end ?? 0) === 6,
    );
    // A zero drain budget expires after the first incomplete sink observation,
    // deterministically, without depending on machine speed.
    const first = await registry.close({
      session: handle,
      endpointId: created.result.endpointId,
      drainDeadlineMs: 0,
    });
    if (!first.ok) throw first.error;
    expect(first.result.closed).toBe(false);
    expect(first.result.state).toBe('closed');
    expect(first.result.pending.length).toBeGreaterThan(0);
    const record = registry.lookup(requestId('ab'));
    expect(record?.state).toBe('closed');
    expect(record?.error).toBeNull();
    hooks.closeSinks = [];
    const second = await registry.close({
      session: handle,
      endpointId: created.result.endpointId,
    });
    if (!second.ok) throw second.error;
    expect(second.result.closed).toBe(true);
    await output.close();
  });

  it('retains the claim when the resolution release is refused', async () => {
    const hooks: StoreHooks = {
      closeSinks: [],
      releaseFailure: {
        code: 'INTERNAL',
        phase: 'cleanup',
        message: 'release refused',
        retryable: true,
        certainty: 'uncertain',
      },
    };
    const { registry, output, directory, sessions } = await harness(
      undefined,
      realFiles(() => 1_000),
      (store) => hookedStore(store, hooks),
    );
    const path = join(directory, 'release-gated.bin');
    await writeFile(path, Buffer.from('released'));
    const created = await registry.create({
      session: handle,
      requestId: requestId('w'),
      spec: source(path),
      consumerMode: 'retained',
    });
    if (!created.ok) throw created.error;
    await waitUntil(
      () => (registry.lookup(requestId('w'))?.retainedRange?.end ?? 0) === 8,
    );
    await registry.close({
      session: handle,
      endpointId: created.result.endpointId,
      drainDeadlineMs: 30,
    });
    expect(sessions.releaseCalls).toBe(0);
    expect(registry.lookup(requestId('w'))?.error?.message).toBe(
      'release refused',
    );
    hooks.releaseFailure = null;
    await registry.close({
      session: handle,
      endpointId: created.result.endpointId,
    });
    await waitUntil(() => sessions.releaseCalls === 1);
    await output.close();
  });

  it('ends a source the owner stopped without adopting a failure', async () => {
    const files = new FakeFiles();
    const { registry, output, directory } = await harness(
      undefined,
      files,
      (store) => hookedStore(store, { closeSinks: [], releaseFailure: null }),
    );
    const path = join(directory, 'owner-stopped.bin');
    let parked: (() => void) | null = null;
    const inRead = new Promise<void>((resolve) => {
      parked = resolve;
    });
    const stopped: FileSourceHandle = {
      path,
      identity: { kind: 'unknown' },
      settleIo: async () => ({
        complete: true,
        certainty: 'proved',
        pending: [],
      }),
      read: async (request) => {
        if (request.cursor === 0) {
          return { bytes: new Uint8Array(Buffer.from('stop')), eof: false };
        }
        parked?.();
        await new Promise<void>((resolve) => {
          if (request.signal.aborted) resolve();
          else
            request.signal.addEventListener('abort', () => resolve(), {
              once: true,
            });
        });
        // A read revoked by the owner's own stop surfaces as an abort.
        throw {
          code: 'SESSION_RESET',
          phase: 'read',
          message: 'the endpoint was revoked',
          retryable: false,
          certainty: 'proved',
        };
      },
      close: async () => ({ complete: true, certainty: 'proved', pending: [] }),
    };
    files.openSource = async () => stopped;
    const created = await registry.create({
      session: handle,
      requestId: requestId('st'),
      spec: source(path),
      consumerMode: 'retained',
    });
    if (!created.ok) throw created.error;
    await waitUntil(
      () => (registry.lookup(requestId('st'))?.retainedRange?.end ?? 0) === 4,
    );
    // The pump is parked inside a read when the owner stops intake.
    await inRead;
    const closed = await registry.close({
      session: handle,
      endpointId: created.result.endpointId,
    });
    if (!closed.ok) throw closed.error;
    expect(closed.result.closed).toBe(true);
    const record = registry.lookup(requestId('st'));
    expect(record?.state).toBe('closed');
    expect(record?.error).toBeNull();
    await output.close();
  });

  it('borrows a live source and resumes at the registry cursor', async () => {
    const { registry, files, output } = await harness();
    files.contents.set('borrow.bin', Buffer.from('abcdefghij'));
    const created = await registry.create({
      session: handle,
      requestId: requestId('x'),
      spec: source('borrow.bin'),
    });
    if (!created.ok) throw created.error;
    await waitUntil(() => registry.lookup(requestId('x'))?.state === 'ready');
    const stream = registry.lookup(requestId('x'))?.streams[0] as StreamRef;
    const borrowed = await registry.borrow({
      session: handle,
      operationId: 'copy.1',
      stream,
      direction: 'out',
    });
    if (!borrowed.ok) throw borrowed.error;
    if (borrowed.result.kind !== 'source')
      throw new Error('expected a source borrow');
    const first = await asSource(borrowed.result).read({
      maxBytes: 4,
      deadlineNativeMs: 30_000,
      signal: new AbortController().signal,
    });
    expect(Buffer.from(first.bytes).toString()).toBe('abcd');
    expect(borrowed.result.offset()).toBe(4);
    const second = await registry.borrow({
      session: handle,
      operationId: 'copy.2',
      stream,
      direction: 'out',
    });
    expect(second).toMatchObject({
      ok: false,
      error: { code: 'CONSUMER_MODE_CONFLICT' },
    });
    const released = await borrowed.result.release({
      deadlineNativeMs: 30_000,
    });
    expect(released.complete).toBe(true);
    const again = await registry.borrow({
      session: handle,
      operationId: 'copy.3',
      stream,
      direction: 'out',
    });
    if (!again.ok) throw again.error;
    if (again.result.kind !== 'source')
      throw new Error('expected a source borrow');
    const next = await asSource(again.result).read({
      maxBytes: 10,
      deadlineNativeMs: 30_000,
      signal: new AbortController().signal,
    });
    expect(Buffer.from(next.bytes).toString()).toBe('efghij');
    await again.result.release({ deadlineNativeMs: 30_000 });
    await registry.dispose();
    await output.close();
  });

  it('refuses a retained source and a concurrent writer borrow', async () => {
    const { registry, files, output } = await harness();
    files.contents.set('retained-borrow.bin', Buffer.from('r'));
    const retained = await registry.create({
      session: handle,
      requestId: requestId('y'),
      spec: source('retained-borrow.bin'),
      consumerMode: 'retained',
    });
    if (!retained.ok) throw retained.error;
    await waitUntil(() => registry.lookup(requestId('y'))?.state === 'ready');
    const retainedStream = registry.lookup(requestId('y'))
      ?.streams[0] as StreamRef;
    const refused = await registry.borrow({
      session: handle,
      operationId: 'copy.4',
      stream: retainedStream,
      direction: 'out',
    });
    expect(refused).toMatchObject({
      ok: false,
      error: { code: 'CONSUMER_MODE_CONFLICT' },
    });
    const created = await registry.create({
      session: handle,
      requestId: requestId('z'),
      spec: sink('busy.bin'),
    });
    if (!created.ok) throw created.error;
    await waitUntil(() => registry.lookup(requestId('z'))?.state === 'ready');
    const stream = registry.lookup(requestId('z'))?.streams[0] as StreamRef;
    let releaseGate: () => void = () => undefined;
    files.writeGateBox.current = new Promise<void>((resolve) => {
      releaseGate = resolve;
    });
    const inFlight = registry.write({
      session: handle,
      endpointId: created.result.endpointId,
      streamNumber: stream.streamNumber,
      direction: 'in',
      writeId: 'w1',
      offset: 0,
      bytes: new Uint8Array(Buffer.from('abc')),
    });
    await new Promise((resolve) => setTimeout(resolve, 10));
    const busy = await registry.borrow({
      session: handle,
      operationId: 'copy.5',
      stream,
      direction: 'in',
    });
    expect(busy).toMatchObject({
      ok: false,
      error: { code: 'CONSUMER_MODE_CONFLICT' },
    });
    releaseGate();
    await inFlight;
    await registry.dispose();
    await output.close();
  });

  it('revokes a borrow when the endpoint owner resets', async () => {
    const { registry, files, sessions, output } = await harness();
    files.contents.set('revoked-borrow.bin', Buffer.from('rr'));
    const created = await registry.create({
      session: handle,
      requestId: requestId('aa'),
      spec: source('revoked-borrow.bin'),
    });
    if (!created.ok) throw created.error;
    await waitUntil(() => registry.lookup(requestId('aa'))?.state === 'ready');
    const stream = registry.lookup(requestId('aa'))?.streams[0] as StreamRef;
    const borrowed = await registry.borrow({
      session: handle,
      operationId: 'copy.6',
      stream,
      direction: 'out',
    });
    if (!borrowed.ok) throw borrowed.error;
    if (borrowed.result.kind !== 'source')
      throw new Error('expected a source borrow');
    expect(borrowed.result.signal.aborted).toBe(false);
    sessions.lastClaim?.abort({
      code: 'SESSION_RESET',
      phase: 'cleanup',
      message: 'owner reset',
      retryable: false,
    });
    await waitUntil(() => borrowed.result.signal.aborted);
    await expect(
      asSource(borrowed.result).read({
        maxBytes: 1,
        deadlineNativeMs: 30_000,
        signal: new AbortController().signal,
      }),
    ).rejects.toMatchObject({ code: 'SESSION_RESET' });
    await output.close();
  });

  it('keeps capacity until a late borrowed write settles on owner close', async () => {
    const { registry, files, sessions, output } = await harness();
    const created = await registry.create({
      session: handle,
      requestId: requestId('ab'),
      spec: sink('late.bin'),
    });
    if (!created.ok) throw created.error;
    await waitUntil(() => registry.lookup(requestId('ab'))?.state === 'ready');
    const stream = registry.lookup(requestId('ab'))?.streams[0] as StreamRef;
    const borrowed = await registry.borrow({
      session: handle,
      operationId: 'copy.7',
      stream,
      direction: 'in',
    });
    if (!borrowed.ok) throw borrowed.error;
    if (borrowed.result.kind !== 'sink')
      throw new Error('expected a sink borrow');
    let releaseGate: () => void = () => undefined;
    files.writeGateBox.current = new Promise<void>((resolve) => {
      releaseGate = resolve;
    });
    const pendingWrite = borrowed.result.write({
      writeId: 'late',
      offset: 0,
      bytes: new Uint8Array(Buffer.from('xyz')),
      deadlineNativeMs: 30_000,
      signal: new AbortController().signal,
    });
    await new Promise((resolve) => setTimeout(resolve, 10));
    await registry.close({
      session: handle,
      endpointId: created.result.endpointId,
      disposition: 'discarded',
      drainDeadlineMs: 30,
    });
    expect(sessions.releaseCalls).toBe(0);
    releaseGate();
    await pendingWrite.catch(() => undefined);
    await borrowed.result.release({ deadlineNativeMs: 30_000 });
    await registry.close({
      session: handle,
      endpointId: created.result.endpointId,
      disposition: 'discarded',
    });
    await waitUntil(() => sessions.releaseCalls === 1);
    await output.close();
  });

  it('borrows a real file and pumps the exact bytes', async () => {
    const { registry, output, directory } = await harness(
      undefined,
      realFiles(() => 1_000),
    );
    const path = join(directory, 'borrow-real.bin');
    const payload = Buffer.from('real-borrow-bytes');
    await writeFile(path, payload);
    const created = await registry.create({
      session: handle,
      requestId: requestId('ac'),
      spec: source(path),
    });
    if (!created.ok) throw created.error;
    await waitUntil(() => registry.lookup(requestId('ac'))?.state === 'ready');
    const stream = registry.lookup(requestId('ac'))?.streams[0] as StreamRef;
    const borrowed = await registry.borrow({
      session: handle,
      operationId: 'copy-real',
      stream,
      direction: 'out',
    });
    if (!borrowed.ok) throw borrowed.error;
    if (borrowed.result.kind !== 'source')
      throw new Error('expected a source borrow');
    const chunks: Buffer[] = [];
    for (;;) {
      const chunk = await asSource(borrowed.result).read({
        maxBytes: 4,
        deadlineNativeMs: 30_000,
        signal: new AbortController().signal,
      });
      chunks.push(Buffer.from(chunk.bytes));
      if (chunk.eof) break;
    }
    expect(Buffer.concat(chunks).equals(payload)).toBe(true);
    expect(borrowed.result.offset()).toBe(payload.length);
    const released = await borrowed.result.release({
      deadlineNativeMs: 30_000,
    });
    expect(released.complete).toBe(true);
    await registry.dispose();
    await output.close();
  });

  it('reports closed only after cleanup and resolution are proved', async () => {
    const hooks: StoreHooks = {
      closeSinks: Array.from({ length: 500 }, () => ({
        complete: false,
        pending: [] as [],
      })),
      releaseFailure: null,
    };
    const { registry, output, directory } = await harness(
      undefined,
      realFiles(() => 1_000),
      (store) => hookedStore(store, hooks),
    );
    const path = join(directory, 'closed-flag.bin');
    await writeFile(path, Buffer.from('flag'));
    const created = await registry.create({
      session: handle,
      requestId: requestId('ad'),
      spec: source(path),
      consumerMode: 'retained',
    });
    if (!created.ok) throw created.error;
    await waitUntil(
      () => (registry.lookup(requestId('ad'))?.retainedRange?.end ?? 0) === 4,
    );
    const first = await registry.close({
      session: handle,
      endpointId: created.result.endpointId,
      drainDeadlineMs: 30,
    });
    if (!first.ok) throw first.error;
    expect(first.result.closed).toBe(false);
    expect(first.result.state).toBe('closed');
    hooks.closeSinks = [];
    const second = await registry.close({
      session: handle,
      endpointId: created.result.endpointId,
    });
    if (!second.ok) throw second.error;
    expect(second.result.closed).toBe(true);
    await output.close();
  });

  it('bounds the open handoff when an opening endpoint is closed', async () => {
    const { registry, files, identity, sessions, output } = await harness();
    files.contents.set('opening.bin', Buffer.from('o'));
    let release: () => void = () => undefined;
    files.openSourceGate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const created = await registry.create({
      session: handle,
      requestId: requestId('ae'),
      spec: source('opening.bin'),
      waitMs: 0,
    });
    if (!created.ok) throw created.error;
    const closed = await registry.close({
      session: handle,
      endpointId: created.result.endpointId,
      drainDeadlineMs: 20,
    });
    if (!closed.ok) throw closed.error;
    expect(closed.result.closed).toBe(false);
    expect(sessions.releaseCalls).toBe(0);
    expect(identity.released).toHaveLength(0);
    release();
    await new Promise((resolve) => setTimeout(resolve, 20));
    const retried = await registry.close({
      session: handle,
      endpointId: created.result.endpointId,
    });
    if (!retried.ok) throw retried.error;
    expect(retried.result.closed).toBe(true);
    await output.close();
  });

  it('does not let a stale release clear a later borrow with the same id', async () => {
    const { registry, files, output } = await harness();
    files.contents.set('stale.bin', Buffer.from('stale'));
    const created = await registry.create({
      session: handle,
      requestId: requestId('af'),
      spec: source('stale.bin'),
    });
    if (!created.ok) throw created.error;
    await waitUntil(() => registry.lookup(requestId('af'))?.state === 'ready');
    const stream = registry.lookup(requestId('af'))?.streams[0] as StreamRef;
    const first = await registry.borrow({
      session: handle,
      operationId: 'copy.stale',
      stream,
      direction: 'out',
    });
    if (!first.ok) throw first.error;
    await first.result.release({ deadlineNativeMs: 30_000 });
    const second = await registry.borrow({
      session: handle,
      operationId: 'copy.stale',
      stream,
      direction: 'out',
    });
    if (!second.ok) throw second.error;
    const stale = await first.result.release({ deadlineNativeMs: 30_000 });
    expect(stale.complete).toBe(true);
    expect(second.result.signal.aborted).toBe(false);
    const chunk = await asSource(second.result).read({
      maxBytes: 5,
      deadlineNativeMs: 30_000,
      signal: new AbortController().signal,
    });
    expect(Buffer.from(chunk.bytes).toString()).toBe('stale');
    await second.result.release({ deadlineNativeMs: 30_000 });
    await registry.dispose();
    await output.close();
  });

  it('refuses concurrent reads on one borrowed source', async () => {
    const { registry, files, output } = await harness();
    files.contents.set('concurrent.bin', Buffer.from('concurrent'));
    const created = await registry.create({
      session: handle,
      requestId: requestId('ag'),
      spec: source('concurrent.bin'),
    });
    if (!created.ok) throw created.error;
    await waitUntil(() => registry.lookup(requestId('ag'))?.state === 'ready');
    const stream = registry.lookup(requestId('ag'))?.streams[0] as StreamRef;
    const borrowed = await registry.borrow({
      session: handle,
      operationId: 'copy.concurrent',
      stream,
      direction: 'out',
    });
    if (!borrowed.ok) throw borrowed.error;
    let release: () => void = () => undefined;
    files.readGateBox.current = new Promise<void>((resolve) => {
      release = resolve;
    });
    const first = asSource(borrowed.result).read({
      maxBytes: 4,
      deadlineNativeMs: 30_000,
      signal: new AbortController().signal,
    });
    await new Promise((resolve) => setTimeout(resolve, 10));
    await expect(
      asSource(borrowed.result).read({
        maxBytes: 4,
        deadlineNativeMs: 30_000,
        signal: new AbortController().signal,
      }),
    ).rejects.toMatchObject({ code: 'CONSUMER_MODE_CONFLICT' });
    release();
    await first;
    await borrowed.result.release({ deadlineNativeMs: 30_000 });
    await registry.dispose();
    await output.close();
  });

  it('projects consumed live-source bytes into the endpoint counters', async () => {
    const { registry, files, output } = await harness();
    files.contents.set('counters.bin', Buffer.from('abcdef'));
    const created = await registry.create({
      session: handle,
      requestId: requestId('ah'),
      spec: source('counters.bin'),
    });
    if (!created.ok) throw created.error;
    await waitUntil(() => registry.lookup(requestId('ah'))?.state === 'ready');
    const stream = registry.lookup(requestId('ah'))?.streams[0] as StreamRef;
    const borrowed = await registry.borrow({
      session: handle,
      operationId: 'copy.counters',
      stream,
      direction: 'out',
    });
    if (!borrowed.ok) throw borrowed.error;
    await asSource(borrowed.result).read({
      maxBytes: 4,
      deadlineNativeMs: 30_000,
      signal: new AbortController().signal,
    });
    const descriptor = registry.lookup(requestId('ah'));
    expect(descriptor?.counters.accepted).toBe(4);
    expect(descriptor?.counters.written).toBe(4);
    await borrowed.result.release({ deadlineNativeMs: 30_000 });
    await registry.dispose();
    await output.close();
  });

  it('rejects a borrow whose stream carries an operation identity', async () => {
    const { registry, files, output } = await harness();
    files.contents.set('mismatch.bin', Buffer.from('m'));
    const created = await registry.create({
      session: handle,
      requestId: requestId('ai'),
      spec: source('mismatch.bin'),
    });
    if (!created.ok) throw created.error;
    await waitUntil(() => registry.lookup(requestId('ai'))?.state === 'ready');
    const stream = registry.lookup(requestId('ai'))?.streams[0] as StreamRef;
    const refused = await registry.borrow({
      session: handle,
      operationId: 'copy.mismatch',
      stream: { ...stream, operationId: 'op.forged' },
      direction: 'out',
    });
    expect(refused).toMatchObject({
      ok: false,
      error: { code: 'CONSUMER_MODE_CONFLICT' },
    });
    await registry.dispose();
    await output.close();
  });

  it('does not advance the borrow cursor for a timed-out read', async () => {
    const { registry, files, output } = await harness();
    files.contents.set('cursor.bin', Buffer.from('abcdefgh'));
    const created = await registry.create({
      session: handle,
      requestId: requestId('aj'),
      spec: source('cursor.bin'),
    });
    if (!created.ok) throw created.error;
    await waitUntil(() => registry.lookup(requestId('aj'))?.state === 'ready');
    const stream = registry.lookup(requestId('aj'))?.streams[0] as StreamRef;
    const borrowed = await registry.borrow({
      session: handle,
      operationId: 'copy.cursor',
      stream,
      direction: 'out',
    });
    if (!borrowed.ok) throw borrowed.error;
    if (borrowed.result.kind !== 'source')
      throw new Error('expected a source borrow');
    files.readDeadlineBox.once = true;
    await expect(
      borrowed.result.read({
        maxBytes: 4,
        deadlineNativeMs: 1_001,
        signal: new AbortController().signal,
      }),
    ).rejects.toMatchObject({ code: 'DEADLINE_EXPIRED' });
    expect(borrowed.result.offset()).toBe(0);
    const retried = await borrowed.result.read({
      maxBytes: 4,
      deadlineNativeMs: 30_000,
      signal: new AbortController().signal,
    });
    expect(Buffer.from(retried.bytes).toString()).toBe('abcd');
    expect(borrowed.result.offset()).toBe(4);
    await borrowed.result.release({ deadlineNativeMs: 30_000 });
    await registry.dispose();
    await output.close();
  });

  it('freezes a borrowed sink offset at release and never inflates an old handle', async () => {
    const { registry, files, output } = await harness();
    const created = await registry.create({
      session: handle,
      requestId: requestId('ak'),
      spec: sink('frozen.bin'),
    });
    if (!created.ok) throw created.error;
    await waitUntil(() => registry.lookup(requestId('ak'))?.state === 'ready');
    const stream = registry.lookup(requestId('ak'))?.streams[0] as StreamRef;
    const borrowed = await registry.borrow({
      session: handle,
      operationId: 'copy.frozen',
      stream,
      direction: 'in',
    });
    if (!borrowed.ok) throw borrowed.error;
    if (borrowed.result.kind !== 'sink')
      throw new Error('expected a sink borrow');
    files.lateProgressBox.bytes = 5;
    const outcome = await borrowed.result.write({
      writeId: 'late',
      offset: 0,
      bytes: new Uint8Array(Buffer.from('abcdef')),
      deadlineNativeMs: 30_000,
      signal: new AbortController().signal,
    });
    expect(outcome.kind).toBe('rejected');
    await waitUntil(
      () => registry.lookup(requestId('ak'))?.counters.accepted === 5,
    );
    const released = await borrowed.result.release({
      deadlineNativeMs: 30_000,
    });
    expect(released.complete).toBe(true);
    expect(borrowed.result.offset()).toBe(5);
    await registry.dispose();
    await output.close();
  });

  it('keeps a released sink borrow offset frozen while the ledger advances', async () => {
    const { registry, output } = await harness();
    const created = await registry.create({
      session: handle,
      requestId: requestId('al'),
      spec: sink('advance.bin'),
    });
    if (!created.ok) throw created.error;
    await waitUntil(() => registry.lookup(requestId('al'))?.state === 'ready');
    const stream = registry.lookup(requestId('al'))?.streams[0] as StreamRef;
    const borrowed = await registry.borrow({
      session: handle,
      operationId: 'copy.advance',
      stream,
      direction: 'in',
    });
    if (!borrowed.ok) throw borrowed.error;
    if (borrowed.result.kind !== 'sink')
      throw new Error('expected a sink borrow');
    const written = await borrowed.result.write({
      writeId: 'first',
      offset: 0,
      bytes: new Uint8Array(Buffer.from('abcdef')),
      deadlineNativeMs: 30_000,
      signal: new AbortController().signal,
    });
    expect(written.kind).toBe('accepted');
    const released = await borrowed.result.release({
      deadlineNativeMs: 30_000,
    });
    expect(released.complete).toBe(true);
    expect(borrowed.result.offset()).toBe(6);
    const direct = await registry.write({
      session: handle,
      endpointId: created.result.endpointId,
      streamNumber: stream.streamNumber,
      direction: 'in',
      writeId: 'after',
      offset: 6,
      bytes: new Uint8Array(Buffer.from('x')),
    });
    expect(direct.ok).toBe(true);
    expect(borrowed.result.offset()).toBe(6);
    const later = await registry.borrow({
      session: handle,
      operationId: 'copy.after',
      stream,
      direction: 'in',
    });
    if (!later.ok) throw later.error;
    if (later.result.kind !== 'sink') throw new Error('expected a sink borrow');
    expect(later.result.offset()).toBe(7);
    await later.result.release({ deadlineNativeMs: 30_000 });
    await registry.dispose();
    await output.close();
  });

  it('recovers a late committed publication after close and keeps the first error', async () => {
    const { registry, files, output } = await harness();
    const created = await registry.create({
      session: handle,
      requestId: requestId('am'),
      spec: sink('late-publish.bin'),
    });
    if (!created.ok) throw created.error;
    await waitUntil(() => registry.lookup(requestId('am'))?.state === 'ready');
    const stream = registry.lookup(requestId('am'))?.streams[0] as StreamRef;
    const written = await registry.write({
      session: handle,
      endpointId: created.result.endpointId,
      streamNumber: stream.streamNumber,
      direction: 'in',
      writeId: 'w1',
      offset: 0,
      bytes: new Uint8Array(Buffer.from('abc')),
    });
    expect(written.ok).toBe(true);
    files.hooks.commitUncertain = true;
    files.hooks.lateCommitted = true;
    const closed = await registry.close({
      session: handle,
      endpointId: created.result.endpointId,
    });
    if (!closed.ok) throw closed.error;
    expect(closed.result.committed).toBe(true);
    expect(closed.result.closed).toBe(true);
    expect(files.hooks.commitCalls).toBe(1);
    expect(files.hooks.cancelCalls).toBe(1);
    const descriptor = registry.lookup(requestId('am'));
    expect(descriptor?.state).toBe('failed');
    expect(descriptor?.error?.code).toBe('DEADLINE_EXPIRED');
    expect((descriptor as { committed?: boolean | null }).committed).toBe(true);
    expect(
      (descriptor as { partialPath?: string | null }).partialPath,
    ).toBeNull();
    await output.close();
  });

  it('retires a fully closed endpoint after completed retention', async () => {
    const { registry, files, output } = await harness((value) => {
      value.records.completedRetentionMs = 0;
    });
    files.contents.set('short.bin', Buffer.from('s'));
    const created = await registry.create({
      session: handle,
      requestId: requestId('j'),
      spec: source('short.bin'),
    });
    if (!created.ok) throw created.error;
    await waitUntil(() => registry.lookup(requestId('j'))?.state === 'ready');
    const closed = await registry.close({
      session: handle,
      endpointId: created.result.endpointId,
    });
    expect(closed.ok).toBe(true);
    expect(registry.list(handle)).toHaveLength(0);
    expect(registry.lookup(requestId('j'))).toBeNull();
    await output.close();
  });

  it('fails an endpoint whose deadline elapses', async () => {
    const { registry, files, output } = await harness();
    files.contents.set('late.bin', Buffer.from('late'));
    const created = await registry.create({
      session: handle,
      requestId: requestId('h'),
      spec: source('late.bin'),
      deadlineMs: 15,
    });
    if (!created.ok) throw created.error;
    await waitUntil(() => {
      const descriptor = registry.lookup(requestId('h'));
      return descriptor !== null && descriptor.state === 'failed';
    });
    const descriptor = registry.lookup(requestId('h'));
    expect(descriptor?.error?.code).toBe('DEADLINE_EXPIRED');
    await registry.dispose();
    await output.close();
  });
});
