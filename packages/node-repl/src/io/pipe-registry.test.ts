import type { DiagnosticErrorFact } from './diagnostics.js';
import { withSessionHandle } from '../sessions/handles.js';
// @vitest-environment node
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';

import { afterEach, describe, expect, it } from 'vitest';

import type {
  AdmissionCandidate,
  AdmissionDecision,
  AdmissionRecord,
  AdmissionService,
  TransitionDecision,
} from './admission-types.js';
import type { CleanupFacts } from './process-contract.js';
import { openOutputStore } from './output/store.js';
import type { OutputStore } from './output-contract.js';
import {
  createPipeEndpointRegistry,
  type PipeSessionRegistry,
} from './pipe-registry.js';
import type {
  DuplexEndpoint,
  PipeAcceptInput,
  PipeCloseObservation,
  PipeConnectionHandle,
  PipeIoWindow,
  PipeListenerHandle,
  PipeOpenInput,
  PipeTransportBackend,
} from './pipe-contract.js';
import { createDefaultLimits } from './limits.js';
import type {
  ByteCounters,
  ConsumerMode,
  EndpointDescriptor,
  Owner,
  SessionDescriptor,
  StreamRef,
} from './types.js';
import type {
  EndpointClaimHandle,
  ListenerClaimHandle,
  ManagedCapture,
} from '../sessions/managed-operations.js';
import type { SessionResult } from '../sessions/registry.js';

const owner: Owner = {
  hostId: 'h',
  brokerInstance: 'b',
  sessionId: 's',
  generation: 1,
};
const limits = createDefaultLimits();
const dirs: string[] = [];

afterEach(async () => {
  for (const directory of dirs.splice(0)) {
    await rm(directory, { recursive: true, force: true }).catch(
      () => undefined,
    );
  }
});

const clean = (): CleanupFacts => ({
  scope: 'job',
  complete: true,
  certainty: 'proved',
  pending: [],
});

const unproved = (tag: string): CleanupFacts => ({
  scope: 'job',
  complete: false,
  certainty: 'uncertain',
  pending: [tag],
});

function descriptor(): SessionDescriptor {
  return withSessionHandle({
    hostId: owner.hostId,
    brokerInstance: owner.brokerInstance,
    sessionId: owner.sessionId,
    generation: owner.generation,
    label: null,
    cwd: '/work',
    envBaselineId: 'env',
    configVersion: 1,
    state: 'open',
    backend: {
      broker: { kind: 'typescript', version: 't' },
      kernel: { kind: 'node-persistent', nodeVersion: 'v22' },
      native: {
        kind: 'node-reference',
        version: 't',
        workerIncarnation: 'w1',
        cleanupScope: 'job',
      },
    },
    capabilities: {
      features: {} as SessionDescriptor['capabilities']['features'],
    },
    limits,
    activeJobs: 0,
    usage: { rssBytes: null, cpuMs: null, openHandles: null },
    protocolVersion: '1.0',
    createdAt: '2026-01-01T00:00:00.000Z',
    lastActivityAt: '2026-01-01T00:00:00.000Z',
    expiresAt: '2026-01-01T01:00:00.000Z',
  });
}

class FakeAdmission implements AdmissionService {
  readonly installationId = 'installation';
  now = 1_000;
  readonly records = new Map<string, AdmissionRecord>();
  readonly transitions: string[] = [];
  uncertainOnce = false;
  terminalGate: Promise<void> | null = null;
  lookupGate: Promise<void> | null = null;
  lastCandidate: AdmissionCandidate | null = null;

  retryTimestamp(): number {
    this.now += 1;
    return this.now;
  }

  async admitOrResolve(
    candidate: AdmissionCandidate,
  ): Promise<AdmissionDecision> {
    if (this.uncertainOnce) {
      this.uncertainOnce = false;
      this.lastCandidate = candidate;
      return {
        kind: 'uncertain',
        record: null,
        error: {
          code: 'INTERNAL',
          phase: 'admission',
          message: 'journal outcome unknown',
          retryable: false,
          certainty: 'uncertain',
        },
      };
    }
    const existing = this.records.get(candidate.requestId);
    if (existing !== undefined) return { kind: 'retained', record: existing };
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
      startToken: `t-${candidate.requestId}`,
    };
  }

  async lookup(requestId: string): Promise<AdmissionRecord | null> {
    if (this.lookupGate !== null) await this.lookupGate;
    return this.records.get(requestId) ?? null;
  }

  reveal(override: Partial<AdmissionRecord> = {}): void {
    const candidate = this.lastCandidate;
    if (candidate === null) return;
    this.records.set(candidate.requestId, {
      ...candidate,
      version: 1,
      phase: 'admitted',
      requestIdTimestamp: 1_000,
      admittedAt: 1_000,
      lifecycleResolvedAt: null,
      reservationsReleased: false,
      ...override,
    });
  }

  async transition(
    expected: { requestId: string; version: number },
    event: { kind: string; lookup: unknown },
  ): Promise<TransitionDecision> {
    this.transitions.push(event.kind);
    if (event.kind === 'terminal' && this.terminalGate !== null) {
      await this.terminalGate;
    }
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
      lookup: event.lookup as AdmissionRecord['lookup'],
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

  async recover() {
    return { retryTimestamp: this.now, records: [], reservations: {} };
  }

  async expire(): ReturnType<AdmissionService['expire']> {
    return Promise.resolve(0);
  }

  async close(): Promise<void> {}
}

interface ClaimRecorder {
  released: number;
  aborted: boolean;
  resources: Array<{
    processes: number;
    streams: number;
    ptys: number;
    listeners?: number;
  }>;
  signals: AbortController[];
}

class FakeSessions implements PipeSessionRegistry {
  readonly recorder: ClaimRecorder = {
    released: 0,
    aborted: false,
    resources: [],
    signals: [],
  };

  describe(handle = 's'): SessionDescriptor | null {
    return {
      ...descriptor(),
      sessionId: handle === 'other' ? 'other-session' : 's',
    };
  }

  captureManagedConfiguration(): { ok: true; result: ManagedCapture } {
    return {
      ok: true,
      result: {
        owner,
        configVersion: 1,
        cwd: '/work',
        env: {},
        limits,
      },
    };
  }

  async acquireManagedListener(
    _handle: string,
    listenerId: string,
    requestId: string,
    resources: {
      processes: number;
      streams: number;
      ptys: number;
      listeners?: number;
    },
  ): Promise<SessionResult<ListenerClaimHandle>> {
    this.recorder.resources.push(resources);
    return { ok: true, result: this.claim(listenerId, requestId) };
  }

  async acquireEndpoint(
    _handle: string,
    endpointId: string,
    requestId: string,
    resources: { processes: number; streams: number; ptys: number },
  ): Promise<SessionResult<EndpointClaimHandle>> {
    this.recorder.resources.push(resources);
    return { ok: true, result: this.claim(endpointId, requestId) };
  }

  private claim(id: string, requestId: string): EndpointClaimHandle {
    const controller = new AbortController();
    this.recorder.signals.push(controller);
    let held = true;
    return {
      endpointId: id,
      requestId,
      capture: {
        owner,
        configVersion: 1,
        cwd: '/work',
        env: {},
        limits,
      },
      signal: controller.signal,
      release: () => {
        if (!held) return;
        held = false;
        this.recorder.released += 1;
      },
    };
  }
}

class FakeConnectionHandle implements PipeConnectionHandle {
  readonly workerIncarnation = 'w1';
  readonly streamNumber: number;
  readonly halfClose = 'unsupported' as const;
  readonly outputBounds = {
    producerBufferedBytes: 8_192,
    maxBatchBytes: 65_536,
  };
  peer: string | null = null;
  bytes = Buffer.alloc(0);
  written = 0;
  readonly closeScript: PipeCloseObservation[] = [];
  readonly settleScript: CleanupFacts[] = [];
  writeScript: Array<() => Awaited<ReturnType<PipeConnectionHandle['write']>>> =
    [];
  readScript: Array<() => Awaited<ReturnType<PipeConnectionHandle['read']>>> =
    [];
  closeCalls = 0;
  closeGate: Promise<void> | null = null;
  settleGate: Promise<void> | null = null;
  private readOffset = 0;

  constructor(
    readonly endpointId: string,
    readonly listenerId: string | null,
    streamNumber: number,
  ) {
    this.streamNumber = streamNumber;
  }

  counters(direction: 'out' | 'in' = 'out'): ByteCounters {
    if (direction === 'in') {
      return {
        accepted: this.written,
        written: this.written,
        peerRead: null,
        retained: 0,
        discarded: 0,
      };
    }
    return {
      accepted: this.readOffset,
      written: this.readOffset,
      peerRead: null,
      retained: 0,
      discarded: 0,
    };
  }

  offset(direction: 'out' | 'in' = 'out'): number {
    return direction === 'in' ? this.written : this.readOffset;
  }

  async read(input: PipeIoWindow & { cursor: number; maxBytes: number }) {
    const scripted = this.readScript.shift();
    if (scripted !== undefined) return scripted();
    const slice = this.bytes.subarray(
      input.cursor,
      input.cursor + input.maxBytes,
    );
    this.readOffset = input.cursor + slice.length;
    return {
      bytes: new Uint8Array(slice),
      eof: input.cursor + slice.length >= this.bytes.length,
    };
  }

  async write(input: PipeIoWindow & { offset: number; bytes: Uint8Array }) {
    const scripted = this.writeScript.shift();
    if (scripted !== undefined) return scripted();
    this.written += input.bytes.byteLength;
    return {
      kind: 'accepted' as const,
      acceptedBytes: input.bytes.byteLength,
      writtenBytes: input.offset + input.bytes.byteLength,
      nextOffset: input.offset + input.bytes.byteLength,
      continued: false as const,
    };
  }

  async settleIo(): Promise<CleanupFacts> {
    if (this.settleGate !== null) await this.settleGate;
    return this.settleScript.shift() ?? clean();
  }

  async close(input: {
    direction?: 'out' | 'in';
    deadlineNativeMs: number;
  }): Promise<PipeCloseObservation> {
    this.closeCalls += 1;
    if (this.closeGate !== null) await this.closeGate;
    const scripted = this.closeScript.shift();
    if (scripted !== undefined) return scripted;
    return {
      scope: 'job',
      complete: true,
      certainty: 'proved',
      pending: [],
      closedDirections:
        input.direction === undefined ? ['out', 'in'] : [input.direction],
      disposition: 'drained',
      discarded: [],
    };
  }
}

class FakeListenerHandle implements PipeListenerHandle {
  readonly workerIncarnation = 'w1';
  readonly resolved = {
    kind: 'windows-pipe' as const,
    path: '\\\\.\\pipe\\test',
  };
  closeCalls = 0;
  closeGate: Promise<void> | null = null;
  closeScript: CleanupFacts[] = [];

  constructor(
    readonly endpointId: string,
    readonly listenerId: string,
    readonly consumerMode: ConsumerMode,
    readonly maxConnections: number,
  ) {}

  async close(): Promise<CleanupFacts> {
    this.closeCalls += 1;
    if (this.closeGate !== null) await this.closeGate;
    return this.closeScript.shift() ?? clean();
  }
}

class FakeTransport implements PipeTransportBackend {
  diagnosticNativeEndpoint?: import('./native-diagnostics.js').NativeEndpointDiagnosticProvider['diagnosticNativeEndpoint'];
  capabilityOverride: {
    listen: boolean;
    connect: boolean;
    detail: string | null;
  } | null = null;
  readonly capabilities = () => ({
    listen: this.capabilityOverride?.listen ?? true,
    connect: this.capabilityOverride?.connect ?? true,
    halfClose: false as const,
    bytePath: 'node-reference' as const,
    detail: this.capabilityOverride?.detail ?? null,
  });
  readonly clock = () => ({
    capability: { kind: 'monotonic' as const, suspendAware: true },
    nowMs: () => this.now,
  });
  now = 1_000;
  stream = 10;
  listenCalls = 0;
  listenEndpoint: PipeOpenInput['endpoint'] | null = null;
  acceptCalls = 0;
  connectCalls = 0;
  cleanupCalls: string[] = [];
  listenGate: Promise<void> | null = null;
  acceptGate: Promise<void> | null = null;
  failConnect = false;
  cleanupScript: CleanupFacts[] = [];
  readonly connections: FakeConnectionHandle[] = [];
  readonly listeners: FakeListenerHandle[] = [];
  listenMode: ConsumerMode = 'live';
  nextBytes: Buffer = Buffer.alloc(0);
  onConnection: ((handle: FakeConnectionHandle) => void) | null = null;

  async listen(
    input: PipeOpenInput & { listenerId: string; maxConnections: number },
  ): Promise<PipeListenerHandle | PipeConnectionHandle> {
    this.listenCalls += 1;
    this.listenEndpoint = input.endpoint;
    this.listenMode = input.consumerMode;
    // A one-way endpoint answers with its single connection handle.
    if (input.endpoint.kind === 'fifo') {
      if (this.listenGate !== null) await this.listenGate;
      const oneWay = new FakeConnectionHandle(
        input.endpointId,
        null,
        this.stream++,
      );
      this.connections.push(oneWay);
      return oneWay;
    }
    if (this.listenGate !== null) await this.listenGate;
    const handle = new FakeListenerHandle(
      input.endpointId,
      input.listenerId,
      input.consumerMode,
      input.maxConnections,
    );
    this.listeners.push(handle);
    return handle;
  }

  async accept(input: PipeAcceptInput): Promise<PipeConnectionHandle> {
    this.acceptCalls += 1;
    if (this.acceptGate !== null) await this.acceptGate;
    const handle = new FakeConnectionHandle(
      input.endpointId,
      input.listenerId,
      this.stream++,
    );
    handle.bytes = this.nextBytes;
    this.nextBytes = Buffer.alloc(0);
    this.connections.push(handle);
    this.onConnection?.(handle);
    return handle;
  }

  async connect(input: PipeOpenInput): Promise<PipeConnectionHandle> {
    this.connectCalls += 1;
    if (this.failConnect) throw new Error('connect failed');
    const handle = new FakeConnectionHandle(
      input.endpointId,
      null,
      this.stream++,
    );
    handle.bytes = this.nextBytes;
    this.nextBytes = Buffer.alloc(0);
    this.connections.push(handle);
    this.onConnection?.(handle);
    return handle;
  }

  async cleanupOpen(input: { endpointId: string }): Promise<CleanupFacts> {
    this.cleanupCalls.push(input.endpointId);
    return this.cleanupScript.shift() ?? clean();
  }
}

async function harness(
  options: {
    diagnostics?: { error(fact: DiagnosticErrorFact): void };
    closedSinks?: boolean[];
    capture?: {
      finalizeGate?: Promise<void>;
      failFinalizeScript?: boolean[];
      releaseScript?: boolean[];
    };
    hostDuplexKind?: 'windows-pipe' | 'unix-socket';
  } = {},
) {
  const directory = await mkdtemp(
    path.join(tmpdir(), 'node-repl-pipe-registry-'),
  );
  dirs.push(directory);
  let output = await openOutputStore({
    directory,
    installationId: 'installation',
    hostId: owner.hostId,
    brokerInstance: owner.brokerInstance,
    limits,
    retryTimestamp: () => 1_000,
    backend: 'node-reference',
    version: 'test',
  });
  const captureStats = { finalizeCalls: 0, releaseCalls: 0 };
  if (options.closedSinks !== undefined || options.capture !== undefined) {
    const script = options.closedSinks;
    const captureOptions = options.capture;
    const base = output;
    output = {
      ...base,
      prepare: (captures) => {
        const prepared = base.prepare(captures);
        if (!prepared.ok) return prepared;
        const value = prepared.value;
        const forwarded =
          captureOptions === undefined
            ? value
            : {
                captures: value.captures.map(
                  (capture) =>
                    new Proxy(capture, {
                      get: (target, property) => {
                        if (property === 'finalizeSinks') {
                          return async () => {
                            captureStats.finalizeCalls += 1;
                            if (captureOptions.finalizeGate !== undefined) {
                              await captureOptions.finalizeGate;
                            }
                            const failures = captureOptions.failFinalizeScript;
                            if (
                              failures !== undefined &&
                              failures.length > 0 &&
                              failures.shift() === true
                            ) {
                              return {
                                ok: false as const,
                                error: {
                                  code: 'INTERNAL' as const,
                                  phase: 'cleanup' as const,
                                  message: 'finalize refused',
                                  retryable: true,
                                },
                              };
                            }
                            return target.finalizeSinks();
                          };
                        }
                        const found = Reflect.get(target, property, target);
                        return typeof found === 'function'
                          ? found.bind(target)
                          : found;
                      },
                    }),
                ),
                settleAdmission: (
                  decision: Parameters<typeof value.settleAdmission>[0],
                ) => value.settleAdmission(decision),
                rollbackUnsubmitted: () => value.rollbackUnsubmitted(),
                openSinks: (
                  dispatch: Parameters<typeof value.openSinks>[0],
                  signal: AbortSignal,
                ) => value.openSinks(dispatch, signal),
                closeSinks: () => value.closeSinks(),
                releaseAfterResolution: async (
                  record: Parameters<typeof value.releaseAfterResolution>[0],
                ) => {
                  captureStats.releaseCalls += 1;
                  const releases = captureOptions.releaseScript;
                  if (
                    releases !== undefined &&
                    releases.length > 0 &&
                    releases.shift() === false
                  ) {
                    return {
                      ok: false as const,
                      error: {
                        code: 'INTERNAL' as const,
                        phase: 'cleanup' as const,
                        message: 'release refused',
                        retryable: true,
                      },
                    };
                  }
                  return value.releaseAfterResolution(record);
                },
              };
        return {
          ok: true as const,
          value: {
            ...forwarded,
            ...(script === undefined
              ? {}
              : {
                  closeSinks: async () => ({
                    ok: true as const,
                    value: { complete: script.shift() ?? true, pending: [] },
                  }),
                }),
          },
        };
      },
    } as OutputStore;
  }
  const admission = new FakeAdmission();
  const sessions = new FakeSessions();
  const transport = new FakeTransport();
  const registry = createPipeEndpointRegistry({
    hostDuplexKind: options.hostDuplexKind ?? 'windows-pipe',
    ...(options.diagnostics === undefined
      ? {}
      : { diagnostics: options.diagnostics }),
    registry: sessions,
    admission,
    output,
    transport,
  });
  return {
    registry,
    admission,
    sessions,
    transport,
    output,
    directory,
    captureStats,
  };
}

const endpoint = (name: string): DuplexEndpoint => ({ kind: 'local', name });

const ws = () => new AbortController().signal;

function streamOf(
  descriptor: EndpointDescriptor,
  direction: 'out' | 'in',
): StreamRef {
  const stream = descriptor.streams.find(
    (value) => value.direction === direction,
  );
  if (stream === undefined) throw new Error('missing stream');
  return stream;
}

function requestId(suffix: string): string {
  const hex = Buffer.from(suffix).toString('hex');
  return 'r1.1700000000000.' + hex.padEnd(32, '0').slice(0, 32);
}

async function waitUntil(
  predicate: () => boolean,
  timeoutMs = 30_000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error('condition not met');
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

describe('H4 hostile probes', () => {
  it('frees listener capacity when an accepted connection closes', async () => {
    const { registry } = await harness();
    const listener = await registry.listen({
      session: 's',
      requestId: requestId('h4-cap-listener'),
      endpoint: endpoint('h4-cap'),
      maxConnections: 1,
      waitMs: 100,
    });
    if (!listener.ok) throw listener.error;
    const listenerId = listener.result.listenerId as string;
    const first = await registry.accept({
      session: 's',
      listenerId,
      requestId: requestId('h4-cap-first'),
      waitMs: 100,
    });
    if (!first.ok) throw first.error;
    await registry.closeConnection({
      session: 's',
      endpointId: first.result.endpointId,
    });
    // A closed connection is no longer a connection per listener capacity.
    const second = await registry.accept({
      session: 's',
      listenerId,
      requestId: requestId('h4-cap-second'),
      waitMs: 100,
    });
    expect(second.ok).toBe(true);
  });

  it('does not spend listener capacity on a failed accept', async () => {
    const { registry, transport, sessions } = await harness();
    let fail = true;
    const original = transport.accept.bind(transport);
    transport.accept = async (input) => {
      if (fail) {
        fail = false;
        throw new Error('peer vanished');
      }
      return original(input);
    };
    const listener = await registry.listen({
      session: 's',
      requestId: requestId('h4-fail-listener'),
      endpoint: endpoint('h4-fail'),
      maxConnections: 1,
      waitMs: 100,
    });
    if (!listener.ok) throw listener.error;
    const listenerId = listener.result.listenerId as string;
    const failed = await registry.accept({
      session: 's',
      listenerId,
      requestId: requestId('h4-fail-first'),
      waitMs: 100,
    });
    if (!failed.ok) throw failed.error;
    // The failed open settles and releases exactly once.
    await waitUntil(() => sessions.recorder.released === 1);
    expect(transport.cleanupCalls).toContain(failed.result.endpointId);
    const retried = await registry.accept({
      session: 's',
      listenerId,
      requestId: requestId('h4-fail-second'),
      waitMs: 100,
    });
    expect(retried.ok).toBe(true);
  });

  it('reports an accept that races a listener close and settles it', async () => {
    const { registry, transport } = await harness();
    const listener = await registry.listen({
      session: 's',
      requestId: requestId('h4-race-listener'),
      endpoint: endpoint('h4-race'),
      waitMs: 100,
    });
    if (!listener.ok) throw listener.error;
    const listenerId = listener.result.listenerId as string;
    let release: () => void = () => undefined;
    transport.acceptGate = new Promise<void>((resolve) => {
      release = () => resolve();
    });
    const accepting = registry.accept({
      session: 's',
      listenerId,
      requestId: requestId('h4-race-accept'),
      waitMs: 0,
    });
    const closing = await registry.closeListener({ session: 's', listenerId });
    if (!closing.ok) throw closing.error;
    expect(closing.result.pending).toContain('accept:' + listenerId);
    transport.acceptGate = null;
    release();
    const accepted = await accepting;
    // The admitted accept settles; it is never left hanging by the close.
    expect(accepted.ok || accepted.error.code === 'ENDPOINT_CLOSED').toBe(true);
  });

  it('keeps REQUEST_CONFLICT ahead of ENDPOINT_CLOSED for a retained id', async () => {
    const { registry } = await harness();
    const listener = await registry.listen({
      session: 's',
      requestId: requestId('h4-precedence-listener'),
      endpoint: endpoint('h4-precedence'),
      waitMs: 100,
    });
    if (!listener.ok) throw listener.error;
    const listenerId = listener.result.listenerId as string;
    const accepted = await registry.accept({
      session: 's',
      listenerId,
      requestId: requestId('h4-precedence-accept'),
      waitMs: 100,
    });
    if (!accepted.ok) throw accepted.error;
    await registry.closeListener({ session: 's', listenerId });
    const changed = await registry.accept({
      session: 's',
      listenerId,
      requestId: requestId('h4-precedence-accept'),
      consumerMode: 'retained',
      waitMs: 100,
    });
    expect(changed).toMatchObject({
      ok: false,
      error: { code: 'REQUEST_CONFLICT' },
    });
  });

  it('never reinterprets a foreign explicit endpoint kind', async () => {
    for (const [host, foreign] of [
      ['windows-pipe', 'unix-socket'],
      ['unix-socket', 'windows-pipe'],
    ] as const) {
      const { registry } = await harness({ hostDuplexKind: host });
      const refused = await registry.listen({
        session: 's',
        requestId: requestId('h4-kind-' + host),
        endpoint: {
          kind: foreign,
          path:
            host === 'windows-pipe' ? '/tmp/x.sock' : '\\' + '.' + '\\pipe\\x',
        },
        waitMs: 50,
      });
      expect(refused).toMatchObject({
        ok: false,
        error: { code: 'ENDPOINT_UNSUPPORTED' },
      });
    }
  });

  it('refuses a directional close on a one-way endpoint before dispatch', async () => {
    const { registry } = await harness();
    const oneWay = await registry.listen({
      session: 's',
      requestId: requestId('h4-oneway-close'),
      endpoint: {
        kind: 'fifo',
        path: '\\\\.\\pipe\\h4-oneway-close',
        direction: 'read',
      },
      waitMs: 100,
    });
    if (!oneWay.ok) throw oneWay.error;
    const refused = await registry.closeConnection({
      session: 's',
      endpointId: oneWay.result.endpointId,
      direction: 'out',
    });
    // A one-way endpoint has no second direction to keep: the worker refuses a
    // directional close, so the registry refuses it exactly instead of
    // reporting an unproved teardown that can never be retried into success.
    expect(refused).toMatchObject({
      ok: false,
      error: {
        code: 'ARGUMENT_INVALID',
        message: expect.stringContaining('closes wholly'),
      },
    });
  });

  it('closes one direction of an accepted connection at its listener endpoint', async () => {
    const { registry } = await harness();
    const listener = await registry.listen({
      session: 's',
      requestId: requestId('h4-accept-dir-l'),
      endpoint: endpoint('h4-accept-dir'),
      waitMs: 100,
    });
    if (!listener.ok) throw listener.error;
    const accepted = await registry.accept({
      session: 's',
      listenerId: listener.result.listenerId as string,
      requestId: requestId('h4-accept-dir-a'),
      waitMs: 100,
    });
    if (!accepted.ok) throw accepted.error;
    expect(accepted.result.endpoint).toEqual(listener.result.endpoint);
    const one = await registry.closeConnection({
      session: 's',
      endpointId: accepted.result.endpointId,
      direction: 'in',
    });
    if (!one.ok) throw one.error;
    expect(one.result.closedDirections).toEqual(['in']);
  });

  it('leaves an owner-closed retained connection closed without the aborted read as its error', async () => {
    const { registry, transport } = await harness();
    // The pump read waits until its signal aborts, then reports the revoked wait.
    transport.onConnection = (connection) => {
      connection.read = (input) =>
        new Promise((_, reject) =>
          input.signal.addEventListener(
            'abort',
            () =>
              reject({
                code: 'SESSION_RESET',
                phase: 'read',
                message: 'The pipe wait was revoked.',
                retryable: false,
                certainty: 'proved',
              }),
            { once: true },
          ),
        );
    };
    const listener = await registry.listen({
      session: 's',
      requestId: requestId('h4-owner-close-l'),
      endpoint: endpoint('h4-owner-close'),
      consumerMode: 'retained',
      waitMs: 100,
    });
    if (!listener.ok) throw listener.error;
    const accepted = await registry.accept({
      session: 's',
      listenerId: listener.result.listenerId as string,
      requestId: requestId('h4-owner-close-a'),
      waitMs: 100,
    });
    if (!accepted.ok) throw accepted.error;
    const closed = await registry.closeConnection({
      session: 's',
      endpointId: accepted.result.endpointId,
    });
    if (!closed.ok) throw closed.error;
    expect(registry.lookup(requestId('h4-owner-close-a'))).toMatchObject({
      state: 'closed',
      error: null,
    });
  });

  it('refuses a destructive read of a retained connection', async () => {
    const { registry } = await harness();
    const listener = await registry.listen({
      session: 's',
      requestId: requestId('h4-retained-listener'),
      endpoint: endpoint('h4-retained'),
      consumerMode: 'retained',
      waitMs: 100,
    });
    if (!listener.ok) throw listener.error;
    const accepted = await registry.accept({
      session: 's',
      listenerId: listener.result.listenerId as string,
      requestId: requestId('h4-retained-accept'),
      waitMs: 100,
    });
    if (!accepted.ok) throw accepted.error;
    const readable = accepted.result.streams.find(
      (stream) => stream.direction === 'out',
    )!;
    const refused = await registry.readLive({
      session: 's',
      endpointId: accepted.result.endpointId,
      streamNumber: readable.streamNumber,
      maxBytes: 16,
    });
    expect(refused).toMatchObject({
      ok: false,
      error: { code: 'CONSUMER_MODE_CONFLICT' },
    });
  });
});

describe('pipe endpoint registry', () => {
  // DED-02: REQUEST_CLOCK_SKEW applies to every start and endpoint creation
  // before any side effect, through the shared admission precheck.
  it('DED-02 refuses skewed listen, connect and accept request IDs before any owner', async () => {
    const { registry, admission, sessions, transport, output } =
      await harness();
    const listener = await registry.listen({
      session: 's',
      requestId: requestId('ded02-listener'),
      endpoint: endpoint('ded02-listener'),
      waitMs: 100,
    });
    if (!listener.ok) throw listener.error;
    const baseline = {
      claims: sessions.recorder.resources.length,
      listens: transport.listenCalls,
      connects: transport.connectCalls,
    };
    const skewed = new Set([
      requestId('ded02-listen'),
      requestId('ded02-connect'),
      requestId('ded02-accept'),
    ]);
    const prechecked: string[] = [];
    (admission as AdmissionService).precheckFresh = async (id) => {
      prechecked.push(id);
      return skewed.has(id)
        ? {
            code: 'REQUEST_CLOCK_SKEW',
            phase: 'admission',
            message: 'requestId timestamp is too far in the future',
            retryable: true,
          }
        : null;
    };
    const refusals = [
      await registry.listen({
        session: 's',
        requestId: requestId('ded02-listen'),
        endpoint: endpoint('ded02-listen'),
        waitMs: 1,
      }),
      await registry.connect({
        session: 's',
        requestId: requestId('ded02-connect'),
        endpoint: endpoint('ded02-listener'),
        waitMs: 1,
      }),
      await registry.accept({
        session: 's',
        listenerId: listener.result.listenerId as string,
        requestId: requestId('ded02-accept'),
        waitMs: 1,
      }),
    ];
    expect(
      refusals.map((value) => (value.ok ? 'ok' : value.error.code)),
    ).toEqual([
      'REQUEST_CLOCK_SKEW',
      'REQUEST_CLOCK_SKEW',
      'REQUEST_CLOCK_SKEW',
    ]);
    expect(prechecked).toEqual([...skewed]);
    // No session claim and no transport effect for any refused start.
    expect(sessions.recorder.resources.length).toBe(baseline.claims);
    expect(transport.listenCalls).toBe(baseline.listens);
    expect(transport.connectCalls).toBe(baseline.connects);
    await output.close();
  });

  it('creates a one-way endpoint with listen and attaches with connect', async () => {
    const { registry, transport, output } = await harness();
    const endpoint = {
      kind: 'fifo' as const,
      path: '\\\\' + '.' + '\\\\pipe\\\\one-way',
      direction: 'read' as const,
    };
    const created = await registry.listen({
      session: 's',
      requestId: requestId('one-way-create'),
      endpoint,
      waitMs: 100,
    });
    expect(created.ok).toBe(true);
    expect(transport.listenCalls).toBe(1);
    expect(transport.listenEndpoint).toEqual(endpoint);
    const attached = await registry.connect({
      session: 's',
      requestId: requestId('one-way-attach'),
      endpoint: { ...endpoint, direction: 'write' },
      waitMs: 100,
    });
    expect(attached.ok).toBe(true);
    expect(transport.connectCalls).toBe(1);
    await output.close();
  });

  it('refuses a one-way endpoint with no usable direction or path', async () => {
    const { registry, transport, output } = await harness();
    for (const endpoint of [
      { kind: 'fifo', path: '\\\\' + '.' + '\\\\pipe\\\\x' },
      { kind: 'fifo', path: '', direction: 'read' },
      {
        kind: 'fifo',
        path: '\\\\' + '.' + '\\\\pipe\\\\x',
        direction: 'sideways',
      },
    ]) {
      const refused = await registry.listen({
        session: 's',
        requestId: requestId(
          `one-way-invalid-${endpoint.path.length}-${String(endpoint.direction)}`,
        ),
        endpoint: endpoint as never,
        waitMs: 0,
      });
      expect(refused).toMatchObject({
        ok: false,
        error: { code: 'ARGUMENT_INVALID', phase: 'admission' },
      });
    }
    // A writable-only endpoint has nothing to retain.
    const retained = await registry.listen({
      session: 's',
      requestId: requestId('one-way-retained'),
      endpoint: {
        kind: 'fifo',
        path: '\\\\' + '.' + '\\\\pipe\\\\w',
        direction: 'write',
      },
      consumerMode: 'retained',
      waitMs: 0,
    });
    expect(retained).toMatchObject({
      ok: false,
      error: { code: 'CONSUMER_MODE_UNSUPPORTED' },
    });
    expect(transport.listenCalls).toBe(0);
    await output.close();
  });

  it('takes an explicit host endpoint kind exactly as given', async () => {
    const { registry, transport, output } = await harness();
    const explicit = {
      kind: 'windows-pipe' as const,
      path: '\\' + '.' + '\\pipe\\explicit-host',
    };
    const opened = await registry.listen({
      session: 's',
      requestId: requestId('explicit-host'),
      endpoint: explicit,
      waitMs: 100,
    });
    expect(opened.ok).toBe(true);
    expect(transport.listenCalls).toBe(1);
    // platforms.md:72: the path the client gave is the path that is opened.
    expect(transport.listenEndpoint).toEqual(explicit);
    await output.close();
  });

  it('refuses an explicit endpoint kind this host does not provide', async () => {
    const { registry, transport, output } = await harness({
      hostDuplexKind: 'windows-pipe',
    });
    for (const endpoint of [
      { kind: 'unix-socket' as const, path: '/tmp/foreign.sock' },
      { kind: 'unix-socket' as const, path: '\\' + '.' + '\\pipe\\foreign' },
    ]) {
      const refused = await registry.listen({
        session: 's',
        requestId: requestId('foreign-' + endpoint.path.length),
        endpoint,
        waitMs: 0,
      });
      expect(refused).toMatchObject({
        ok: false,
        error: {
          code: 'ENDPOINT_UNSUPPORTED',
          phase: 'admission',
          message: expect.stringContaining('unix-socket'),
        },
      });
    }
    // A refused explicit kind never reaches the transport.
    expect(transport.listenCalls).toBe(0);
    await output.close();
  });

  it('mirrors the same rule on a host whose explicit kind is a socket', async () => {
    const { registry, transport, output } = await harness({
      hostDuplexKind: 'unix-socket',
    });
    const accepted = await registry.listen({
      session: 's',
      requestId: requestId('socket-host'),
      endpoint: { kind: 'unix-socket', path: '/tmp/host.sock' },
      waitMs: 100,
    });
    expect(accepted.ok).toBe(true);
    expect(transport.listenEndpoint).toEqual({
      kind: 'unix-socket',
      path: '/tmp/host.sock',
    });
    const refused = await registry.connect({
      session: 's',
      requestId: requestId('socket-host-pipe'),
      endpoint: {
        kind: 'windows-pipe',
        path: '\\' + '.' + '\\pipe\\foreign',
      },
      waitMs: 0,
    });
    expect(refused).toMatchObject({
      ok: false,
      error: {
        code: 'ENDPOINT_UNSUPPORTED',
        message: expect.stringContaining('windows-pipe'),
      },
    });
    await output.close();
  });

  it('names the worker denial when pipe admission is refused', async () => {
    const { registry, transport } = await harness();
    transport.capabilityOverride = {
      listen: false,
      connect: false,
      detail: 'the worker hello declares userPipes unsupported',
    };
    const refused = await registry.listen({
      session: 's',
      requestId: requestId('denied-listener'),
      endpoint: endpoint('denied-listener'),
      waitMs: 0,
    });
    expect(refused).toMatchObject({
      ok: false,
      error: {
        code: 'CAPABILITY_UNAVAILABLE',
        message: expect.stringContaining(
          'the worker hello declares userPipes unsupported',
        ),
      },
    });
    expect(transport.listenCalls).toBe(0);
  });

  it('I45 diagnostics do not upgrade an uncertain direction from a later proved opposite close', async () => {
    const { registry, transport, output } = await harness();
    const opened = await registry.connect({
      session: 's',
      requestId: requestId('diag-merged'),
      endpoint: endpoint('diag-merged'),
      waitMs: 100,
    });
    if (!opened.ok) throw opened.error;
    const handle = transport.connections[0]!;
    transport.diagnosticNativeEndpoint = () => ({
      available: true,
      value: { proved: false },
    });
    handle.closeScript.push({
      ...unproved('direction-io'),
      closedDirections: ['in'],
      disposition: 'discarded',
      discarded: [],
    });
    await registry.closeConnection({
      session: 's',
      endpointId: opened.result.endpointId,
      direction: 'in',
    });
    await registry.closeConnection({
      session: 's',
      endpointId: opened.result.endpointId,
      direction: 'out',
    });
    expect(registry.diagnosticNativeEndpoints()).toMatchObject({
      available: true,
      value: [
        { scope: 'in', requested: true, proved: false },
        { scope: 'out', requested: true, proved: true },
      ],
    });
    await registry.closeConnection({
      session: 's',
      endpointId: opened.result.endpointId,
    });
    await output.close();
  });

  it('I45 diagnostics omit admission-only retention that never entered native open', async () => {
    const { registry, transport, admission, output } = await harness();
    admission.uncertainOnce = true;
    const opened = await registry.connect({
      session: 's',
      requestId: requestId('diag-admission'),
      endpoint: endpoint('diag-admission'),
      waitMs: 100,
    });
    if (!opened.ok) throw opened.error;
    expect(transport.connectCalls).toBe(0);
    expect(registry.diagnosticNativeEndpoints()).toEqual({
      available: true,
      value: [],
    });
    let finishLookup!: () => void;
    admission.lookupGate = new Promise<void>((resolve) => {
      finishLookup = resolve;
    });
    const closing = registry.closeConnection({
      session: 's',
      endpointId: opened.result.endpointId,
      drainDeadlineMs: 30_000,
    });
    expect(registry.diagnosticNativeEndpoints()).toEqual({
      available: true,
      value: [],
    });
    finishLookup();
    await closing;
    await output.close();
  });

  it('I45 diagnostics retain only requested directional scope and keep an unproved close across retries', async () => {
    const { registry, transport, output } = await harness();
    const opened = await registry.connect({
      session: 's',
      requestId: requestId('diag-direction'),
      endpoint: endpoint('diag-direction'),
      waitMs: 100,
    });
    if (!opened.ok) throw opened.error;
    const handle = transport.connections[0]!;
    expect(registry.diagnosticNativeEndpoints()).toMatchObject({
      available: true,
      value: [{ scope: 'whole', requested: false, proved: false }],
    });
    let finishClose!: () => void;
    handle.closeGate = new Promise<void>((resolve) => {
      finishClose = resolve;
    });
    handle.closeScript.push({
      ...unproved('direction-io'),
      closedDirections: [],
      disposition: 'discarded',
      discarded: [],
    });
    const closing = registry.closeConnection({
      session: 's',
      endpointId: opened.result.endpointId,
      direction: 'in',
      drainDeadlineMs: 30_000,
    });
    await waitUntil(() => handle.closeCalls === 1);
    expect(registry.diagnosticNativeEndpoints()).toEqual({
      available: false,
      reason: 'not-instrumented',
    });
    transport.diagnosticNativeEndpoint = () => ({
      available: true,
      value: { proved: false },
    });
    expect(registry.diagnosticNativeEndpoints()).toMatchObject({
      available: true,
      value: [{ scope: 'in', requested: true, proved: false }],
    });
    finishClose();
    await closing;
    expect(registry.diagnosticNativeEndpoints()).toMatchObject({
      available: true,
      value: [{ scope: 'in', requested: true, proved: false }],
    });
    handle.closeGate = null;
    await registry.closeConnection({
      session: 's',
      endpointId: opened.result.endpointId,
      direction: 'in',
    });
    const observation = registry.diagnosticNativeEndpoints();
    expect(observation).toMatchObject({
      available: true,
      value: [{ scope: 'in', requested: true, proved: true }],
    });
    if (observation.available) expect(observation.value).toHaveLength(1);
    await registry.closeConnection({
      session: 's',
      endpointId: opened.result.endpointId,
    });
    await output.close();
  });

  it('I45 diagnostics separate native scope proof from residual worker and journal waits', async () => {
    const { registry, transport, admission, sessions, output } =
      await harness();
    const opened = await registry.connect({
      session: 's',
      requestId: requestId('diag-worker'),
      endpoint: endpoint('diag-worker'),
      waitMs: 100,
    });
    if (!opened.ok) throw opened.error;
    const handle = transport.connections[0]!;
    handle.closeScript.push({
      ...unproved('direction-io'),
      closedDirections: [],
      disposition: 'discarded',
      discarded: [],
    });
    transport.diagnosticNativeEndpoint = () => ({
      available: true,
      value: { proved: false },
    });
    await registry.closeConnection({
      session: 's',
      endpointId: opened.result.endpointId,
      direction: 'in',
      drainDeadlineMs: 30_000,
    });
    handle.closeScript.push({
      ...unproved('outer-worker'),
      closedDirections: ['in', 'out'],
      disposition: 'drained',
      discarded: [],
    });
    transport.diagnosticNativeEndpoint = ({ scope }) => ({
      available: true,
      value: { proved: scope === 'whole' },
    });
    await registry.closeConnection({
      session: 's',
      endpointId: opened.result.endpointId,
      drainDeadlineMs: 10,
    });
    expect(sessions.recorder.released).toBe(0);
    transport.diagnosticNativeEndpoint = undefined;
    expect(registry.diagnosticNativeEndpoints()).toMatchObject({
      available: true,
      value: [
        { scope: 'in', requested: true, proved: true },
        { scope: 'whole', requested: true, proved: true },
      ],
    });
    let finishJournal!: () => void;
    admission.terminalGate = new Promise<void>((resolve) => {
      finishJournal = resolve;
    });
    const closing = registry.closeConnection({
      session: 's',
      endpointId: opened.result.endpointId,
      drainDeadlineMs: 30_000,
    });
    await waitUntil(() => handle.closeCalls === 3);
    expect(registry.diagnosticNativeEndpoints()).toMatchObject({
      available: true,
      value: [
        { scope: 'in', requested: true, proved: true },
        { scope: 'whole', requested: true, proved: true },
      ],
    });
    expect(
      registry.diagnosticNativeEndpoints({
        sessionId: owner.sessionId,
        generation: owner.generation + 1,
      }),
    ).toEqual({ available: true, value: [] });
    finishJournal();
    await closing;
    await output.close();
  });

  it('I45 diagnostics mark listener cleanup before its late opening handoff', async () => {
    const { registry, transport, output } = await harness();
    let finishOpen!: () => void;
    transport.listenGate = new Promise<void>((resolve) => {
      finishOpen = resolve;
    });
    const opened = await registry.listen({
      session: 's',
      requestId: requestId('diag-listener'),
      endpoint: endpoint('diag-listener'),
      waitMs: 0,
    });
    if (!opened.ok) throw opened.error;
    await waitUntil(() => transport.listenCalls === 1);
    const closing = registry.closeListener({
      session: 's',
      listenerId: opened.result.listenerId!,
      drainDeadlineMs: 10,
    });
    expect(registry.diagnosticNativeEndpoints()).toMatchObject({
      available: true,
      value: [{ requested: true, proved: false }],
    });
    finishOpen();
    await closing;
    await waitUntil(() => {
      const snapshot = registry.diagnosticNativeEndpoints();
      return snapshot.available && snapshot.value[0]?.proved === true;
    });
    const nativeCalls = transport.listeners[0]!.closeCalls;
    expect(nativeCalls).toBeGreaterThan(0);
    registry.diagnosticNativeEndpoints();
    registry.diagnosticNativeEndpoints();
    expect(transport.listeners[0]!.closeCalls).toBe(nativeCalls);
    await output.close();
  });

  it('deduplicates listen and accept, and conflicts on changed mode', async () => {
    const { registry, transport, sessions } = await harness();
    const first = await registry.listen({
      session: 's',
      requestId: requestId('a'),
      endpoint: endpoint('listen-dupe'),
      waitMs: 100,
    });
    if (!first.ok) throw first.error;
    const again = await registry.listen({
      session: 's',
      requestId: requestId('a'),
      endpoint: endpoint('listen-dupe'),
      waitMs: 100,
    });
    if (!again.ok) throw again.error;
    expect(again.result.endpointId).toBe(first.result.endpointId);
    expect(transport.listenCalls).toBe(1);
    expect(sessions.recorder.resources[0]).toMatchObject({
      listeners: 1,
      streams: 0,
    });

    const accepted = await registry.accept({
      session: 's',
      listenerId: first.result.listenerId as string,
      requestId: requestId('b'),
      waitMs: 100,
    });
    if (!accepted.ok) throw accepted.error;
    const acceptedAgain = await registry.accept({
      session: 's',
      listenerId: first.result.listenerId as string,
      requestId: requestId('b'),
      waitMs: 100,
    });
    if (!acceptedAgain.ok) throw acceptedAgain.error;
    expect(acceptedAgain.result.endpointId).toBe(accepted.result.endpointId);
    expect(transport.acceptCalls).toBe(1);
    const conflict = await registry.listen({
      session: 's',
      requestId: requestId('a'),
      endpoint: endpoint('listen-dupe'),
      consumerMode: 'retained',
      waitMs: 100,
    });
    expect(conflict).toMatchObject({ ok: false });
    if (!conflict.ok)
      expect(['REQUEST_CONFLICT', 'CAPABILITY_UNAVAILABLE']).toContain(
        conflict.error.code,
      );
  });

  // openConnections is the projected capacity occupancy: delivered plus pending
  // accepts; state is the projected listener state the gate reads.
  it('projects listener state and capacity occupancy into the ref the accept gate reads', async () => {
    const { registry } = await harness();
    const listener = await registry.listen({
      session: 's',
      requestId: requestId('ref-listener'),
      endpoint: endpoint('listener-ref'),
      maxConnections: 1,
      waitMs: 100,
    });
    if (!listener.ok) throw listener.error;
    const listenerId = listener.result.listenerId as string;
    // Ready with an empty occupancy count: the first accept is admitted.
    const accepted = await registry.accept({
      session: 's',
      listenerId,
      requestId: requestId('ref-first'),
      waitMs: 100,
    });
    if (!accepted.ok) throw accepted.error;
    // The projected count now meets maxConnections, so a fresh accept is refused
    // before any native accept.
    const full = await registry.accept({
      session: 's',
      listenerId,
      requestId: requestId('ref-full'),
      waitMs: 50,
    });
    expect(full).toMatchObject({
      ok: false,
      error: { code: 'CAPACITY_EXCEEDED' },
    });
    // Closing the listener moves the projected state off ready; a fresh accept
    // sees the state and refuses.
    await registry.closeListener({ session: 's', listenerId });
    const closed = await registry.accept({
      session: 's',
      listenerId,
      requestId: requestId('ref-closed'),
      waitMs: 50,
    });
    expect(closed).toMatchObject({
      ok: false,
      error: { code: 'ENDPOINT_CLOSED' },
    });
  });

  it('keeps delivered connections after listener close and resolves retained accept retry', async () => {
    const { registry, transport } = await harness();
    const listener = await registry.listen({
      session: 's',
      requestId: requestId('c'),
      endpoint: endpoint('close-listener'),
      waitMs: 100,
    });
    if (!listener.ok) throw listener.error;
    const listenerId = listener.result.listenerId as string;
    const accepted = await registry.accept({
      session: 's',
      listenerId,
      requestId: requestId('d'),
      waitMs: 100,
    });
    if (!accepted.ok) throw accepted.error;
    const closed = await registry.closeListener({ session: 's', listenerId });
    if (!closed.ok) throw closed.error;
    expect(closed.result.closed).toBe(true);
    const fresh = await registry.accept({
      session: 's',
      listenerId,
      requestId: requestId('e'),
      waitMs: 50,
    });
    expect(fresh).toMatchObject({
      ok: false,
      error: { code: 'ENDPOINT_CLOSED' },
    });
    const retry = await registry.accept({
      session: 's',
      listenerId,
      requestId: requestId('d'),
      waitMs: 50,
    });
    if (!retry.ok) throw retry.error;
    expect(retry.result.endpointId).toBe(accepted.result.endpointId);
    expect(transport.acceptCalls).toBe(1);
    expect(
      (
        await registry.status({
          session: 's',
          endpointId: accepted.result.endpointId,
        })
      ).ok,
    ).toBe(true);
  });

  it('closes one direction logically while the other remains writable', async () => {
    const { registry, transport, sessions } = await harness();
    const connected = await registry.connect({
      session: 's',
      requestId: requestId('f'),
      endpoint: endpoint('direction'),
      waitMs: 100,
    });
    if (!connected.ok) throw connected.error;
    const handle = transport.connections[0] as FakeConnectionHandle;
    const one = await registry.closeConnection({
      session: 's',
      endpointId: connected.result.endpointId,
      direction: 'out',
    });
    if (!one.ok) throw one.error;
    expect(one.result.closedDirections).toEqual(['out']);
    expect(one.result.complete).toBe(true);
    expect(sessions.recorder.released).toBe(0);
    const write = await registry.write({
      session: 's',
      endpointId: connected.result.endpointId,
      streamNumber: streamOf(connected.result, 'in').streamNumber,
      direction: 'in',
      writeId: 'w1',
      offset: 0,
      bytes: Uint8Array.from([1, 2]),
    });
    expect(write.ok).toBe(true);
    expect(handle.closeCalls).toBe(1);
    const both = await registry.closeConnection({
      session: 's',
      endpointId: connected.result.endpointId,
    });
    if (!both.ok) throw both.error;
    expect([...both.result.closedDirections].sort()).toEqual(['in', 'out']);
    expect(sessions.recorder.released).toBe(1);
  });

  it('holds the claim while native close is unproved and releases once after retry', async () => {
    const { registry, transport, sessions } = await harness();
    const connected = await registry.connect({
      session: 's',
      requestId: requestId('g'),
      endpoint: endpoint('pending-close'),
      waitMs: 100,
    });
    if (!connected.ok) throw connected.error;
    const handle = transport.connections[0] as FakeConnectionHandle;
    handle.closeScript.push({
      scope: 'job',
      complete: false,
      certainty: 'uncertain',
      pending: ['connection'],
      closedDirections: [],
      disposition: 'discarded',
      discarded: [],
    });
    const first = await registry.closeConnection({
      session: 's',
      endpointId: connected.result.endpointId,
    });
    if (!first.ok) throw first.error;
    expect(first.result.complete).toBe(false);
    expect(sessions.recorder.released).toBe(0);
    const second = await registry.closeConnection({
      session: 's',
      endpointId: connected.result.endpointId,
    });
    if (!second.ok) throw second.error;
    expect(second.result.complete).toBe(true);
    expect(sessions.recorder.released).toBe(1);
    sessions.recorder.released = 0;
    await registry.closeConnection({
      session: 's',
      endpointId: connected.result.endpointId,
    });
    expect(sessions.recorder.released).toBe(0);
  });

  it('replays a proved whole close instead of asking the released endpoint again', async () => {
    const { registry, transport } = await harness();
    const connected = await registry.connect({
      session: 's',
      requestId: requestId('idempotent'),
      endpoint: endpoint('idempotent-close'),
      waitMs: 100,
    });
    if (!connected.ok) throw connected.error;
    const handle = transport.connections[0] as FakeConnectionHandle;
    const first = await registry.closeConnection({
      session: 's',
      endpointId: connected.result.endpointId,
    });
    if (!first.ok) throw first.error;
    expect(first.result.complete).toBe(true);
    // A released endpoint answers a later native close with a pending tag that
    // nothing will ever resolve, so a retry must replay the recorded close.
    handle.closeScript.push({
      scope: 'job',
      complete: false,
      certainty: 'uncertain',
      pending: ['native:' + connected.result.endpointId],
      closedDirections: ['out', 'in'],
      disposition: 'discarded',
      discarded: [],
    });
    const second = await registry.closeConnection({
      session: 's',
      endpointId: connected.result.endpointId,
    });
    if (!second.ok) throw second.error;
    expect(handle.closeCalls).toBe(1);
    expect(second.result.complete).toBe(true);
    expect(second.result.certainty).toBe('proved');
    expect(second.result.pending).toEqual([]);
    const directional = await registry.closeConnection({
      session: 's',
      endpointId: connected.result.endpointId,
      direction: 'in',
    });
    if (!directional.ok) throw directional.error;
    expect(handle.closeCalls).toBe(1);
    expect(directional.result.complete).toBe(true);
    expect(directional.result.pending).toEqual([]);
    expect(directional.result.closedDirections).toEqual(['in']);
  });

  it('captures a retained readable direction and refuses a live retained read', async () => {
    const { registry, transport } = await harness();
    transport.nextBytes = Buffer.from('retained');
    const retained = await registry.connect({
      session: 's',
      requestId: requestId('h'),
      endpoint: endpoint('retained'),
      consumerMode: 'retained',
      waitMs: 100,
    });
    if (!retained.ok) throw retained.error;
    await waitUntil(
      () => (registry.lookup(requestId('h'))?.retainedRange?.end ?? 0) === 8,
    );
    const read = await registry.read({
      session: 's',
      endpointId: retained.result.endpointId,
      streamNumber: streamOf(retained.result, 'out').streamNumber,
      direction: 'out',
      cursor: 0,
      maxBytes: 8,
      decoder: 'utf-8',
    });
    if (!read.ok) throw read.error;
    expect((read.result as { data: string }).data).toBe('retained');
    const borrow = await registry.borrow({
      session: 's',
      operationId: 'copy.retained',
      stream: streamOf(retained.result, 'out'),
      direction: 'out',
    });
    expect(borrow).toMatchObject({
      ok: false,
      error: { code: 'CONSUMER_MODE_CONFLICT' },
    });

    const live = await registry.connect({
      session: 's',
      requestId: requestId('i'),
      endpoint: endpoint('live'),
      waitMs: 100,
    });
    if (!live.ok) throw live.error;
    const refused = await registry.read({
      session: 's',
      endpointId: live.result.endpointId,
      streamNumber: streamOf(live.result, 'out').streamNumber,
      direction: 'out',
      cursor: 0,
      maxBytes: 1,
      decoder: 'utf-8',
    });
    expect(refused).toMatchObject({
      ok: false,
      error: { code: 'OUTPUT_NOT_RETAINED' },
    });
  });

  it('borrows one direction at a time, freezes the sink offset and refuses a second consumer', async () => {
    const { registry, transport } = await harness();
    const connected = await registry.connect({
      session: 's',
      requestId: requestId('j'),
      endpoint: endpoint('borrow'),
      waitMs: 100,
    });
    if (!connected.ok) throw connected.error;
    const handle = transport.connections[0] as FakeConnectionHandle;
    handle.bytes = Buffer.from('abcdef');
    const source = await registry.borrow({
      session: 's',
      operationId: 'copy.source',
      stream: streamOf(connected.result, 'out'),
      direction: 'out',
    });
    if (!source.ok) throw source.error;
    if (source.result.kind !== 'source') throw new Error('expected source');
    const chunk = await source.result.read({
      maxBytes: 3,
      deadlineNativeMs: 30_000,
      signal: ws(),
    });
    expect(Buffer.from(chunk.bytes).toString()).toBe('abc');
    expect(source.result.offset()).toBe(3);
    const sink = await registry.borrow({
      session: 's',
      operationId: 'copy.sink',
      stream: streamOf(connected.result, 'in'),
      direction: 'in',
    });
    if (!sink.ok) throw sink.error;
    if (sink.result.kind !== 'sink') throw new Error('expected sink');
    const wrote = await sink.result.write({
      writeId: 'w1',
      offset: 0,
      bytes: Uint8Array.from([1, 2]),
      deadlineNativeMs: 30_000,
      signal: ws(),
    });
    expect(wrote.kind).toBe('accepted');
    expect(sink.result.offset()).toBe(2);
    expect(sink.result.writtenOffset()).toBe(2);
    expect(
      (await sink.result.settleIo({ deadlineNativeMs: 30_000 })).complete,
    ).toBe(true);
    handle.written = 1;
    const unsettled = await registry.borrow({
      session: 's',
      operationId: 'copy.unsettled',
      stream: streamOf(connected.result, 'in'),
      direction: 'in',
    });
    expect(unsettled).toMatchObject({
      ok: false,
      error: { code: 'CONSUMER_MODE_CONFLICT' },
    });
    handle.written = 2;
    const doubleSource = await registry.borrow({
      session: 's',
      operationId: 'copy.source2',
      stream: streamOf(connected.result, 'out'),
      direction: 'out',
    });
    expect(doubleSource).toMatchObject({
      ok: false,
      error: { code: 'CONSUMER_MODE_CONFLICT' },
    });
    await source.result.release({ deadlineNativeMs: 30_000 });
    expect(source.result.offset()).toBe(3);
    const releasedSink = await sink.result.release({
      deadlineNativeMs: 30_000,
    });
    expect(releasedSink.complete).toBe(true);
    expect(sink.result.offset()).toBe(2);
    expect(sink.result.writtenOffset()).toBe(2);
    const later = await registry.write({
      session: 's',
      endpointId: connected.result.endpointId,
      streamNumber: streamOf(connected.result, 'in').streamNumber,
      direction: 'in',
      writeId: 'later',
      offset: 2,
      bytes: Uint8Array.from([3]),
    });
    expect(later.ok).toBe(true);
    expect(sink.result.writtenOffset()).toBe(2);
  });

  it('reports a write prefix exactly and replays an identical write id', async () => {
    const { registry, transport } = await harness();
    const connected = await registry.connect({
      session: 's',
      requestId: requestId('k'),
      endpoint: endpoint('write'),
      waitMs: 100,
    });
    if (!connected.ok) throw connected.error;
    const handle = transport.connections[0] as FakeConnectionHandle;
    handle.writeScript.push(() => ({
      kind: 'rejected',
      acceptedBytes: 2,
      writtenBytes: 2,
      certainty: 'proved',
      error: {
        code: 'NATIVE_ERROR',
        phase: 'write',
        message: 'partial',
        retryable: false,
        certainty: 'proved',
      },
    }));
    const write = {
      session: 's',
      endpointId: connected.result.endpointId,
      streamNumber: streamOf(connected.result, 'in').streamNumber,
      direction: 'in' as const,
      writeId: 'prefix',
      offset: 0,
      bytes: Uint8Array.from([1, 2, 3, 4]),
    };
    const failed = await registry.write(write);
    expect(failed).toMatchObject({ ok: false });
    const descriptor = registry.lookup(requestId('k'));
    expect(descriptor?.counters.accepted).toBe(2);
    const replay = await registry.write(write);
    expect(replay).toMatchObject({ ok: false });
    expect(handle.closeCalls).toBe(0);
    const next = await registry.write({
      ...write,
      writeId: 'continuation',
      offset: 2,
      bytes: Uint8Array.from([3, 4]),
    });
    expect(next.ok).toBe(true);
  });

  it('refuses a fresh accept whose mode differs from the listener', async () => {
    const { registry, transport } = await harness();
    const listener = await registry.listen({
      session: 's',
      requestId: requestId('m'),
      endpoint: endpoint('mode'),
      waitMs: 100,
    });
    if (!listener.ok) throw listener.error;
    const refused = await registry.accept({
      session: 's',
      listenerId: listener.result.listenerId as string,
      requestId: requestId('n'),
      consumerMode: 'retained',
      waitMs: 50,
    });
    expect(refused).toMatchObject({
      ok: false,
      error: { code: 'CONSUMER_MODE_CONFLICT' },
    });
    expect(transport.acceptCalls).toBe(0);
  });

  it('reconciles a failed native open and releases the claim exactly once', async () => {
    const { registry, transport, sessions } = await harness();
    transport.failConnect = true;
    const failed = await registry.connect({
      session: 's',
      requestId: requestId('o'),
      endpoint: endpoint('failed-open'),
      waitMs: 100,
    });
    if (!failed.ok) throw failed.error;
    await waitUntil(() => sessions.recorder.released === 1);
    expect(transport.cleanupCalls).toContain(failed.result.endpointId);
    const status = await registry.status({
      session: 's',
      endpointId: failed.result.endpointId,
    });
    if (!status.ok) throw status.error;
    expect(status.result.state).toBe('failed');
    expect((await registry.dispose()).pending).toEqual([]);
    expect(sessions.recorder.released).toBe(1);
  });

  it('keeps an unproved failed-open cleanup owned until a retry proves it', async () => {
    const { registry, transport, sessions } = await harness();
    transport.failConnect = true;
    transport.cleanupScript = [unproved('open:late'), unproved('open:late')];
    const failed = await registry.connect({
      session: 's',
      requestId: requestId('p'),
      endpoint: endpoint('late-open'),
      waitMs: 100,
    });
    if (!failed.ok) throw failed.error;
    await waitUntil(() => transport.cleanupCalls.length >= 1);
    expect(sessions.recorder.released).toBe(0);
    const disposed = await registry.dispose();
    expect(disposed.pending.some((item) => item.startsWith('open:'))).toBe(
      true,
    );
    expect(sessions.recorder.released).toBe(0);
    transport.cleanupScript = [clean()];
    const retried = await registry.closeConnection({
      session: 's',
      endpointId: failed.result.endpointId,
    });
    expect(retried.ok).toBe(true);
    await waitUntil(() => sessions.recorder.released === 1);
  });

  it('conflicts a changed retained accept and refuses a foreign owner', async () => {
    const { registry } = await harness();
    const one = await registry.listen({
      session: 's',
      requestId: requestId('q1'),
      endpoint: endpoint('l1'),
      waitMs: 100,
    });
    const two = await registry.listen({
      session: 's',
      requestId: requestId('q2'),
      endpoint: endpoint('l2'),
      waitMs: 100,
    });
    if (!one.ok || !two.ok) throw new Error('listeners');
    const accepted = await registry.accept({
      session: 's',
      listenerId: one.result.listenerId as string,
      requestId: requestId('r1'),
      waitMs: 100,
    });
    if (!accepted.ok) throw accepted.error;
    const changed = await registry.accept({
      session: 's',
      listenerId: two.result.listenerId as string,
      requestId: requestId('r1'),
      waitMs: 100,
    });
    expect(changed.ok).toBe(false);
    const foreign = await registry.accept({
      session: 'other',
      listenerId: one.result.listenerId as string,
      requestId: requestId('r1'),
      waitMs: 50,
    });
    expect(foreign.ok).toBe(false);
  });

  it('keeps an uncertain admission pending and reconciles a late exact record', async () => {
    const { registry, admission, sessions, transport } = await harness();
    admission.uncertainOnce = true;
    const run = await registry.connect({
      session: 's',
      requestId: requestId('u1'),
      endpoint: endpoint('uncertain'),
      waitMs: 100,
    });
    if (!run.ok) throw run.error;
    expect(sessions.recorder.released).toBe(0);
    expect(registry.lookup(requestId('u1'))).not.toBeNull();
    admission.reveal();
    await waitUntil(() => {
      void registry.status({ session: 's', endpointId: run.result.endpointId });
      return sessions.recorder.released === 1;
    }, 1_500);
    const status = await registry.status({
      session: 's',
      endpointId: run.result.endpointId,
    });
    if (!status.ok) throw status.error;
    expect(['failed', 'closed']).toContain(status.result.state);
    void transport;
  });

  it('does not revoke the opposite direction on a directional close', async () => {
    const { registry } = await harness();
    const run = await registry.connect({
      session: 's',
      requestId: requestId('d1'),
      endpoint: endpoint('dir'),
      waitMs: 100,
    });
    if (!run.ok) throw run.error;
    const source = await registry.borrow({
      session: 's',
      operationId: 'c.out',
      stream: streamOf(run.result, 'out'),
      direction: 'out',
    });
    const sink = await registry.borrow({
      session: 's',
      operationId: 'c.in',
      stream: streamOf(run.result, 'in'),
      direction: 'in',
    });
    if (!source.ok || !sink.ok) throw new Error('borrows');
    const closed = await registry.closeConnection({
      session: 's',
      endpointId: run.result.endpointId,
      direction: 'out',
    });
    expect(closed.ok).toBe(true);
    expect(source.result.signal.aborted).toBe(true);
    expect(sink.result.signal.aborted).toBe(false);
    if (sink.result.kind !== 'sink') throw new Error('sink');
    const write = await sink.result.write({
      writeId: 'after-close',
      offset: 0,
      bytes: Uint8Array.from([7]),
      deadlineNativeMs: 30_000,
      signal: ws(),
    });
    expect(write.kind).toBe('accepted');
  });

  it('preserves close observation facts and does not release on uncertain certainty', async () => {
    const { registry, transport, sessions } = await harness();
    const run = await registry.connect({
      session: 's',
      requestId: requestId('f1'),
      endpoint: endpoint('facts'),
      waitMs: 100,
    });
    if (!run.ok) throw run.error;
    const handle = transport.connections[0] as FakeConnectionHandle;
    handle.closeScript.push({
      scope: 'job',
      complete: true,
      certainty: 'uncertain',
      pending: [],
      closedDirections: ['out', 'in'],
      disposition: 'discarded',
      discarded: [{ direction: 'in', start: 0, end: 2 }],
    });
    const first = await registry.closeConnection({
      session: 's',
      endpointId: run.result.endpointId,
    });
    if (!first.ok) throw first.error;
    expect(first.result.certainty).toBe('uncertain');
    expect(first.result.disposition).toBe('discarded');
    expect(first.result.discarded).toHaveLength(1);
    expect(first.result.complete).toBe(false);
    expect(sessions.recorder.released).toBe(0);
    const second = await registry.closeConnection({
      session: 's',
      endpointId: run.result.endpointId,
    });
    if (!second.ok) throw second.error;
    expect(second.result.complete).toBe(true);
    expect(sessions.recorder.released).toBe(1);
  });

  it('keeps an opening connection owned when close wins the open handoff', async () => {
    const { registry, transport, sessions } = await harness();
    let release: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    transport.acceptGate = gate;
    const listener = await registry.listen({
      session: 's',
      requestId: requestId('o1'),
      endpoint: endpoint('open-close'),
      waitMs: 100,
    });
    if (!listener.ok) throw listener.error;
    const opening = await registry.accept({
      session: 's',
      listenerId: listener.result.listenerId as string,
      requestId: requestId('o2'),
      waitMs: 0,
    });
    if (!opening.ok) throw opening.error;
    const closed = await registry.closeConnection({
      session: 's',
      endpointId: opening.result.endpointId,
      drainDeadlineMs: 30,
    });
    if (!closed.ok) throw closed.error;
    expect(sessions.recorder.released).toBe(0);
    expect(transport.cleanupCalls).toHaveLength(0);
    release();
    await new Promise((resolve) => setTimeout(resolve, 30));
    const state = registry.lookup(requestId('o2'))?.state;
    expect(state).not.toBe('ready');
    const handle = transport.connections[0] as FakeConnectionHandle;
    await waitUntil(() => sessions.recorder.released === 1, 2_000);
    expect(handle.closeCalls).toBeGreaterThanOrEqual(1);
  });

  it('reconciles an opening listener on close and cancels pending accepts', async () => {
    const { registry, transport } = await harness();
    let release: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    transport.listenGate = gate;
    const listener = await registry.listen({
      session: 's',
      requestId: requestId('p1'),
      endpoint: endpoint('opening-close'),
      waitMs: 0,
    });
    if (!listener.ok) throw listener.error;
    const closed = await registry.closeListener({
      session: 's',
      listenerId: listener.result.listenerId as string,
      drainDeadlineMs: 30,
    });
    if (!closed.ok) throw closed.error;
    expect(closed.result.closed).toBe(false);
    expect(closed.result.pending.some((item) => item.startsWith('open:'))).toBe(
      true,
    );
    expect(transport.cleanupCalls).toHaveLength(0);
    release();
    await new Promise((resolve) => setTimeout(resolve, 30));
  });

  it('writes on a retained connection and reads live bytes destructively', async () => {
    const { registry, transport } = await harness();
    transport.nextBytes = Buffer.from('abcdef');
    const retained = await registry.connect({
      session: 's',
      requestId: requestId('w1'),
      endpoint: endpoint('retained-write'),
      consumerMode: 'retained',
      waitMs: 100,
    });
    if (!retained.ok) throw retained.error;
    const wrote = await registry.write({
      session: 's',
      endpointId: retained.result.endpointId,
      streamNumber: streamOf(retained.result, 'in').streamNumber,
      direction: 'in',
      writeId: 'rw',
      offset: 0,
      bytes: Uint8Array.from([1]),
    });
    expect(wrote.ok).toBe(true);
    transport.nextBytes = Buffer.from('abcdef');
    const live = await registry.connect({
      session: 's',
      requestId: requestId('w2'),
      endpoint: endpoint('live-read'),
      waitMs: 100,
    });
    if (!live.ok) throw live.error;
    const first = await registry.readLive({
      session: 's',
      endpointId: live.result.endpointId,
      streamNumber: streamOf(live.result, 'out').streamNumber,
      maxBytes: 2,
    });
    if (!first.ok) throw first.error;
    expect(Buffer.from(first.result.bytes).toString()).toBe('ab');
    const second = await registry.readLive({
      session: 's',
      endpointId: live.result.endpointId,
      streamNumber: streamOf(live.result, 'out').streamNumber,
      maxBytes: 8,
    });
    if (!second.ok) throw second.error;
    expect(Buffer.from(second.result.bytes).toString()).toBe('cdef');
  });

  it('does not release an uncertain admission on dispose before its record appears', async () => {
    const { registry, admission, sessions } = await harness();
    admission.uncertainOnce = true;
    const run = await registry.connect({
      session: 's',
      requestId: requestId('z1'),
      endpoint: endpoint('uncertain-dispose'),
      waitMs: 100,
    });
    if (!run.ok) throw run.error;
    const disposed = await registry.dispose();
    expect(sessions.recorder.released).toBe(0);
    expect(disposed.pending.some((item) => item.startsWith('admission:'))).toBe(
      true,
    );
    admission.reveal();
    await waitUntil(() => {
      void registry.status({ session: 's', endpointId: run.result.endpointId });
      return sessions.recorder.released === 1;
    }, 1_500);
  });

  it('resumes a retained pump after an idle read deadline without ending capture', async () => {
    const { registry, transport } = await harness();
    transport.nextBytes = Buffer.from('idle');
    const run = await registry.connect({
      session: 's',
      requestId: requestId('z2'),
      endpoint: endpoint('idle'),
      consumerMode: 'retained',
      waitMs: 100,
    });
    if (!run.ok) throw run.error;
    const handle = transport.connections[0] as FakeConnectionHandle;
    handle.readScript.push(() => {
      throw {
        code: 'DEADLINE_EXPIRED',
        phase: 'read',
        message: 'idle read window elapsed',
        retryable: true,
        certainty: 'proved',
      };
    });
    await waitUntil(
      () => (registry.lookup(requestId('z2'))?.retainedRange?.end ?? 0) === 4,
      1_500,
    );
    expect(registry.lookup(requestId('z2'))?.error).toBeNull();
  });

  it('does not expire an established endpoint on its creation deadline', async () => {
    const { registry, transport } = await harness();
    const listener = await registry.listen({
      session: 's',
      requestId: requestId('t1'),
      endpoint: endpoint('lifetime'),
      deadlineMs: 50,
      waitMs: 100,
    });
    if (!listener.ok) throw listener.error;
    transport.now += 60_000;
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(registry.lookup(requestId('t1'))?.state).toBe('ready');
  });

  it('returns a truthful opening descriptor when the native listen is still pending', async () => {
    const { registry, transport } = await harness();
    let release: () => void = () => undefined;
    transport.listenGate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const created = await registry.listen({
      session: 's',
      requestId: requestId('l'),
      endpoint: endpoint('opening'),
      waitMs: 0,
    });
    if (!created.ok) throw created.error;
    expect(created.result.state).toBe('opening');
    expect(created.result.endpoint).toBeNull();
    expect(created.result.consumerMode).toBeNull();
    release();
    await waitUntil(() => registry.lookup(requestId('l'))?.state === 'ready');
    expect(registry.lookup(requestId('l'))?.endpoint).not.toBeNull();
    const closed = await registry.closeListener({
      session: 's',
      listenerId: created.result.listenerId as string,
    });
    expect(closed.ok).toBe(true);
  });

  it('bounds a full-handle close on held capture finalization and releases once it settles', async () => {
    let openFinalize: () => void = () => undefined;
    const finalizeGate = new Promise<void>((resolve) => {
      openFinalize = resolve;
    });
    const { registry, admission, sessions, transport, captureStats } =
      await harness({
        capture: { finalizeGate },
      });
    const run = await registry.connect({
      session: 's',
      requestId: requestId('g1'),
      endpoint: endpoint('held-capture'),
      consumerMode: 'retained',
      waitMs: 100,
    });
    if (!run.ok) throw run.error;
    const endpointId = run.result.endpointId;
    expect(run.result.state).toBe('ready');
    expect((transport.connections[0] as FakeConnectionHandle).closeCalls).toBe(
      0,
    );
    const started = Date.now();
    const first = await registry.closeConnection({
      session: 's',
      endpointId,
      drainDeadlineMs: 40,
    });
    if (!first.ok) throw first.error;
    expect(Date.now() - started).toBeLessThan(1_000);
    expect(first.result.complete).toBe(false);
    expect(first.result.pending).toContain('capture:' + endpointId);
    expect(sessions.recorder.released).toBe(0);
    expect(
      admission.transitions.filter((kind) => kind === 'terminal'),
    ).toHaveLength(0);
    expect(
      admission.transitions.filter((kind) => kind === 'resolve'),
    ).toHaveLength(0);
    openFinalize();
    await waitUntil(() => sessions.recorder.released === 1, 2_000);
    expect(
      admission.transitions.filter((kind) => kind === 'terminal'),
    ).toHaveLength(1);
    expect(
      admission.transitions.filter((kind) => kind === 'resolve'),
    ).toHaveLength(1);
    expect(captureStats.finalizeCalls).toBe(1);
    const retry = await registry.closeConnection({ session: 's', endpointId });
    if (!retry.ok) throw retry.error;
    expect(retry.result.complete).toBe(true);
    expect(retry.result.pending).toEqual([]);
    expect(sessions.recorder.released).toBe(1);
  });

  it('bounds a full-handle close on a held durable terminal and releases after it settles', async () => {
    let openTerminal: () => void = () => undefined;
    const terminalGate = new Promise<void>((resolve) => {
      openTerminal = resolve;
    });
    const { registry, admission, sessions } = await harness();
    const run = await registry.connect({
      session: 's',
      requestId: requestId('g2'),
      endpoint: endpoint('held-admission'),
      waitMs: 100,
    });
    if (!run.ok) throw run.error;
    const endpointId = run.result.endpointId;
    admission.terminalGate = terminalGate;
    const started = Date.now();
    const first = await registry.closeConnection({
      session: 's',
      endpointId,
      drainDeadlineMs: 40,
    });
    if (!first.ok) throw first.error;
    expect(Date.now() - started).toBeLessThan(1_000);
    expect(first.result.complete).toBe(false);
    expect(first.result.pending).toContain('admission:' + endpointId);
    expect(sessions.recorder.released).toBe(0);
    openTerminal();
    await waitUntil(() => sessions.recorder.released === 1, 2_000);
    expect(
      admission.transitions.filter((kind) => kind === 'terminal'),
    ).toHaveLength(1);
    expect(
      admission.transitions.filter((kind) => kind === 'resolve'),
    ).toHaveLength(1);
    const retry = await registry.closeConnection({ session: 's', endpointId });
    if (!retry.ok) throw retry.error;
    expect(retry.result.complete).toBe(true);
    expect(sessions.recorder.released).toBe(1);
  });

  it('keeps a full-handle connection owned when output release fails, then releases once on retry', async () => {
    const { registry, admission, sessions, captureStats } = await harness({
      capture: { releaseScript: [false] },
    });
    const run = await registry.connect({
      session: 's',
      requestId: requestId('g3'),
      endpoint: endpoint('release-retry'),
      consumerMode: 'retained',
      waitMs: 100,
    });
    if (!run.ok) throw run.error;
    const endpointId = run.result.endpointId;
    const first = await registry.closeConnection({
      session: 's',
      endpointId,
      drainDeadlineMs: 30_000,
    });
    if (!first.ok) throw first.error;
    expect(captureStats.releaseCalls).toBe(1);
    expect(first.result.complete).toBe(false);
    expect(first.result.pending).toContain('output:' + endpointId);
    expect(sessions.recorder.released).toBe(0);
    expect(
      admission.transitions.filter((kind) => kind === 'terminal'),
    ).toHaveLength(1);
    expect(
      admission.transitions.filter((kind) => kind === 'resolve'),
    ).toHaveLength(1);
    const retry = await registry.closeConnection({
      session: 's',
      endpointId,
      drainDeadlineMs: 30_000,
    });
    if (!retry.ok) throw retry.error;
    expect(captureStats.releaseCalls).toBe(2);
    expect(retry.result.complete).toBe(true);
    expect(sessions.recorder.released).toBe(1);
    expect(
      admission.transitions.filter((kind) => kind === 'terminal'),
    ).toHaveLength(1);
    expect(
      admission.transitions.filter((kind) => kind === 'resolve'),
    ).toHaveLength(1);
  });

  it('keeps a connection owned and unresolvable while native cleanup is unproved', async () => {
    const { registry, admission, sessions, transport, captureStats } =
      await harness({ capture: {} });
    const run = await registry.connect({
      session: 's',
      requestId: requestId('n1'),
      endpoint: endpoint('native-unproved'),
      consumerMode: 'retained',
      waitMs: 100,
    });
    if (!run.ok) throw run.error;
    const endpointId = run.result.endpointId;
    const handle = transport.connections[0] as FakeConnectionHandle;
    handle.closeScript.push({
      scope: 'job',
      complete: false,
      certainty: 'uncertain',
      pending: ['native:out'],
      closedDirections: ['out', 'in'],
      disposition: 'discarded',
      discarded: [],
    });
    const first = await registry.closeConnection({
      session: 's',
      endpointId,
      drainDeadlineMs: 500,
    });
    if (!first.ok) throw first.error;
    expect(first.result.complete).toBe(false);
    expect(first.result.pending).toContain('native:out');
    expect(
      admission.transitions.filter((kind) => kind === 'terminal'),
    ).toHaveLength(1);
    expect(
      admission.transitions.filter((kind) => kind === 'resolve'),
    ).toHaveLength(0);
    expect(captureStats.releaseCalls).toBe(0);
    expect(sessions.recorder.released).toBe(0);
    const retry = await registry.closeConnection({
      session: 's',
      endpointId,
      drainDeadlineMs: 30_000,
    });
    if (!retry.ok) throw retry.error;
    expect(retry.result.complete).toBe(true);
    expect(
      admission.transitions.filter((kind) => kind === 'resolve'),
    ).toHaveLength(1);
    expect(captureStats.releaseCalls).toBe(1);
    expect(sessions.recorder.released).toBe(1);
  });

  it('does not resolve while the native close call is still held', async () => {
    let openClose: () => void = () => undefined;
    const closeGate = new Promise<void>((resolve) => {
      openClose = resolve;
    });
    const { registry, admission, sessions, transport, captureStats } =
      await harness({ capture: {} });
    const run = await registry.connect({
      session: 's',
      requestId: requestId('n2'),
      endpoint: endpoint('native-held'),
      consumerMode: 'retained',
      waitMs: 100,
    });
    if (!run.ok) throw run.error;
    const endpointId = run.result.endpointId;
    const handle = transport.connections[0] as FakeConnectionHandle;
    handle.closeGate = closeGate;
    const first = await registry.closeConnection({
      session: 's',
      endpointId,
      drainDeadlineMs: 60,
    });
    if (!first.ok) throw first.error;
    expect(first.result.complete).toBe(false);
    expect(first.result.pending).toContain('native:' + endpointId);
    expect(
      admission.transitions.filter((kind) => kind === 'resolve'),
    ).toHaveLength(0);
    expect(captureStats.releaseCalls).toBe(0);
    expect(sessions.recorder.released).toBe(0);
    const heldRetry = await registry.closeConnection({
      session: 's',
      endpointId,
      drainDeadlineMs: 20,
    });
    if (!heldRetry.ok) throw heldRetry.error;
    expect(heldRetry.result.complete).toBe(false);
    expect(handle.closeCalls).toBe(1);
    openClose();
    await waitUntil(() => sessions.recorder.released === 1, 2_000);
    expect(
      admission.transitions.filter((kind) => kind === 'resolve'),
    ).toHaveLength(1);
    expect(captureStats.releaseCalls).toBe(1);
    const retry = await registry.closeConnection({ session: 's', endpointId });
    if (!retry.ok) throw retry.error;
    expect(retry.result.complete).toBe(true);
  });

  it('waits for an exact borrowed consumer to settle before resolving a close', async () => {
    const { registry, admission, sessions, transport } = await harness();
    const run = await registry.connect({
      session: 's',
      requestId: requestId('n3'),
      endpoint: endpoint('borrow-held'),
      waitMs: 100,
    });
    if (!run.ok) throw run.error;
    const endpointId = run.result.endpointId;
    const handle = transport.connections[0] as FakeConnectionHandle;
    handle.bytes = Buffer.from('abc');
    const borrow = await registry.borrow({
      session: 's',
      operationId: 'copy.held',
      stream: streamOf(run.result, 'out'),
      direction: 'out',
    });
    if (!borrow.ok) throw borrow.error;
    if (borrow.result.kind !== 'source') throw new Error('expected source');
    let openSettle: () => void = () => undefined;
    handle.settleGate = new Promise<void>((resolve) => {
      openSettle = resolve;
    });
    const first = await registry.closeConnection({
      session: 's',
      endpointId,
      drainDeadlineMs: 60,
    });
    if (!first.ok) throw first.error;
    expect(first.result.complete).toBe(false);
    expect(first.result.pending.some((item) => item.startsWith('io:'))).toBe(
      true,
    );
    expect(
      admission.transitions.filter((kind) => kind === 'resolve'),
    ).toHaveLength(0);
    expect(sessions.recorder.released).toBe(0);
    const releasing = borrow.result.release({ deadlineNativeMs: 30_000 });
    await new Promise((resolve) => setTimeout(resolve, 80));
    expect(
      admission.transitions.filter((kind) => kind === 'resolve'),
    ).toHaveLength(0);
    expect(sessions.recorder.released).toBe(0);
    openSettle();
    await releasing;
    await waitUntil(() => sessions.recorder.released === 1, 2_000);
    expect(
      admission.transitions.filter((kind) => kind === 'resolve'),
    ).toHaveLength(1);
  });

  it('does not resolve or release after a capture finalization failure', async () => {
    const { registry, admission, sessions, captureStats } = await harness({
      capture: { failFinalizeScript: [true] },
    });
    const run = await registry.connect({
      session: 's',
      requestId: requestId('n4'),
      endpoint: endpoint('capture-failed'),
      consumerMode: 'retained',
      waitMs: 100,
    });
    if (!run.ok) throw run.error;
    const endpointId = run.result.endpointId;
    const first = await registry.closeConnection({
      session: 's',
      endpointId,
      drainDeadlineMs: 30_000,
    });
    if (!first.ok) throw first.error;
    expect(first.result.complete).toBe(false);
    expect(first.result.pending).toContain('capture:' + endpointId);
    expect(
      admission.transitions.filter((kind) => kind === 'resolve'),
    ).toHaveLength(0);
    expect(captureStats.releaseCalls).toBe(0);
    expect(sessions.recorder.released).toBe(0);
    const retry = await registry.closeConnection({
      session: 's',
      endpointId,
      drainDeadlineMs: 30_000,
    });
    if (!retry.ok) throw retry.error;
    expect(captureStats.finalizeCalls).toBe(2);
    expect(
      admission.transitions.filter((kind) => kind === 'resolve'),
    ).toHaveLength(1);
    expect(captureStats.releaseCalls).toBe(1);
    expect(retry.result.complete).toBe(true);
    expect(sessions.recorder.released).toBe(1);
  });

  it('refuses a foreign late admission record and adopts its own later record', async () => {
    const { registry, admission, sessions } = await harness();
    admission.uncertainOnce = true;
    const run = await registry.connect({
      session: 's',
      requestId: requestId('n5'),
      endpoint: endpoint('foreign-record'),
      waitMs: 100,
    });
    if (!run.ok) throw run.error;
    const endpointId = run.result.endpointId;
    admission.reveal({ owner: { ...owner, sessionId: 'other-session' } });
    const status = await registry.status({ session: 's', endpointId });
    expect(status.ok).toBe(true);
    expect(
      admission.transitions.filter((kind) => kind === 'resolve'),
    ).toHaveLength(0);
    expect(sessions.recorder.released).toBe(0);
    admission.reveal();
    await waitUntil(() => {
      void registry.status({ session: 's', endpointId });
      return sessions.recorder.released === 1;
    }, 2_000);
  });

  it('bounds an uncertain status lookup without a fixed early timer', async () => {
    const { registry, admission, sessions } = await harness();
    admission.uncertainOnce = true;
    const run = await registry.connect({
      session: 's',
      requestId: requestId('n6'),
      endpoint: endpoint('lookup-held'),
      waitMs: 100,
    });
    if (!run.ok) throw run.error;
    const endpointId = run.result.endpointId;
    let openLookup: () => void = () => undefined;
    admission.lookupGate = new Promise<void>((resolve) => {
      openLookup = resolve;
    });
    let settled = false;
    const statusPromise = registry
      .status({ session: 's', endpointId })
      .then((value) => {
        settled = true;
        return value;
      });
    await new Promise((resolve) => setTimeout(resolve, 320));
    expect(settled).toBe(false);
    const started = Date.now();
    admission.reveal();
    openLookup();
    const status = await statusPromise;
    expect(Date.now() - started).toBeLessThan(1_500);
    expect(status.ok).toBe(true);
    await waitUntil(() => sessions.recorder.released === 1, 2_000);
  });

  it('recovers a late listener terminal and clears its stale pending tag', async () => {
    const { registry, admission, sessions } = await harness();
    const listener = await registry.listen({
      session: 's',
      requestId: requestId('n9'),
      endpoint: endpoint('listener-late-terminal'),
      waitMs: 100,
    });
    if (!listener.ok) throw listener.error;
    const listenerId = listener.result.listenerId as string;
    let openTerminal: () => void = () => undefined;
    admission.terminalGate = new Promise<void>((resolve) => {
      openTerminal = resolve;
    });
    const first = await registry.closeListener({
      session: 's',
      listenerId,
      drainDeadlineMs: 40,
    });
    if (!first.ok) throw first.error;
    expect(first.result.closed).toBe(false);
    expect(
      first.result.pending.some((item) => item.startsWith('admission:')),
    ).toBe(true);
    expect(sessions.recorder.released).toBe(0);
    openTerminal();
    await waitUntil(() => sessions.recorder.released === 1, 2_000);
    expect(
      admission.transitions.filter((kind) => kind === 'terminal'),
    ).toHaveLength(1);
    expect(
      admission.transitions.filter((kind) => kind === 'resolve'),
    ).toHaveLength(1);
    const retry = await registry.closeListener({ session: 's', listenerId });
    if (!retry.ok) throw retry.error;
    expect(retry.result.closed).toBe(true);
    expect(retry.result.pending).toEqual([]);
    expect(sessions.recorder.released).toBe(1);
  });

  it('automatically reconciles a rejected listener open without a manual close', async () => {
    const { registry, transport, sessions, admission } = await harness();
    transport.listen = async () => {
      throw new Error('native dispatch rejected');
    };
    const opened = await registry.listen({
      session: 's',
      requestId: requestId('listener-failed'),
      endpoint: endpoint('failed-listener'),
      waitMs: 100,
    });
    if (!opened.ok) throw opened.error;
    await waitUntil(() => sessions.recorder.released === 1, 300);
    expect(transport.cleanupCalls).toEqual([opened.result.endpointId]);
    expect(
      admission.transitions.filter((kind) => kind === 'resolve'),
    ).toHaveLength(1);
  });

  it('retains a failed listener until a held native cleanup proves late', async () => {
    const { registry, transport, sessions } = await harness();
    transport.listen = async () => {
      throw new Error('native dispatch rejected');
    };
    let finish!: () => void;
    const gate = new Promise<void>((resolve) => {
      finish = resolve;
    });
    const cleanup = transport.cleanupOpen.bind(transport);
    transport.cleanupOpen = async (input) => {
      await gate;
      return cleanup(input);
    };
    const opened = await registry.listen({
      session: 's',
      requestId: requestId('listener-held-cleanup'),
      endpoint: endpoint('held-listener-cleanup'),
      waitMs: 100,
    });
    if (!opened.ok) throw opened.error;
    expect(sessions.recorder.released).toBe(0);
    finish();
    await waitUntil(() => sessions.recorder.released === 1, 300);
    expect(transport.cleanupCalls).toEqual([opened.result.endpointId]);
  });

  it('retains completed retry state for a full interval after actual cleanup', async () => {
    const { registry, admission } = await harness();
    const request = requestId('retention');
    const opened = await registry.connect({
      session: 's',
      requestId: request,
      endpoint: endpoint('long-lived'),
      waitMs: 100,
    });
    if (!opened.ok) throw opened.error;
    admission.now += limits.records.completedRetentionMs + 10;
    const closed = await registry.closeConnection({
      session: 's',
      endpointId: opened.result.endpointId,
    });
    if (!closed.ok) throw closed.error;
    expect(closed.result.complete).toBe(true);
    expect(registry.lookup(request)?.endpointId).toBe(opened.result.endpointId);
    admission.now += limits.records.completedRetentionMs + 10;
    expect(registry.lookup(request)).toBeNull();
  });

  it('does not lose a native proof arriving at the completion promise handoff', async () => {
    const { registry, admission, sessions, transport } = await harness();
    const opened = await registry.connect({
      session: 's',
      requestId: requestId('handoff'),
      endpoint: endpoint('completion-handoff'),
      waitMs: 100,
    });
    if (!opened.ok) throw opened.error;
    let finishClose!: () => void;
    const handle = transport.connections[0] as FakeConnectionHandle;
    handle.closeGate = new Promise<void>((resolve) => {
      finishClose = resolve;
    });
    // Deterministic scheduler seam: deliver the real held native close after
    // the completion body returned, while its retained promise still exists.
    const internals = registry as unknown as {
      runCompletion(entry: unknown): Promise<void>;
      settlement(entry: unknown): Promise<void>;
      entries: Map<string, unknown>;
    };
    const original = internals.runCompletion.bind(registry);
    let inject = true;
    internals.runCompletion = async (entry) => {
      await original(entry);
      if (!inject) return;
      inject = false;
      finishClose();
      for (let turn = 0; turn < 12; turn++) await Promise.resolve();
    };
    await registry.closeConnection({
      session: 's',
      endpointId: opened.result.endpointId,
      drainDeadlineMs: 25,
    });
    await internals.settlement(internals.entries.get(opened.result.endpointId));
    await waitUntil(() => sessions.recorder.released === 1, 300);
    expect(sessions.recorder.released).toBe(1);
    expect(
      admission.transitions.filter((kind) => kind === 'resolve'),
    ).toHaveLength(1);
    expect(handle.closeCalls).toBe(1);
  });

  it('closes delivered connections while the listener close is still held', async () => {
    const { registry, transport, sessions } = await harness();
    const listener = await registry.listen({
      session: 's',
      requestId: requestId('n7'),
      endpoint: endpoint('listener-held'),
      waitMs: 100,
    });
    if (!listener.ok) throw listener.error;
    const listenerId = listener.result.listenerId as string;
    const accepted = await registry.accept({
      session: 's',
      listenerId,
      requestId: requestId('n8'),
      waitMs: 100,
    });
    if (!accepted.ok) throw accepted.error;
    let openListener: () => void = () => undefined;
    (transport.listeners[0] as FakeListenerHandle).closeGate =
      new Promise<void>((resolve) => {
        openListener = resolve;
      });
    const closing = registry.closeListener({
      session: 's',
      listenerId,
      closeConnections: true,
      drainDeadlineMs: 120,
    });
    await waitUntil(
      () => (transport.connections[0] as FakeConnectionHandle).closeCalls >= 1,
      500,
    );
    const closed = await closing;
    expect(closed.ok).toBe(true);
    if (!closed.ok) throw closed.error;
    expect(closed.result.closed).toBe(false);
    expect(
      closed.result.pending.some((item) => item.startsWith('native:')),
    ).toBe(true);
    expect(sessions.recorder.released).toBeGreaterThanOrEqual(1);
    openListener();
    await waitUntil(() => sessions.recorder.released >= 2, 2_000);
  });
});

describe('I45 pipe error observation', () => {
  it('records fresh write IDs even when native failure identity is reused', async () => {
    const facts: DiagnosticErrorFact[] = [];
    const h = await harness({
      diagnostics: { error: (fact) => facts.push(fact) },
    });
    const failed = {
      kind: 'rejected' as const,
      acceptedBytes: 0,
      writtenBytes: 0,
      certainty: 'proved' as const,
      error: {
        code: 'ENDPOINT_BROKEN' as const,
        phase: 'write' as const,
        message: 'private-reused-pipe-error',
        retryable: false,
      },
    };
    h.transport.onConnection = (connection) => {
      connection.writeScript = [() => failed, () => failed];
    };
    const opened = await h.registry.connect({
      session: descriptor().handle,
      requestId: requestId('diag-write'),
      endpoint: endpoint('diag-write'),
      consumerMode: 'live',
      waitMs: 100,
    });
    if (!opened.ok) throw opened.error;
    const write = {
      session: descriptor().handle,
      endpointId: opened.result.endpointId,
      streamNumber: streamOf(opened.result, 'in').streamNumber,
      direction: 'in' as const,
      writeId: 'first',
      offset: 0,
      bytes: Uint8Array.of(1),
    };
    await h.registry.write(write);
    await h.registry.write({ ...write, writeId: 'second' });
    expect(facts).toHaveLength(2);
    await h.registry.write(write);
    await h.registry.write({ ...write, writeId: 'second' });
    expect(facts).toHaveLength(2);
    await h.registry.dispose();
    await h.output.close();
  });
  it.each([false, true])(
    'records a held connect failure once with observerThrows=%s',
    async (observerThrows) => {
      const facts: DiagnosticErrorFact[] = [];
      const h = await harness({
        diagnostics: {
          error: (fact) => {
            facts.push(fact);
            if (observerThrows) throw new Error('observer failed');
          },
        },
      });
      let release!: () => void;
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      h.transport.connect = async () => {
        await gate;
        throw {
          code: 'ENDPOINT_BROKEN',
          phase: 'launch',
          message: 'private-pipe-payload',
          retryable: false,
          certainty: 'uncertain',
          nativeCode: 'private-native-code',
        };
      };
      const input = {
        session: descriptor().handle,
        requestId: requestId('diag-late'),
        endpoint: endpoint('diag-late'),
        waitMs: 0,
      };
      const opened = await h.registry.connect(input);
      if (!opened.ok) throw opened.error;
      expect(opened.result.state).toBe('opening');
      expect(facts).toEqual([]);
      release();
      await waitUntil(() => h.sessions.recorder.released === 1);
      expect(facts).toHaveLength(1);
      expect(facts[0]).toMatchObject({
        code: 'ENDPOINT_BROKEN',
        phase: 'launch',
        requestId: input.requestId,
        owner: { sessionId: owner.sessionId, generation: owner.generation },
        certainty: 'uncertain',
      });
      expect(facts[0]).not.toHaveProperty('nativeCode');
      expect(JSON.stringify(facts)).not.toContain('private-');
      await h.registry.status({
        session: descriptor().handle,
        endpointId: opened.result.endpointId,
      });
      h.registry.lookup(input.requestId);
      h.registry.list(descriptor().handle);
      await h.registry.connect(input);
      expect(facts).toHaveLength(1);
      expect((await h.registry.dispose()).pending).toEqual([]);
      await h.output.close();
    },
  );
});
