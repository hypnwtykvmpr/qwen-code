import { constants as diagnosticOsConstants } from 'node:os';
import { ERROR_CODES } from './types.js';
import type { DiagnosticErrorFact } from './diagnostics.js';
/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Pipe endpoint registry: session-owned listeners and duplex connections.
 *
 * The registry owns admission, dedup, consumer mode, retained capture, borrows,
 * inventory and cleanup proof. The transport owns every OS handle; this module
 * never creates a socket or a pipe. Stream numbers come from the transport
 * binding and are never minted here.
 */

import { createHash, randomBytes } from 'node:crypto';

import type {
  AdmissionCandidate,
  AdmissionDecision,
  AdmissionRecord,
  AdmissionService,
  TransitionDecision,
} from './admission-types.js';
import { lookupForStart } from './admission-types.js';
import type {
  BorrowedFileEndpoint,
  BorrowedFileSink,
  BorrowedFileSource,
} from './endpoint-borrow-contract.js';
import type { FileCleanupObservation } from './endpoint-contract.js';
import type {
  OpenableEndpoint,
  PipeCloseObservation,
  PipeConnectionHandle,
  PipeListenerHandle,
  PipeTransportBackend,
} from './pipe-contract.js';
import type {
  OutputCapture,
  OutputReservation,
  OutputStore,
} from './output-contract.js';
import type {
  EndpointClaimHandle,
  ListenerClaimHandle,
  ManagedCapture,
} from '../sessions/managed-operations.js';
import type { SessionResult } from '../sessions/registry.js';
import { WriteLedger } from './writes.js';
import type {
  ArtifactOrigin,
  ByteCounters,
  ConsumerMode,
  EndpointDescriptor,
  EndpointState,
  ExactU64,
  FileEndpoint,
  Iso8601,
  LimitSet,
  ListenerRef,
  OperationError,
  Owner,
  RequestId,
  SessionDescriptor,
  StreamDirection,
  StreamRef,
  ToolResult,
} from './types.js';
import { failure, success } from './response.js';
import type {
  NativeDiagnosticObservation,
  NativeDiagnosticOwner,
  NativeEndpointDiagnosticProvider,
  NativeEndpointScope,
  NativeEndpointScopeObservation,
} from './native-diagnostics.js';

const DIAGNOSTIC_NATIVE_CODES: ReadonlySet<string> = new Set([
  ...ERROR_CODES,
  'DEADLINE_ELAPSED',
  ...Object.keys(diagnosticOsConstants.errno),
]);

export interface PipeSessionRegistry {
  describe(handle: string): SessionDescriptor | null;
  captureManagedConfiguration(handle: string):
    | {
        ok: true;
        result: ManagedCapture;
      }
    | { ok: false; error: OperationError };
  acquireManagedListener(
    handle: string,
    listenerId: string,
    requestId: string,
    resources: {
      processes: number;
      streams: number;
      ptys: number;
      listeners?: number;
    },
  ): Promise<SessionResult<ListenerClaimHandle>>;
  acquireEndpoint(
    handle: string,
    endpointId: string,
    requestId: string,
    resources: { processes: number; streams: number; ptys: number },
  ): Promise<SessionResult<EndpointClaimHandle>>;
}

export interface PipeServices {
  readonly registry: PipeSessionRegistry;
  readonly admission: AdmissionService;
  readonly output: OutputStore;
  readonly diagnostics?: { error(fact: DiagnosticErrorFact): void };
  readonly transport:
    | (PipeTransportBackend & NativeEndpointDiagnosticProvider)
    | null;
  /**
   * The explicit duplex kind this host provides. Absent means the platform
   * default; a test declares the host it stands in for.
   */
  readonly hostDuplexKind?: 'windows-pipe' | 'unix-socket';
}

/** platforms.md:61: the private native duplex is a named pipe or a socket. */
function hostDuplexEndpointKind(
  services: Pick<PipeServices, 'hostDuplexKind'>,
): 'windows-pipe' | 'unix-socket' {
  return (
    services.hostDuplexKind ??
    (process.platform === 'win32' ? 'windows-pipe' : 'unix-socket')
  );
}

export interface PipeListenInput {
  readonly session: string;
  readonly requestId: RequestId;
  readonly endpoint: OpenableEndpoint;
  readonly consumerMode?: ConsumerMode;
  readonly maxConnections?: number;
  readonly deadlineMs?: number;
  readonly waitMs?: number;
}

export interface PipeConnectInput {
  readonly session: string;
  readonly requestId: RequestId;
  readonly endpoint: OpenableEndpoint;
  readonly consumerMode?: ConsumerMode;
  readonly deadlineMs?: number;
  readonly waitMs?: number;
}

export interface PipeAcceptInput {
  readonly session: string;
  readonly listenerId: string;
  readonly requestId: RequestId;
  readonly consumerMode?: ConsumerMode;
  readonly deadlineMs?: number;
  readonly waitMs?: number;
}

export interface PipeListenerCloseResult {
  readonly closed: boolean;
  readonly pending: readonly string[];
}

interface Deferred {
  readonly promise: Promise<void>;
  resolve(): void;
}

function deferred(): Deferred {
  let resolve: () => void = () => undefined;
  const promise = new Promise<void>((done) => {
    resolve = done;
  });
  return { promise, resolve: () => resolve() };
}

function sleep(milliseconds: number): Promise<void> {
  return new Promise((resolve) => {
    const timer = setTimeout(resolve, Math.max(0, milliseconds));
    timer.unref();
  });
}

function pipeError(
  code: OperationError['code'],
  phase: OperationError['phase'],
  message: string,
  extra: Partial<OperationError> = {},
): OperationError {
  return { code, phase, message, retryable: false, ...extra };
}

function canonicalHash(value: readonly unknown[]): string {
  return createHash('sha256').update(JSON.stringify(value)).digest('hex');
}

function pending(entries: readonly string[]): FileCleanupObservation {
  return {
    complete: false,
    certainty: 'uncertain',
    pending: [...new Set(entries)],
  };
}

function proved(observation: FileCleanupObservation | null): boolean {
  return (
    observation !== null &&
    observation.complete &&
    observation.certainty === 'proved' &&
    observation.pending.length === 0
  );
}

interface BorrowState {
  readonly operationId: string;
  readonly direction: StreamDirection;
  readonly controller: AbortController;
  releasing: boolean;
  frozenOffset: number | null;
  readInFlight: boolean;
}

interface EntryBase {
  readonly sessionHandle: string;
  readonly role: 'listener' | 'connection';
  readonly endpointId: string;
  readonly requestId: RequestId;
  readonly owner: Owner;
  readonly configVersion: number;
  readonly cwd: string;
  readonly limits: LimitSet;
  readonly canonicalHash: string;
  readonly createdAtIso: Iso8601;
  readonly deadlineAt: Iso8601;
  readonly deadlineNativeMs: number;
  readonly consumerMode: ConsumerMode;
  readonly claim: ListenerClaimHandle | EndpointClaimHandle;
  readonly stop: AbortController;
  readonly opened: Deferred;
  state: EndpointState;
  error: OperationError | null;
  diagnosticError: OperationError | null;
  record: AdmissionRecord | null;
  recordVersion: number;
  terminalCommitted: boolean;
  durableResolved: boolean;
  reservationReleased: boolean;
  captureFinalized: boolean;
  completion: Promise<void> | null;
  settlementRequested: boolean;
  resolveInFlight: Promise<void> | null;
  /** Latest authoritative native observation; never an observer pending tag. */
  nativeCleanup: FileCleanupObservation | null;
  /** Proved absence of native work: admission is attempted before any open. */
  nativeAbsent: boolean;
  nativeOpenAttempted: boolean;
  openingSettled: boolean;
  readonly nativeRequestedScopes: Map<NativeEndpointScope, boolean>;
  /** No durable admission record can still exist for this entry. */
  submissionProved: boolean;
  reconcileLookup: Promise<AdmissionRecord | null> | null;
  /** One exact cleanupOpen call; a retry waits for it instead of re-asking. */
  openCleanupInFlight: Promise<FileCleanupObservation> | null;
  cleanup: FileCleanupObservation | null;
  lastClose: PipeCloseObservation | null;
  uncertainAdmission: boolean;
  reconciled: boolean;
  released: boolean;
  finalized: boolean;
  stopped: boolean;
  retirementAt: number | null;
  version: number;
  timer: NodeJS.Timeout | null;
  abortListener: (() => void) | null;
  waiters: Set<() => void>;
}

interface ListenerEntry extends EntryBase {
  readonly role: 'listener';
  readonly listenerId: string;
  readonly maxConnections: number;
  readonly endpoint: OpenableEndpoint;
  handle: PipeListenerHandle | null;
  closeInFlight: Promise<FileCleanupObservation> | null;
  resolvedEndpoint: FileEndpoint | null;
  delivered: Set<string>;
  pendingAccepts: number;
}

/**
 * The exact ListenerRef one listener entry stands for. A listener has no byte
 * directions to drain, so it never takes `draining`; every other state is the
 * entry's own. `openConnections` is the capacity occupancy the accept gate
 * compares: delivered connections plus pending accepts.
 */
function listenerRef(entry: ListenerEntry): ListenerRef {
  return {
    endpointId: entry.endpointId,
    requestId: entry.requestId,
    owner: entry.owner,
    workerIncarnation: entry.handle?.workerIncarnation ?? null,
    operationId: null,
    listenerId: entry.listenerId,
    endpoint: entry.resolvedEndpoint ?? entry.endpoint,
    state: entry.state === 'draining' ? 'closed' : entry.state,
    createdAt: entry.createdAtIso,
    deadlineAt: entry.deadlineAt,
    maxConnections: entry.maxConnections,
    openConnections: entry.delivered.size + entry.pendingAccepts,
  };
}

interface ConnectionEntry extends EntryBase {
  readonly role: 'connection';
  readonly endpointId_: string;
  readonly listenerId: string | null;
  readonly endpoint: OpenableEndpoint;
  handle: PipeConnectionHandle | null;
  streams: StreamRef[];
  ledger: WriteLedger | null;
  capture: OutputCapture | null;
  reservation: OutputReservation | null;
  readCursor: ExactU64;
  liveReadInFlight: boolean;
  writeInFlight: number;
  closedDirections: Set<StreamDirection>;
  finalOffsets: Map<StreamDirection, ExactU64>;
  borrows: Map<StreamDirection, BorrowState>;
  pumpStop: boolean;
  pumpSettled: boolean;
  pump: Promise<void> | null;
  ownerClosed: boolean;
  closeInFlight: Map<StreamDirection | 'whole', Promise<PipeCloseObservation>>;
}

type PipeEntry = ListenerEntry | ConnectionEntry;

function isListener(entry: PipeEntry): entry is ListenerEntry {
  return entry.role === 'listener';
}

export class PipeEndpointRegistry {
  private readonly entries = new Map<string, PipeEntry>();
  private readonly listeners = new Map<string, ListenerEntry>();
  private readonly byRequest = new Map<string, PipeEntry>();
  private readonly starting = new Map<
    string,
    { hash: string; result: Promise<ToolResult<EndpointDescriptor>> }
  >();
  private closing = false;

  constructor(private readonly services: PipeServices) {}

  /** The explicit duplex kind this host provides; admission refuses others. */
  hostDuplexKind(): 'windows-pipe' | 'unix-socket' {
    return hostDuplexEndpointKind(this.services);
  }

  /** Cached native scopes only; no reconcile, expiry, transport I/O or clock read. */
  diagnosticNativeEndpoints(
    selector?: NativeDiagnosticOwner,
  ): NativeDiagnosticObservation<readonly NativeEndpointScopeObservation[]> {
    const rows: NativeEndpointScopeObservation[] = [];
    for (const entry of this.entries.values()) {
      if (
        selector !== undefined &&
        (entry.owner.sessionId !== selector.sessionId ||
          entry.owner.generation !== selector.generation)
      )
        continue;
      // An admission-only record cannot own native work once its open task has
      // returned without dispatch. A still-pending open remains a close barrier.
      if (
        !entry.nativeOpenAttempted &&
        (entry.openingSettled || entry.nativeRequestedScopes.size === 0)
      )
        continue;
      const scopes =
        entry.nativeRequestedScopes.size === 0
          ? [['whole', false] as const]
          : [...entry.nativeRequestedScopes].map(
              ([scope, proof]) => [scope, proof] as const,
            );
      let wholeProved = entry.nativeRequestedScopes.get('whole') === true;
      if (
        entry.openingSettled &&
        entry.nativeRequestedScopes.has('whole') &&
        !wholeProved &&
        !entry.nativeAbsent
      ) {
        const proof = this.nativeScopeProof(entry, 'whole');
        if (!proof.available) return proof;
        wholeProved = proof.value.proved;
      }
      for (const [scope, cachedProof] of scopes) {
        const requested = entry.nativeRequestedScopes.has(scope);
        let nativeProved =
          entry.openingSettled &&
          (cachedProof || wholeProved || entry.nativeAbsent);
        if (requested && entry.openingSettled && !nativeProved) {
          const proof = this.nativeScopeProof(entry, scope);
          if (!proof.available) return proof;
          nativeProved = proof.value.proved;
        }
        rows.push({
          owner: {
            sessionId: entry.owner.sessionId,
            generation: entry.owner.generation,
          },
          endpointId: entry.endpointId,
          scope,
          requested,
          proved: nativeProved,
        });
      }
    }
    return { available: true, value: rows };
  }

  private requestNativeScope(
    entry: PipeEntry,
    scope: NativeEndpointScope,
  ): void {
    if (!entry.nativeRequestedScopes.has(scope))
      entry.nativeRequestedScopes.set(scope, false);
  }

  private nativeScopeProof(
    entry: PipeEntry,
    scope: NativeEndpointScope,
  ): NativeDiagnosticObservation<{ readonly proved: boolean }> {
    const transport = this.services.transport;
    if (transport?.diagnosticNativeEndpoint === undefined)
      return { available: false, reason: 'not-instrumented' };
    try {
      const proof = transport.diagnosticNativeEndpoint({
        endpointId: entry.endpointId,
        scope,
      });
      return proof.available
        ? { available: true, value: { proved: proof.value.proved } }
        : { available: false, reason: proof.reason };
    } catch {
      return { available: false, reason: 'proof-unavailable' };
    }
  }

  // ---- listener ---------------------------------------------------------

  async listen(
    input: PipeListenInput,
  ): Promise<ToolResult<EndpointDescriptor>> {
    const session = this.services.registry.describe(input.session);
    if (this.closing) return failure(this.closingError(), session);
    const invalid = validateCommon(
      input,
      'listen',
      hostDuplexEndpointKind(this.services),
    );
    if (invalid !== null) return failure(invalid, session);
    if (session === null) return failure(this.sessionUnknown(), null);
    const mode = input.consumerMode ?? 'live';
    const maxConnections = Math.min(
      input.maxConnections ?? session.limits.listeners.connectionsPerListener,
      session.limits.listeners.connectionsPerListener,
    );
    if (!Number.isSafeInteger(maxConnections) || maxConnections <= 0) {
      return failure(
        pipeError(
          'ARGUMENT_INVALID',
          'admission',
          'maxConnections must be a positive exact count',
        ),
        session,
      );
    }
    const hash = canonicalHash([
      'listen',
      input.session,
      input.requestId,
      input.endpoint,
      mode,
      maxConnections,
      input.deadlineMs ?? null,
    ]);
    const { retained, ageRefusal } = await lookupForStart(
      this.services.admission,
      input.requestId,
    );
    if (retained !== null)
      return this.retainedDescriptor(retained, hash, session);
    const inflight = this.starting.get(input.requestId);
    if (inflight !== undefined) {
      return inflight.hash === hash
        ? inflight.result
        : failure(this.conflict(), session);
    }
    // The request-ID age rule refuses before any provisional listener owner.
    if (ageRefusal !== null) return failure(ageRefusal, session);
    const fifo = input.endpoint.kind === 'fifo';
    const task = fifo
      ? this.startConnection(input, session, mode, null, hash, true)
      : this.startListener(input, session, mode, maxConnections, hash);
    this.starting.set(input.requestId, { hash, result: task });
    try {
      return await task;
    } finally {
      if (this.starting.get(input.requestId)?.result === task) {
        this.starting.delete(input.requestId);
      }
    }
  }

  private async startListener(
    input: PipeListenInput,
    session: SessionDescriptor,
    mode: ConsumerMode,
    maxConnections: number,
    hash: string,
  ): Promise<ToolResult<EndpointDescriptor>> {
    const transport = this.services.transport;
    if (transport === null)
      return failure(this.transportUnavailable(), session);
    const capabilities = transport.capabilities();
    if (!capabilities.listen)
      return failure(this.transportUnavailable(), session);
    const captured = this.services.registry.captureManagedConfiguration(
      input.session,
    );
    if (!captured.ok) return failure(captured.error, session);
    const endpointId = `ep.${randomBytes(16).toString('hex')}`;
    const listenerId = `ls.${randomBytes(16).toString('hex')}`;
    const acquired = await this.services.registry.acquireManagedListener(
      input.session,
      listenerId,
      input.requestId,
      { processes: 0, streams: 0, ptys: 0, listeners: 1 },
    );
    if (!acquired.ok) return failure(acquired.error, session);
    const nowMs = transport.clock().nowMs();
    const deadlineMs =
      input.deadlineMs ?? captured.result.limits.operations.deadlineDefaultMs;
    const entry: ListenerEntry = {
      sessionHandle: input.session,
      role: 'listener',
      endpointId,
      listenerId,
      requestId: input.requestId,
      owner: { ...captured.result.owner },
      configVersion: captured.result.configVersion,
      cwd: captured.result.cwd,
      limits: captured.result.limits,
      canonicalHash: hash,
      createdAtIso: new Date().toISOString(),
      deadlineAt: new Date(Date.now() + deadlineMs).toISOString(),
      deadlineNativeMs: nowMs + deadlineMs,
      consumerMode: mode,
      claim: acquired.result,
      stop: new AbortController(),
      opened: deferred(),
      state: 'opening',
      error: null,
      diagnosticError: null,
      record: null,
      recordVersion: 0,
      terminalCommitted: false,
      durableResolved: false,
      reservationReleased: false,
      captureFinalized: false,
      completion: null,
      settlementRequested: false,
      resolveInFlight: null,
      nativeCleanup: null,
      nativeAbsent: false,
      nativeOpenAttempted: false,
      openingSettled: false,
      nativeRequestedScopes: new Map(),
      submissionProved: false,
      reconcileLookup: null,
      openCleanupInFlight: null,
      cleanup: null,
      lastClose: null,
      uncertainAdmission: false,
      reconciled: false,
      released: false,
      finalized: false,
      stopped: false,
      retirementAt: null,
      version: 0,
      timer: null,
      abortListener: null,
      waiters: new Set(),
      maxConnections,
      endpoint: input.endpoint,
      handle: null,
      closeInFlight: null,
      resolvedEndpoint: null,
      delivered: new Set(),
      pendingAccepts: 0,
    };
    this.register(entry, input.session);
    void this.openListener(entry, captured.result);
    await Promise.race([
      entry.opened.promise,
      sleep(input.waitMs ?? captured.result.limits.operations.runWaitDefaultMs),
    ]);
    return success(this.describe(entry), session);
  }

  private async openListener(
    entry: ListenerEntry,
    capture: ManagedCapture,
  ): Promise<void> {
    const transport = this.services.transport as PipeTransportBackend;
    try {
      const admitted = await this.admit(entry, 'pipe-listener');
      if (admitted === null) return;
      entry.nativeOpenAttempted = true;
      const handle = await transport.listen({
        owner: entry.owner,
        requestId: entry.requestId,
        endpointId: entry.endpointId,
        listenerId: entry.listenerId,
        endpoint: entry.endpoint,
        consumerMode: entry.consumerMode,
        maxConnections: entry.maxConnections,
        deadlineNativeMs: entry.deadlineNativeMs,
        signal: AbortSignal.any([entry.claim.signal, entry.stop.signal]),
      });
      if ('streamNumber' in handle) {
        throw pipeError(
          'PROTOCOL_VIOLATION',
          'admission',
          'A duplex listen answered with a one-way connection.',
        );
      }
      entry.handle = handle;
      if (entry.stopped) {
        const deadline =
          this.nowMs() + entry.limits.endpoints.closeDrainDefaultMs;
        const late = await this.raceDeadline(
          this.listenerCloseOnce(entry, handle, deadline),
          deadline,
        );
        entry.state = 'failed';
        if (late === null)
          this.markPending(entry, 'native:' + entry.endpointId);
        await this.settleWithin(entry, deadline);
        this.releaseClaim(entry);
        this.publish(entry);
        return;
      }
      entry.resolvedEndpoint = { ...handle.resolved };
      entry.state = 'ready';
      this.publish(entry);
    } catch (error) {
      this.adoptError(entry, this.asError(error, 'launch'));
      void this.shutdownListener(entry, false);
    } finally {
      entry.openingSettled = true;
      entry.opened.resolve();
      void capture;
    }
  }

  // ---- connect and accept ----------------------------------------------

  async connect(
    input: PipeConnectInput,
  ): Promise<ToolResult<EndpointDescriptor>> {
    const session = this.services.registry.describe(input.session);
    if (this.closing) return failure(this.closingError(), session);
    const invalid = validateCommon(
      input,
      'connect',
      hostDuplexEndpointKind(this.services),
    );
    if (invalid !== null) return failure(invalid, session);
    if (session === null) return failure(this.sessionUnknown(), null);
    const mode = input.consumerMode ?? 'live';
    const hash = canonicalHash([
      'connect',
      input.session,
      input.requestId,
      input.endpoint,
      mode,
      input.deadlineMs ?? null,
    ]);
    const { retained, ageRefusal } = await lookupForStart(
      this.services.admission,
      input.requestId,
    );
    if (retained !== null)
      return this.retainedDescriptor(retained, hash, session);
    const inflight = this.starting.get(input.requestId);
    if (inflight !== undefined) {
      return inflight.hash === hash
        ? inflight.result
        : failure(this.conflict(), session);
    }
    // The request-ID age rule refuses before any provisional connection owner.
    if (ageRefusal !== null) return failure(ageRefusal, session);
    const fifo = input.endpoint.kind === 'fifo';
    const task = this.startConnection(
      input,
      session,
      mode,
      null,
      hash,
      fifo ? false : null,
    );
    this.starting.set(input.requestId, { hash, result: task });
    try {
      return await task;
    } finally {
      if (this.starting.get(input.requestId)?.result === task) {
        this.starting.delete(input.requestId);
      }
    }
  }

  async accept(
    input: PipeAcceptInput,
  ): Promise<ToolResult<EndpointDescriptor>> {
    const session = this.services.registry.describe(input.session);
    if (this.closing) return failure(this.closingError(), session);
    if (session === null) return failure(this.sessionUnknown(), null);
    if (
      typeof input.requestId !== 'string' ||
      input.requestId.length === 0 ||
      input.requestId.includes('\0')
    ) {
      return failure(
        pipeError('ARGUMENT_INVALID', 'admission', 'requestId is required'),
        session,
      );
    }
    const mode = input.consumerMode;
    if (mode !== undefined && mode !== 'live' && mode !== 'retained') {
      return failure(
        pipeError(
          'ARGUMENT_INVALID',
          'admission',
          'consumerMode must be live or retained',
        ),
        session,
      );
    }
    const hash = canonicalHash([
      'accept',
      input.session,
      input.requestId,
      input.listenerId,
      mode ?? null,
      input.deadlineMs ?? null,
    ]);
    // Dedup before any fresh listener state, mode or capacity check.
    const existing = this.byRequest.get(input.requestId);
    if (existing !== undefined && existing.role === 'connection') {
      if (
        existing.canonicalHash !== hash ||
        !this.owns(existing, input.session)
      ) {
        return failure(this.conflict(), session);
      }
      return success(this.describe(existing), session);
    }
    const inflight = this.starting.get(input.requestId);
    if (inflight !== undefined) {
      return inflight.hash === hash
        ? inflight.result
        : failure(this.conflict(), session);
    }
    const { retained, ageRefusal } = await lookupForStart(
      this.services.admission,
      input.requestId,
    );
    if (retained !== null)
      return this.retainedDescriptor(retained, hash, session);
    const listener = this.listeners.get(input.listenerId);
    if (listener === undefined || !this.owns(listener, input.session)) {
      return failure(this.conflict(), session);
    }
    if (mode !== undefined && mode !== listener.consumerMode) {
      return failure(
        pipeError(
          'CONSUMER_MODE_CONFLICT',
          'admission',
          'the accept mode differs from the listener mode',
          {
            capability: 'io.pipe.local-duplex',
            certainty: 'proved',
          },
        ),
        session,
      );
    }
    const ref = listenerRef(listener);
    if (ref.state !== 'ready') {
      return failure(
        pipeError(
          'ENDPOINT_CLOSED',
          'admission',
          'the listener is not accepting',
        ),
        session,
      );
    }
    if (ref.openConnections >= ref.maxConnections) {
      return failure(
        pipeError(
          'CAPACITY_EXCEEDED',
          'admission',
          'the listener connection limit is full',
          {
            dimension: 'listeners.connectionsPerListener',
            scope: 'session',
            retryable: true,
          },
        ),
        session,
      );
    }
    // The request-ID age rule refuses before any provisional connection owner.
    if (ageRefusal !== null) return failure(ageRefusal, session);
    // An accepted connection is reached at its listener's endpoint.
    const task = this.startConnection(
      {
        ...input,
        endpoint: listener.resolvedEndpoint ?? listener.endpoint,
      },
      session,
      listener.consumerMode,
      listener,
      hash,
    );
    this.starting.set(input.requestId, { hash, result: task });
    listener.pendingAccepts += 1;
    try {
      return await task;
    } finally {
      listener.pendingAccepts = Math.max(0, listener.pendingAccepts - 1);
      if (this.starting.get(input.requestId)?.result === task) {
        this.starting.delete(input.requestId);
      }
    }
  }

  private async startConnection(
    input: PipeConnectInput,
    session: SessionDescriptor,
    mode: ConsumerMode,
    listener: ListenerEntry | null,
    hash: string,
    /** true creates a one-way endpoint, false attaches, null is duplex. */
    create: boolean | null = null,
  ): Promise<ToolResult<EndpointDescriptor>> {
    const transport = this.services.transport;
    if (transport === null)
      return failure(this.transportUnavailable(), session);
    if (!transport.capabilities().connect)
      return failure(this.transportUnavailable(), session);
    const captured = this.services.registry.captureManagedConfiguration(
      input.session,
    );
    if (!captured.ok) return failure(captured.error, session);
    const endpointId = `ep.${randomBytes(16).toString('hex')}`;
    const acquired = await this.services.registry.acquireEndpoint(
      input.session,
      endpointId,
      input.requestId,
      { processes: 0, streams: 1, ptys: 0 },
    );
    if (!acquired.ok) return failure(acquired.error, session);
    const nowMs = transport.clock().nowMs();
    const deadlineMs =
      input.deadlineMs ?? captured.result.limits.operations.deadlineDefaultMs;
    const entry: ConnectionEntry = {
      sessionHandle: input.session,
      role: 'connection',
      endpointId,
      endpointId_: endpointId,
      requestId: input.requestId,
      owner: { ...captured.result.owner },
      configVersion: captured.result.configVersion,
      cwd: captured.result.cwd,
      limits: captured.result.limits,
      canonicalHash: hash,
      createdAtIso: new Date().toISOString(),
      deadlineAt: new Date(Date.now() + deadlineMs).toISOString(),
      deadlineNativeMs: nowMs + deadlineMs,
      consumerMode: mode,
      listenerId: listener === null ? null : listener.listenerId,
      endpoint: input.endpoint,
      claim: acquired.result,
      stop: new AbortController(),
      opened: deferred(),
      state: 'opening',
      error: null,
      diagnosticError: null,
      record: null,
      recordVersion: 0,
      terminalCommitted: false,
      durableResolved: false,
      reservationReleased: false,
      captureFinalized: false,
      completion: null,
      settlementRequested: false,
      resolveInFlight: null,
      nativeCleanup: null,
      nativeAbsent: false,
      nativeOpenAttempted: false,
      openingSettled: false,
      nativeRequestedScopes: new Map(),
      submissionProved: false,
      reconcileLookup: null,
      openCleanupInFlight: null,
      cleanup: null,
      lastClose: null,
      uncertainAdmission: false,
      reconciled: false,
      released: false,
      finalized: false,
      stopped: false,
      retirementAt: null,
      version: 0,
      timer: null,
      abortListener: null,
      waiters: new Set(),
      handle: null,
      streams: [],
      ledger: new WriteLedger(captured.result.limits, captured.result.owner),
      capture: null,
      reservation: null,
      readCursor: 0,
      liveReadInFlight: false,
      writeInFlight: 0,
      closedDirections: new Set(),
      finalOffsets: new Map(),
      borrows: new Map(),
      pumpStop: false,
      pumpSettled: true,
      pump: null,
      ownerClosed: false,
      closeInFlight: new Map(),
    };
    if (listener !== null) listener.delivered.add(endpointId);
    this.register(entry, input.session);
    void this.openConnection(entry, captured.result, listener, create);
    await Promise.race([
      entry.opened.promise,
      sleep(input.waitMs ?? captured.result.limits.operations.runWaitDefaultMs),
    ]);
    return success(this.describe(entry), session);
  }

  private async openConnection(
    entry: ConnectionEntry,
    capture: ManagedCapture,
    listener: ListenerEntry | null,
    create: boolean | null = null,
  ): Promise<void> {
    const transport = this.services.transport as PipeTransportBackend;
    try {
      const admitted = await this.admit(entry, 'pipe-connection');
      if (admitted === null) return;
      const signal = AbortSignal.any([entry.claim.signal, entry.stop.signal]);
      entry.nativeOpenAttempted = true;
      const handle =
        create === true
          ? // A one-way create owns the endpoint first: listen creates the FIFO
            // or the Windows pipe name, then yields its single connection.
            await transport.listen({
              owner: entry.owner,
              requestId: entry.requestId,
              endpointId: entry.endpointId,
              listenerId:
                entry.listenerId ?? `ls.${randomBytes(16).toString('hex')}`,
              endpoint: entry.endpoint,
              consumerMode: entry.consumerMode,
              maxConnections: 1,
              deadlineNativeMs: entry.deadlineNativeMs,
              signal,
            })
          : listener === null
            ? await transport.connect({
                owner: entry.owner,
                requestId: entry.requestId,
                endpointId: entry.endpointId,
                endpoint: entry.endpoint,
                consumerMode: entry.consumerMode,
                deadlineNativeMs: entry.deadlineNativeMs,
                signal,
              })
            : await transport.accept({
                owner: entry.owner,
                requestId: entry.requestId,
                endpointId: entry.endpointId,
                listenerId: listener.listenerId,
                consumerMode: entry.consumerMode,
                deadlineNativeMs: entry.deadlineNativeMs,
                signal,
              });
      if (!('streamNumber' in handle)) {
        throw pipeError(
          'PROTOCOL_VIOLATION',
          'admission',
          'A one-way open answered without a connection.',
        );
      }
      if (listener !== null && listener.stopped) {
        entry.handle = handle;
        const deadline =
          this.nowMs() + entry.limits.endpoints.closeDrainDefaultMs;
        const late = await this.raceDeadline(
          this.connectionCloseOnce(entry, handle, undefined, deadline),
          deadline,
        );
        entry.state = 'failed';
        if (late === null)
          this.markPending(entry, 'native:' + entry.endpointId);
        await this.settleWithin(entry, deadline);
        this.releaseClaim(entry);
        this.publish(entry);
        return;
      }
      entry.handle = handle;
      if (entry.stopped || entry.ownerClosed) {
        const deadline =
          this.nowMs() + entry.limits.endpoints.closeDrainDefaultMs;
        const late = await this.raceDeadline(
          this.connectionCloseOnce(entry, handle, undefined, deadline),
          deadline,
        );
        entry.state = 'failed';
        if (late === null)
          this.markPending(entry, 'native:' + entry.endpointId);
        await this.settleWithin(entry, deadline);
        this.releaseClaim(entry);
        this.publish(entry);
        return;
      }
      entry.streams = this.projectStreams(entry, handle);
      if (entry.consumerMode === 'retained') {
        const prepared = this.services.output.prepare([
          {
            origin: this.captureOrigin(entry, handle),
            stream: this.captureStream(entry, handle),
            output: { capture: 'artifact' },
            producerBufferedBytes: handle.outputBounds.producerBufferedBytes,
            maxBatchBytes: handle.outputBounds.maxBatchBytes,
          },
        ]);
        if (!prepared.ok) throw prepared.error;
        entry.reservation = prepared.value;
        entry.capture = prepared.value.captures[0] as OutputCapture;
        const settled = entry.reservation.settleAdmission(admitted.admitted);
        if (!settled.ok) throw settled.error;
        const opened = await entry.reservation.openSinks(
          admitted.dispatched,
          signal,
        );
        if (!opened.ok) throw opened.error;
      }
      if (entry.stopped || entry.ownerClosed) {
        const deadline =
          this.nowMs() + entry.limits.endpoints.closeDrainDefaultMs;
        const late = await this.raceDeadline(
          this.connectionCloseOnce(entry, handle, undefined, deadline),
          deadline,
        );
        entry.state = 'failed';
        if (late === null)
          this.markPending(entry, 'native:' + entry.endpointId);
        await this.settleWithin(entry, deadline);
        this.releaseClaim(entry);
        this.publish(entry);
        return;
      }
      entry.state = 'ready';
      this.publish(entry);
      if (entry.consumerMode === 'retained') entry.pump = this.pump(entry);
    } catch (error) {
      this.adoptError(entry, this.asError(error, 'launch'));
      void this.shutdownConnection(entry, true);
    } finally {
      entry.openingSettled = true;
      entry.opened.resolve();
      void capture;
    }
  }

  // ---- admission --------------------------------------------------------

  private async admit(
    entry: PipeEntry,
    endpointKind: 'pipe-listener' | 'pipe-connection',
  ): Promise<{
    readonly admitted: Extract<AdmissionDecision, { kind: 'committed' }>;
    readonly dispatched: Extract<TransitionDecision, { kind: 'committed' }>;
  } | null> {
    const admission = this.services.admission;
    const lookup = {
      lookupKind: 'endpoint' as const,
      endpoint: this.describe(entry, endpointKind),
    };
    const candidate: AdmissionCandidate = {
      requestId: entry.requestId,
      kind: 'endpoint',
      canonicalHash: entry.canonicalHash,
      owner: { ...entry.owner },
      workerIncarnation: null,
      configVersion: entry.configVersion,
      lookup,
      reservations: isListener(entry)
        ? { 'operations.activeGlobal': 1, 'listeners.global': 1 }
        : { 'streams.global': 1 },
    };
    const admitted = await admission.admitOrResolve(candidate);
    if (admitted.kind === 'rejected') {
      this.adoptError(entry, admitted.error, true);
      await this.failPrepared(entry, 'rejected');
      return null;
    }
    if (admitted.kind === 'retained') {
      entry.record = admitted.record;
      entry.recordVersion = admitted.record.version;
      this.adoptError(
        entry,
        pipeError(
          'REQUEST_CONFLICT',
          'admission',
          'the request already owns another resource',
        ),
        true,
      );
      await this.failPrepared(entry, 'retained');
      return null;
    }
    if (admitted.kind === 'uncertain') {
      entry.record = admitted.record;
      entry.recordVersion = admitted.record?.version ?? 0;
      this.adoptError(entry, admitted.error, true);
      await this.failPrepared(entry, 'uncertain');
      return null;
    }
    entry.record = admitted.record;
    entry.recordVersion = admitted.record.version;
    const dispatched = await admission.transition(
      {
        requestId: entry.requestId,
        version: admitted.record.version,
        owner: admitted.record.owner,
        workerIncarnation: null,
      },
      { kind: 'dispatch', startToken: admitted.startToken, lookup },
    );
    if (dispatched.kind !== 'committed') {
      this.adoptError(
        entry,
        dispatched.kind === 'uncertain'
          ? dispatched.error
          : pipeError(
              'OPERATION_TERMINAL',
              'admission',
              'the endpoint admission was not dispatched',
            ),
        true,
      );
      await this.failPrepared(
        entry,
        dispatched.kind === 'uncertain' ? 'uncertain' : 'uncertain',
      );
      return null;
    }
    entry.record = dispatched.record;
    entry.recordVersion = dispatched.record.version;
    entry.submissionProved = true;
    return { admitted, dispatched };
  }

  /** Rejected, retained or uncertain before native open: no rollback after admit. */
  private async failPrepared(
    entry: PipeEntry,
    state: 'rejected' | 'retained' | 'uncertain',
  ): Promise<void> {
    entry.state = 'failed';
    if (state === 'uncertain') {
      // A null record is not absence: retain the exact owner until a bounded
      // reconciliation finds the durable record or cleanup/proof is complete.
      entry.uncertainAdmission = true;
      entry.cleanup = pending(['admission:' + entry.endpointId]);
      entry.finalized = false;
      this.publish(entry);
      return;
    }
    // A definite rejected/retained decision cannot own a durable record or
    // native work; its lease released itself. This is proved, not inferred
    // from a missing record.
    entry.submissionProved = true;
    entry.nativeAbsent = true;
    entry.cleanup = { complete: true, certainty: 'proved', pending: [] };
    entry.finalized = true;
    if (!entry.released) {
      entry.claim.release();
      entry.released = true;
      this.forgetDelivered(entry);
    }
    this.publish(entry);
  }

  /**
   * Bounded reconciliation of a record-less uncertain admission. The lookup and
   * the settlement are retained; only this observer is bounded by the caller's
   * absolute deadline so status and close share one budget.
   */
  private async reconcile(entry: PipeEntry, deadline: number): Promise<void> {
    if (!entry.uncertainAdmission || entry.reconciled) return;
    if (entry.reconcileLookup === null) {
      entry.reconcileLookup = Promise.resolve(
        this.services.admission.lookup(entry.requestId),
      ).catch(() => null);
    }
    const found = await this.raceDeadline(entry.reconcileLookup, deadline);
    if (found === null) {
      // Absence is observed, not permanent: a later call may look again.
      entry.reconcileLookup = null;
      return;
    }
    if (!this.isOwnRecord(entry, found)) {
      // A foreign record is never adopted; allow a later lookup to retry.
      entry.reconcileLookup = null;
      return;
    }
    // This entry never reached a transport open: admission is attempted first,
    // so a late record owns no native work for it.
    entry.nativeAbsent = true;
    entry.submissionProved = true;
    entry.record = found;
    entry.recordVersion = found.version;
    entry.uncertainAdmission = false;
    entry.reconciled = true;
    await this.settleWithin(entry, deadline);
    if (entry.durableResolved && this.nativeProved(entry)) {
      this.clearAdmissionPending(entry);
    }
    this.releaseClaim(entry);
    this.publish(entry);
  }

  // ---- retained pump ----------------------------------------------------

  private async pump(entry: ConnectionEntry): Promise<void> {
    const capture = entry.capture;
    const handle = entry.handle;
    if (capture === null || handle === null) {
      entry.pumpSettled = true;
      return;
    }
    entry.pumpSettled = false;
    let resuming = false;
    let cursor: ExactU64 = 0;
    try {
      for (;;) {
        if (entry.pumpStop) {
          this.endForced(capture, cursor);
          return;
        }
        const chunk = await handle.read({
          cursor,
          maxBytes: capture.maxBatchBytes,
          deadlineNativeMs:
            this.nowMs() + entry.limits.endpoints.closeDrainDefaultMs,
          signal: AbortSignal.any([entry.claim.signal, entry.stop.signal]),
        });
        let offset = cursor;
        let remaining = chunk.bytes;
        while (remaining.length > 0) {
          if (entry.pumpStop) {
            this.endForced(capture, offset);
            return;
          }
          const attempt = capture.tryAppend({
            offset,
            bytes: remaining,
            observation: capture.observeBatch(),
          });
          if (attempt.kind === 'busy') {
            await this.waitForCredit(entry, capture);
            continue;
          }
          if (attempt.kind === 'closed') {
            this.adoptError(entry, attempt.error);
            return;
          }
          const outcome = await attempt.completion;
          if (outcome.error !== null) {
            this.adoptError(entry, outcome.error);
            return;
          }
          offset += outcome.acceptedBytes;
          remaining = remaining.subarray(outcome.acceptedBytes);
          entry.readCursor = offset;
          this.publish(entry);
        }
        cursor = offset;
        if (chunk.eof) {
          capture.endProducer({ kind: 'eof', finalOffset: cursor });
          return;
        }
      }
    } catch (error) {
      if (entry.pumpStop) {
        // The owner's close aborted the read: a requested stop, not a failure.
        this.endForced(capture, cursor);
        return;
      }
      const mapped = this.asError(error, 'running');
      if (mapped.code === 'DEADLINE_EXPIRED') {
        // An idle pipe read times out by observation only: keep the capture and
        // resume from the same cursor.
        resuming = true;
        entry.pump = this.pump(entry);
        return;
      }
      this.adoptError(entry, mapped);
      this.endForced(capture, cursor);
    } finally {
      if (!resuming) {
        entry.pumpSettled = true;
        this.kickSettlement(entry);
      }
    }
  }

  private endForced(capture: OutputCapture, offset: ExactU64): void {
    if (capture.snapshot().producerEnd === null) {
      capture.endProducer({
        kind: 'forced-close',
        observedOffset: offset,
        cause: 'cancel-discard',
      });
    }
  }

  private waitForCredit(
    entry: ConnectionEntry,
    capture: OutputCapture,
  ): Promise<void> {
    const remaining = Math.min(250, entry.limits.endpoints.closeDrainDefaultMs);
    return new Promise((resolve) => {
      let settled = false;
      const finish = (): void => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        unsubscribe();
        entry.stop.signal.removeEventListener('abort', finish);
        resolve();
      };
      const unsubscribe = capture.subscribe(() => finish());
      entry.stop.signal.addEventListener('abort', finish, { once: true });
      const timer = setTimeout(finish, remaining);
      timer.unref();
    });
  }

  // ---- reads, writes, borrows ------------------------------------------

  async read(input: {
    session: string;
    endpointId: string;
    streamNumber: ExactU64;
    direction: StreamDirection;
    cursor: ExactU64;
    maxBytes: number;
    decoder: 'utf-8' | 'utf-8-lossy' | 'utf-16le' | 'system-codepage' | 'bytes';
    gapCursor?: string;
    render?: 'raw' | 'lines';
  }): Promise<ToolResult<unknown>> {
    const session = this.services.registry.describe(input.session);
    const entry = this.connection(input.session, input.endpointId);
    if (!entry.ok) return failure(entry.error, session);
    const connection = entry.value;
    if (!this.streamMatches(connection, input.streamNumber, input.direction)) {
      return failure(
        pipeError(
          'ENDPOINT_UNSUPPORTED',
          'read',
          'the stream does not belong to this connection',
        ),
        session,
      );
    }
    if (connection.capture === null) {
      return failure(
        pipeError(
          'OUTPUT_NOT_RETAINED',
          'read',
          'this connection is live and has no retained capture',
          {
            capability: 'io.pipe.local-duplex',
          },
        ),
        session,
      );
    }
    if (input.direction !== 'out') {
      return failure(
        pipeError(
          'ENDPOINT_UNSUPPORTED',
          'read',
          'only the readable direction is retained',
        ),
        session,
      );
    }
    const result = await connection.capture.read({
      cursor: input.cursor,
      maxBytes: Math.min(
        input.maxBytes,
        connection.limits.bytes.ioReadMaxBytes,
      ),
      decoder: input.decoder,
      ...(input.gapCursor === undefined ? {} : { gapCursor: input.gapCursor }),
      ...(input.render === undefined ? {} : { render: input.render }),
    });
    if (!result.ok) return failure(result.error, session);
    return success({ ...result.value, retained: true }, session);
  }

  /** Destructive live read for a non-retained readable direction. */
  async readLive(input: {
    session: string;
    endpointId: string;
    streamNumber: ExactU64;
    maxBytes: number;
    deadlineMs?: number;
  }): Promise<
    ToolResult<{ bytes: Uint8Array; eof: boolean; cursor: ExactU64 }>
  > {
    const session = this.services.registry.describe(input.session);
    const located = this.connection(input.session, input.endpointId);
    if (!located.ok) return failure(located.error, session);
    const entry = located.value;
    if (!this.streamMatches(entry, input.streamNumber, 'out')) {
      return failure(
        pipeError('ENDPOINT_UNSUPPORTED', 'read', 'the stream is not readable'),
        session,
      );
    }
    if (entry.capture !== null) {
      return failure(
        pipeError(
          'CONSUMER_MODE_CONFLICT',
          'read',
          'a retained endpoint is not destructively readable',
          {
            capability: 'io.pipe.local-duplex',
            certainty: 'proved',
          },
        ),
        session,
      );
    }
    if (entry.borrows.has('out') || entry.liveReadInFlight) {
      return failure(
        pipeError(
          'CONSUMER_MODE_CONFLICT',
          'read',
          'the readable direction already has a consumer',
          {
            certainty: 'proved',
          },
        ),
        session,
      );
    }
    if (
      entry.closedDirections.has('out') ||
      entry.handle === null ||
      entry.state !== 'ready'
    ) {
      return failure(
        pipeError(
          'ENDPOINT_CLOSED',
          'read',
          'the readable direction is closed',
        ),
        session,
      );
    }
    if (!Number.isSafeInteger(input.maxBytes) || input.maxBytes <= 0) {
      return failure(
        pipeError(
          'ARGUMENT_INVALID',
          'read',
          'maxBytes must be a positive exact count',
        ),
        session,
      );
    }
    entry.liveReadInFlight = true;
    try {
      const chunk = await entry.handle.read({
        cursor: entry.readCursor,
        maxBytes: Math.min(input.maxBytes, entry.limits.bytes.ioReadMaxBytes),
        deadlineNativeMs:
          this.nowMs() +
          (input.deadlineMs ?? entry.limits.operations.runWaitMaxMs),
        signal: AbortSignal.any([entry.claim.signal, entry.stop.signal]),
      });
      entry.readCursor += chunk.bytes.length;
      this.publish(entry);
      return success(
        { bytes: chunk.bytes, eof: chunk.eof, cursor: entry.readCursor },
        session,
      );
    } catch (error) {
      const failed = this.asError(error, 'read');
      this.observeError(entry, failed);
      return failure(failed, session);
    } finally {
      entry.liveReadInFlight = false;
      this.kickSettlement(entry);
    }
  }

  async write(input: {
    session: string;
    endpointId: string;
    streamNumber: ExactU64;
    direction: StreamDirection;
    writeId: string;
    offset: ExactU64;
    bytes: Uint8Array;
    deadlineMs?: number;
  }): Promise<ToolResult<unknown>> {
    const session = this.services.registry.describe(input.session);
    const entry = this.connection(input.session, input.endpointId);
    if (!entry.ok) return failure(entry.error, session);
    const connection = entry.value;
    if (
      !this.streamMatches(connection, input.streamNumber, input.direction) ||
      input.direction !== 'in'
    ) {
      return failure(
        pipeError(
          'ENDPOINT_UNSUPPORTED',
          'write',
          'the stream is not the writable direction',
        ),
        session,
      );
    }
    if (
      connection.handle === null ||
      connection.ledger === null ||
      connection.state !== 'ready'
    ) {
      return failure(
        pipeError(
          'ENDPOINT_CLOSED',
          'write',
          'the connection is not open for writing',
        ),
        session,
      );
    }
    if (connection.borrows.has('in')) {
      return failure(
        pipeError(
          'CONSUMER_MODE_CONFLICT',
          'write',
          'the writable direction is borrowed',
          {
            capability: 'io.pipe.local-duplex',
            certainty: 'proved',
          },
        ),
        session,
      );
    }
    const begin = connection.ledger.begin({
      writeId: input.writeId,
      offset: input.offset,
      bytes: input.bytes,
    });
    if (begin.kind === 'replay') {
      return success(
        {
          acceptedBytes: begin.acknowledgement.acceptedBytes,
          nextOffset: begin.acknowledgement.nextOffset,
          replayed: true,
          counters: connection.ledger.counters(),
          deadlineAt: connection.deadlineAt,
        },
        session,
      );
    }
    if (begin.kind === 'rejected') return failure(begin.error, session);
    const deadline =
      this.nowMs() +
      (input.deadlineMs ?? connection.limits.operations.writeDeadlineDefaultMs);
    connection.writeInFlight += 1;
    let outcome;
    try {
      outcome = await connection.handle.write({
        offset: input.offset,
        bytes: input.bytes,
        deadlineNativeMs: deadline,
        signal: AbortSignal.any([
          connection.claim.signal,
          connection.stop.signal,
        ]),
      });
    } catch (error) {
      connection.writeInFlight -= 1;
      this.kickSettlement(connection);
      const failed = this.asError(error, 'write');
      connection.ledger.uncertain(input.writeId, failed);
      this.adoptError(connection, failed, false, true);
      this.publish(connection);
      return failure(failed, session);
    }
    connection.writeInFlight -= 1;
    this.kickSettlement(connection);
    if (outcome.kind === 'accepted') {
      const settled = connection.ledger.settle(input.writeId, {
        acceptedBytes: outcome.acceptedBytes,
        nextOffset: outcome.nextOffset,
        writtenBytes: outcome.writtenBytes,
        peerRead: null,
      });
      if (settled.kind === 'rejected') {
        this.observeError(connection, settled.error);
        return failure(settled.error, session);
      }
      this.publish(connection);
      return success(
        {
          acceptedBytes: settled.acknowledgement.acceptedBytes,
          nextOffset: settled.acknowledgement.nextOffset,
          replayed: false,
          counters: connection.ledger.counters(),
          deadlineAt: connection.deadlineAt,
        },
        session,
      );
    }
    connection.ledger.reject(input.writeId, {
      acceptedBytes: outcome.acceptedBytes,
      writtenBytes: outcome.writtenBytes,
      certainty: outcome.certainty,
      error: outcome.error,
    });
    this.adoptError(connection, outcome.error, false, true);
    this.publish(connection);
    return failure(outcome.error, session);
  }

  async borrow(input: {
    session: string;
    operationId: string;
    stream: StreamRef;
    direction: StreamDirection;
  }): Promise<ToolResult<BorrowedFileEndpoint>> {
    const session = this.services.registry.describe(input.session);
    const located = this.connection(
      input.session,
      input.stream.endpointId ?? '',
    );
    if (!located.ok) return failure(located.error, session);
    const entry = located.value;
    const conflict = (message: string) =>
      failure(
        pipeError('CONSUMER_MODE_CONFLICT', 'write', message, {
          capability: 'io.pipe.local-duplex',
          certainty: 'proved',
        }),
        session,
      );
    if (
      entry.state !== 'ready' ||
      entry.handle === null ||
      entry.streams.length !== 2
    ) {
      return conflict('the connection is not live');
    }
    const expected = this.streamFor(entry, input.direction);
    if (
      input.stream.operationId !== null ||
      input.stream.endpointId !== entry.endpointId ||
      input.stream.streamNumber !== expected.streamNumber ||
      input.stream.kind !== 'pipe' ||
      input.stream.media !== 'bytes' ||
      input.stream.halfClose !== 'unsupported' ||
      input.stream.direction !== input.direction ||
      input.stream.workerIncarnation !== expected.workerIncarnation ||
      input.stream.owner.hostId !== entry.owner.hostId ||
      input.stream.owner.brokerInstance !== entry.owner.brokerInstance ||
      input.stream.owner.sessionId !== entry.owner.sessionId ||
      input.stream.owner.generation !== entry.owner.generation
    ) {
      return conflict('the stream identity does not match this connection');
    }
    if (entry.consumerMode === 'retained' && input.direction === 'out') {
      return conflict('a retained readable direction is not borrowable');
    }
    if (entry.borrows.has(input.direction))
      return conflict('the direction already has a destructive consumer');
    if (input.direction === 'in') {
      if (entry.writeInFlight > 0)
        return conflict('a write is already in flight');
      const handleIn = entry.handle as PipeConnectionHandle;
      if (
        entry.ledger !== null &&
        handleIn.counters('in').written !== entry.ledger.counters().accepted
      ) {
        return conflict('the writable direction still has unsettled bytes');
      }
    }
    const record: BorrowState = {
      operationId: input.operationId,
      direction: input.direction,
      controller: new AbortController(),
      releasing: false,
      frozenOffset: null,
      readInFlight: false,
    };
    entry.borrows.set(input.direction, record);
    const release = (options: { deadlineNativeMs: number }) =>
      this.releaseBorrow(entry, record, options.deadlineNativeMs);
    if (input.direction === 'out') {
      const borrowed: BorrowedFileSource = {
        kind: 'source',
        stream: { ...expected },
        path: null,
        identity: null,
        signal: record.controller.signal,
        release,
        offset: () => entry.readCursor,
        settleIo: async (options) => {
          const observed = await (
            entry.handle as PipeConnectionHandle
          ).settleIo({
            direction: 'out',
            deadlineNativeMs: options.deadlineNativeMs,
          });
          return {
            complete: observed.complete,
            certainty: observed.certainty,
            pending: observed.pending,
          };
        },
        read: async (window) => {
          this.assertBorrow(entry, record);
          if (record.readInFlight) {
            throw pipeError(
              'CONSUMER_MODE_CONFLICT',
              'read',
              'the borrowed source already has a read in flight',
              {
                certainty: 'proved',
              },
            );
          }
          record.readInFlight = true;
          try {
            const chunk = await (entry.handle as PipeConnectionHandle).read({
              cursor: entry.readCursor,
              maxBytes: window.maxBytes,
              deadlineNativeMs: window.deadlineNativeMs,
              signal: AbortSignal.any([
                window.signal,
                record.controller.signal,
                entry.stop.signal,
              ]),
            });
            entry.readCursor += chunk.bytes.length;
            this.publish(entry);
            return chunk;
          } finally {
            record.readInFlight = false;
          }
        },
      };
      return success(borrowed, session);
    }
    const handle = entry.handle as PipeConnectionHandle;
    const ledger = entry.ledger as WriteLedger;
    const borrowed: BorrowedFileSink = {
      kind: 'sink',
      stream: { ...expected },
      path: null,
      signal: record.controller.signal,
      release,
      offset: () => ledger.counters().accepted,
      writtenOffset: () =>
        record.frozenOffset ??
        (entry.handle as PipeConnectionHandle).counters('in').written,
      settleIo: async (options) => {
        const observed = await (entry.handle as PipeConnectionHandle).settleIo({
          direction: 'in',
          deadlineNativeMs: options.deadlineNativeMs,
        });
        if (entry.writeInFlight > 0) {
          return pending(['borrow:' + entry.endpointId, ...observed.pending]);
        }
        return {
          complete: observed.complete,
          certainty: observed.certainty,
          pending: observed.pending,
        };
      },
      write: async (window) => {
        this.assertBorrow(entry, record);
        const begin = ledger.begin({
          writeId: window.writeId,
          offset: window.offset,
          bytes: window.bytes,
        });
        if (begin.kind === 'rejected') throw begin.error;
        if (begin.kind === 'replay') {
          return {
            kind: 'accepted',
            acceptedBytes: begin.acknowledgement.acceptedBytes,
            writtenBytes: begin.acknowledgement.writtenBytes,
            nextOffset: begin.acknowledgement.nextOffset,
            continued: false,
          };
        }
        entry.writeInFlight += 1;
        let outcome;
        try {
          outcome = await handle.write({
            offset: window.offset,
            bytes: window.bytes,
            deadlineNativeMs: window.deadlineNativeMs,
            signal: AbortSignal.any([
              window.signal,
              record.controller.signal,
              entry.stop.signal,
            ]),
          });
        } catch (error) {
          const failed = this.asError(error, 'write');
          ledger.uncertain(window.writeId, failed);
          this.observeError(entry, failed, entry.error, true);
          throw failed;
        } finally {
          entry.writeInFlight -= 1;
          this.kickSettlement(entry);
        }
        if (outcome.kind === 'accepted') {
          const settled = ledger.settle(window.writeId, {
            acceptedBytes: outcome.acceptedBytes,
            nextOffset: outcome.nextOffset,
            writtenBytes: outcome.writtenBytes,
            peerRead: null,
          });
          if (settled.kind === 'rejected') {
            this.observeError(entry, settled.error);
            throw settled.error;
          }
          this.publish(entry);
          return outcome;
        }
        ledger.reject(window.writeId, {
          acceptedBytes: outcome.acceptedBytes,
          writtenBytes: outcome.writtenBytes,
          certainty: outcome.certainty,
          error: outcome.error,
        });
        this.observeError(entry, outcome.error, entry.error, true);
        return outcome;
      },
    };
    return success(borrowed, session);
  }

  private assertBorrow(entry: ConnectionEntry, record: BorrowState): void {
    if (record.controller.signal.aborted) {
      const reason = record.controller.signal.reason;
      if (typeof reason === 'object' && reason !== null && 'code' in reason) {
        throw reason as OperationError;
      }
      throw pipeError('ENDPOINT_CLOSED', 'write', 'the borrow was revoked', {
        certainty: 'proved',
      });
    }
    if (entry.borrows.get(record.direction) !== record) {
      throw pipeError('ENDPOINT_CLOSED', 'write', 'the borrow was released', {
        certainty: 'proved',
      });
    }
    if (record.releasing) {
      throw pipeError('ENDPOINT_CLOSED', 'write', 'the borrow is releasing', {
        certainty: 'proved',
      });
    }
  }

  private async releaseBorrow(
    entry: ConnectionEntry,
    record: BorrowState,
    deadlineNativeMs: number,
  ): Promise<FileCleanupObservation> {
    if (entry.borrows.get(record.direction) !== record) {
      return { complete: true, certainty: 'proved', pending: [] };
    }
    record.releasing = true;
    const handle = entry.handle;
    if (handle === null) {
      entry.borrows.delete(record.direction);
      this.kickSettlement(entry);
      return { complete: true, certainty: 'proved', pending: [] };
    }
    const observed = await handle.settleIo({
      direction: record.direction,
      deadlineNativeMs,
    });
    if (entry.borrows.get(record.direction) !== record) {
      return { complete: true, certainty: 'proved', pending: [] };
    }
    const unrelatedWrite = record.direction === 'in' && entry.writeInFlight > 0;
    if (
      observed.certainty !== 'proved' ||
      !observed.complete ||
      observed.pending.length > 0 ||
      record.readInFlight ||
      unrelatedWrite
    ) {
      return pending(['borrow:' + entry.endpointId, ...observed.pending]);
    }
    if (record.direction === 'in') {
      record.frozenOffset = (entry.handle as PipeConnectionHandle).counters(
        'in',
      ).written;
    }
    entry.borrows.delete(record.direction);
    this.kickSettlement(entry);
    this.publish(entry);
    return {
      complete: observed.complete,
      certainty: observed.certainty,
      pending: observed.pending,
    };
  }

  // ---- close and disposal ----------------------------------------------

  async closeConnection(input: {
    session: string;
    endpointId: string;
    direction?: StreamDirection;
    drainDeadlineMs?: number;
  }): Promise<ToolResult<PipeCloseObservation>> {
    const session = this.services.registry.describe(input.session);
    const located = this.connection(input.session, input.endpointId);
    if (!located.ok) return failure(located.error, session);
    const entry = located.value;
    // A one-way endpoint opens exactly one direction and keeps no opposite
    // binding; the worker refuses a directional close outright, so answer it
    // here instead of turning a permanent refusal into unproved teardown.
    if (input.direction !== undefined && entry.endpoint.kind === 'fifo')
      return failure(
        pipeError(
          'ARGUMENT_INVALID',
          'admission',
          'a one-way endpoint closes wholly, never by direction',
          { certainty: 'proved' },
        ),
        session,
      );
    const observation = await this.closeConnectionEntry(
      entry,
      input.direction,
      input.drainDeadlineMs,
    );
    return success(observation, session);
  }

  private async closeConnectionEntry(
    entry: ConnectionEntry,
    direction: StreamDirection | undefined,
    drainDeadlineMs: number | undefined,
  ): Promise<PipeCloseObservation> {
    // A proved whole close already released the route. The released endpoint
    // answers a later native close with a tag nothing will resolve, so a retry
    // replays the recorded close instead of reporting cleanup that is not owed.
    if (
      entry.state === 'closed' &&
      entry.lastClose !== null &&
      proved(entry.cleanup) &&
      (direction === undefined || entry.closedDirections.has(direction))
    )
      return this.closeObservation(entry, direction);
    this.requestNativeScope(entry, direction ?? 'whole');
    const budget =
      drainDeadlineMs ?? entry.limits.endpoints.closeDrainDefaultMs;
    const deadline = this.nowMs() + budget;
    await this.reconcile(entry, deadline);
    const whole = direction === undefined;
    if (whole) {
      entry.ownerClosed = true;
      entry.stopped = true;
      entry.pumpStop = true;
      entry.stop.abort();
    }
    // A close that wins the open handoff waits for it, bounded, instead of
    // reconciling a handle that may still appear.
    if (entry.handle === null && entry.state === 'opening') {
      const opened = await this.raceDeadline(
        entry.opened.promise.then(() => true),
        deadline,
      );
      if (opened !== true) {
        const waiting = pending(['open:' + entry.endpointId]);
        return {
          scope: 'job',
          complete: false,
          certainty: waiting.certainty,
          pending: waiting.pending,
          closedDirections: [],
          disposition: 'discarded',
          discarded: [],
        };
      }
    }
    if (whole) {
      entry.ownerClosed = true;
      entry.pumpStop = true;
      entry.stop.abort();
      for (const record of entry.borrows.values()) {
        if (!record.controller.signal.aborted) {
          record.controller.abort(
            pipeError(
              'ENDPOINT_CLOSED',
              'cleanup',
              'the endpoint owner closed the connection',
              { certainty: 'proved' },
            ),
          );
        }
      }
      // Borrow records stay until each proved settlement freezes its offset.
      if (entry.timer !== null) {
        clearTimeout(entry.timer);
        entry.timer = null;
      }
      if (entry.pump !== null) {
        await this.raceDeadline(entry.pump, deadline);
      }
    } else {
      const record = entry.borrows.get(direction);
      if (record !== undefined && !record.controller.signal.aborted) {
        record.controller.abort(
          pipeError('ENDPOINT_CLOSED', 'cleanup', 'the direction was closed', {
            certainty: 'proved',
          }),
        );
      }
      // Only the selected direction is fenced; the opposite pump and borrow
      // keep running. Closing out stops the readable pump, closing in does not.
      if (direction === 'out') entry.pumpStop = true;
    }
    const handle = entry.handle;
    if (handle === null) {
      const settled = await this.raceDeadline(
        this.cleanupOpenOnce(entry, deadline),
        deadline,
      );
      if (settled === null) {
        return this.pendingNative(entry, direction);
      }
      let observed = settled;
      this.observeNative(entry, observed);
      if (entry.uncertainAdmission && entry.record === null) {
        observed = pending(['admission:' + entry.endpointId]);
      }
      entry.cleanup = observed;
      entry.lastClose = {
        scope: 'job',
        complete: observed.complete,
        certainty: observed.certainty,
        pending: observed.pending,
        closedDirections: ['out', 'in'],
        disposition: proved(observed) ? 'drained' : 'discarded',
        discarded: [],
      };
      entry.state = entry.error === null ? 'closed' : 'failed';
      await this.settleWithin(entry, deadline);
      this.releaseClaim(entry);
      this.publish(entry);
      return this.closeObservation(entry, direction);
    }
    const settled = await this.raceDeadline(
      this.connectionCloseOnce(entry, handle, direction, deadline),
      deadline,
    );
    if (settled === null) {
      // The native close is retained; its late facts are recorded when it
      // settles and a retry waits for the same call instead of asking again.
      return this.pendingNative(entry, direction);
    }
    const full = whole || entry.closedDirections.size >= 2;
    if (full) {
      entry.state = entry.error === null ? 'closed' : 'failed';
      await this.settleWithin(entry, deadline);
      this.releaseClaim(entry);
    }
    this.publish(entry);
    return this.closeObservation(entry, direction);
  }

  private mergeClose(
    previous: PipeCloseObservation | null,
    next: PipeCloseObservation,
  ): PipeCloseObservation {
    if (previous === null) return next;
    const closedDirections = [
      ...new Set([...previous.closedDirections, ...next.closedDirections]),
    ];
    const provedNext =
      next.complete && next.certainty === 'proved' && next.pending.length === 0;
    const pending = provedNext
      ? []
      : [...new Set([...previous.pending, ...next.pending])];
    const discarded = [...previous.discarded, ...next.discarded].filter(
      (range, index, all) =>
        all.findIndex(
          (other) =>
            other.direction === range.direction &&
            other.start === range.start &&
            other.end === range.end,
        ) === index,
    );
    const complete = provedNext;
    const certainty = provedNext ? 'proved' : 'uncertain';
    return {
      scope: next.scope ?? previous.scope,
      complete,
      certainty,
      pending,
      closedDirections,
      disposition:
        next.disposition === 'discarded' || previous.disposition === 'discarded'
          ? 'discarded'
          : 'drained',
      discarded,
    };
  }

  private closeObservation(
    entry: ConnectionEntry,
    direction: StreamDirection | undefined,
  ): PipeCloseObservation {
    const observed = entry.lastClose;
    const whole = direction === undefined;
    const closedDirections = whole
      ? [...(observed?.closedDirections ?? [...entry.closedDirections])]
      : [...(observed?.closedDirections ?? [...entry.closedDirections])].filter(
          (value) => value === direction,
        );
    // A durable timeout or a failed completion must stay visible on a whole
    // close even when the native close itself was proved. A directional close
    // speaks only about the direction it closed.
    const pending = new Set<string>(observed?.pending ?? []);
    if (whole) {
      if (!proved(entry.cleanup)) {
        for (const item of entry.cleanup?.pending ?? []) pending.add(item);
      }
      if (pending.size === 0 && !proved(entry.cleanup)) {
        pending.add('connection:' + entry.endpointId);
      }
    }
    const settled = whole
      ? proved(entry.cleanup) && entry.durableResolved
      : true;
    return {
      scope: observed?.scope ?? 'job',
      complete:
        (observed?.complete ?? false) &&
        (observed?.certainty ?? 'uncertain') === 'proved' &&
        settled,
      certainty: observed?.certainty ?? 'uncertain',
      pending: [...pending],
      closedDirections,
      disposition: observed?.disposition ?? 'discarded',
      discarded: observed?.discarded ?? [],
    };
  }

  async closeListener(input: {
    session: string;
    listenerId: string;
    closeConnections?: boolean;
    drainDeadlineMs?: number;
  }): Promise<ToolResult<PipeListenerCloseResult>> {
    const session = this.services.registry.describe(input.session);
    const listener = this.listeners.get(input.listenerId);
    if (listener === undefined || !this.owns(listener, input.session)) {
      return failure(
        pipeError('ENDPOINT_MISSING', 'lookup', 'no such listener'),
        session,
      );
    }
    this.requestNativeScope(listener, 'whole');
    const budget =
      input.drainDeadlineMs ?? listener.limits.endpoints.closeDrainDefaultMs;
    const deadline = this.nowMs() + budget;
    listener.stopped = true;
    await this.reconcile(listener, deadline);
    const pendingItems: string[] = [];
    if (listener.handle === null && listenerRef(listener).state === 'opening') {
      const opened = await this.raceDeadline(
        listener.opened.promise.then(() => true),
        deadline,
      );
      if (opened !== true) {
        pendingItems.push('open:' + listener.endpointId);
        return success(
          { closed: false, pending: [...new Set(pendingItems)] },
          session,
        );
      }
    }
    const handle = listener.handle;
    // Start the one native listener close (or open cleanup) without awaiting it
    // yet: delivered connections share the same absolute deadline and must not
    // be starved by a held listener close.
    const native =
      handle === null
        ? this.cleanupOpenOnce(listener, deadline)
        : this.listenerCloseOnce(listener, handle, deadline);
    if (input.closeConnections === true) {
      const remaining = Math.max(0, deadline - this.nowMs());
      const closes = [...listener.delivered].map(async (endpointId) => {
        const connection = this.entries.get(endpointId);
        if (connection === undefined || connection.role !== 'connection')
          return;
        const closed = await this.closeConnectionEntry(
          connection,
          undefined,
          remaining,
        );
        if (!closed.complete) pendingItems.push(...closed.pending);
      });
      await Promise.allSettled(closes);
    }
    const settled = await this.raceDeadline(native, deadline);
    if (settled === null) {
      pendingItems.push('native:' + listener.endpointId);
    } else if (handle === null) {
      let observed = settled;
      this.observeNative(listener, observed);
      if (listener.uncertainAdmission && listener.record === null) {
        observed = pending(['admission:' + listener.endpointId]);
      }
      listener.cleanup = observed;
      listener.state = proved(observed) ? 'closed' : 'failed';
      if (proved(observed)) {
        await this.settleWithin(listener, deadline);
        this.releaseClaim(listener);
      } else {
        pendingItems.push(
          ...(observed.pending.length > 0
            ? observed.pending
            : ['open:' + listener.endpointId]),
        );
      }
      this.publish(listener);
    } else {
      const observed = settled;
      listener.cleanup = observed;
      this.observeNative(listener, observed);
      if (!proved(observed)) {
        pendingItems.push(
          'listener:' + listener.listenerId,
          ...observed.pending,
        );
      } else {
        listener.state = 'closed';
        await this.settleWithin(listener, deadline);
        this.releaseClaim(listener);
      }
      this.publish(listener);
    }
    // The projection counts occupancy; anything beyond the delivered set is a
    // pending accept, which is the one item this line reports.
    if (listenerRef(listener).openConnections > listener.delivered.size)
      pendingItems.push('accept:' + listener.listenerId);
    if (!proved(listener.cleanup)) {
      pendingItems.push(...(listener.cleanup?.pending ?? []));
    }
    if (!proved(listener.cleanup) || !listener.durableResolved) {
      pendingItems.push('listener:' + listener.listenerId);
    }
    return success(
      {
        closed: listener.state === 'closed' && listener.released,
        pending: [...new Set(pendingItems)],
      },
      session,
    );
  }
  // ---- status, list, lookup --------------------------------------------

  async status(input: {
    session: string;
    endpointId?: string;
    requestId?: RequestId;
  }): Promise<ToolResult<EndpointDescriptor>> {
    const session = this.services.registry.describe(input.session);
    if (session === null) return failure(this.sessionUnknown(), null);
    this.prune();
    const candidate =
      input.endpointId !== undefined
        ? this.entries.get(input.endpointId)
        : input.requestId !== undefined
          ? this.byRequest.get(input.requestId)
          : undefined;
    if (candidate !== undefined) {
      const deadline =
        this.nowMs() + candidate.limits.endpoints.closeDrainDefaultMs;
      await this.reconcile(candidate, deadline);
    }
    const entry =
      input.endpointId !== undefined
        ? this.entries.get(input.endpointId)
        : input.requestId !== undefined
          ? this.byRequest.get(input.requestId)
          : undefined;
    if (entry === undefined || !this.owns(entry, input.session)) {
      return failure(
        pipeError('ENDPOINT_MISSING', 'lookup', 'no such pipe endpoint'),
        session,
      );
    }
    return success(this.describe(entry), session);
  }

  list(session: string): EndpointDescriptor[] {
    this.prune();
    const descriptor = this.services.registry.describe(session);
    if (descriptor === null) return [];
    return [...this.entries.values()]
      .filter((entry) => this.owns(entry, session))
      .map((entry) => this.describe(entry));
  }

  lookup(requestId: RequestId): EndpointDescriptor | null {
    this.prune();
    const entry = this.byRequest.get(requestId);
    return entry === undefined ? null : this.describe(entry);
  }

  async dispose(): Promise<{
    readonly closed: number;
    readonly pending: string[];
  }> {
    this.closing = true;
    const pending: string[] = [];
    let closed = 0;
    for (const entry of [...this.entries.values()]) {
      if (isListener(entry)) {
        const result = await this.closeListener({
          session: entry.sessionHandle,
          listenerId: entry.listenerId,
          closeConnections: true,
        });
        if (result.ok) pending.push(...result.result.pending);
        closed += 1;
        continue;
      }
      const observation = await this.closeConnectionEntry(
        entry,
        undefined,
        undefined,
      );
      if (!observation.complete) pending.push(...observation.pending);
      closed += 1;
    }
    return { closed, pending: [...new Set(pending)] };
  }

  private prune(): void {
    const now = this.admissionTimestamp();
    for (const entry of [...this.entries.values()]) {
      if (
        entry.retirementAt === null ||
        now < entry.retirementAt ||
        !entry.finalized ||
        !proved(entry.cleanup)
      ) {
        continue;
      }
      this.entries.delete(entry.endpointId);
      if (this.byRequest.get(entry.requestId) === entry) {
        this.byRequest.delete(entry.requestId);
      }
      if (isListener(entry)) this.listeners.delete(entry.listenerId);
    }
  }

  // ---- shared helpers ---------------------------------------------------

  private register(entry: PipeEntry, sessionHandle: string): void {
    this.entries.set(entry.endpointId, entry);
    this.byRequest.set(entry.requestId, entry);
    if (isListener(entry)) this.listeners.set(entry.listenerId, entry);
    entry.abortListener = () => {
      void this.ownerRevoked(entry);
    };
    entry.claim.signal.addEventListener('abort', entry.abortListener, {
      once: true,
    });
    if (entry.claim.signal.aborted) entry.abortListener();
    // The creation deadline bounds the native open only; an established
    // endpoint lives until the session lifecycle or an explicit close.
    void sessionHandle;
  }

  private async ownerRevoked(entry: PipeEntry): Promise<void> {
    if (entry.stopped) return;
    this.requestNativeScope(entry, 'whole');
    entry.stopped = true;
    if (isListener(entry)) {
      await this.closeListener({
        session: entry.sessionHandle,
        listenerId: entry.listenerId,
        closeConnections: true,
      });
      return;
    }
    await this.closeConnectionEntry(entry, undefined, undefined);
  }

  /** Race an observer against an absolute deadline, leaving no stray timer. */
  private async raceDeadline<T>(
    operation: Promise<T>,
    deadline: number,
  ): Promise<T | null> {
    let timer: NodeJS.Timeout | null = null;
    try {
      const expired = new Promise<null>((resolve) => {
        timer = setTimeout(
          () => resolve(null),
          Math.max(0, deadline - this.nowMs()),
        );
        timer.unref();
      });
      return await Promise.race([operation, expired]);
    } finally {
      if (timer !== null) clearTimeout(timer);
    }
  }

  /** One exact cleanupOpen call; a retry waits for it instead of re-asking. */
  private cleanupOpenOnce(
    entry: PipeEntry,
    deadline: number,
  ): Promise<FileCleanupObservation> {
    this.requestNativeScope(entry, 'whole');
    if (entry.openCleanupInFlight !== null) return entry.openCleanupInFlight;
    const transport = this.services.transport;
    const call =
      transport === null
        ? Promise.resolve(pending(['open:' + entry.endpointId]))
        : transport
            .cleanupOpen({
              owner: entry.owner,
              requestId: entry.requestId,
              endpointId: entry.endpointId,
              deadlineNativeMs: deadline,
            })
            .catch((error) => {
              this.observeError(entry, this.asError(error, 'cleanup'));
              return pending(['open:' + entry.endpointId]);
            });
    entry.openCleanupInFlight = call;
    void call
      .then((observed) => {
        this.recordLateOpenCleanup(entry, observed);
      })
      .catch(() => undefined)
      .finally(() => {
        if (entry.openCleanupInFlight === call)
          entry.openCleanupInFlight = null;
      });
    return call;
  }

  private recordLateOpenCleanup(
    entry: PipeEntry,
    observed: FileCleanupObservation,
  ): void {
    this.observeNative(entry, observed);
    entry.cleanup = observed;
    if (isListener(entry)) {
      if (proved(observed) && entry.state === 'opening') entry.state = 'closed';
      this.kickSettlement(entry);
      return;
    }
    entry.lastClose = this.mergeClose(entry.lastClose, {
      scope: 'job',
      complete: observed.complete,
      certainty: observed.certainty,
      pending: [...observed.pending],
      closedDirections: ['out', 'in'],
      disposition: proved(observed) ? 'drained' : 'discarded',
      discarded: [],
    });
    this.releaseClaim(entry);
    this.kickSettlement(entry);
  }

  /** One exact listener close; a retry waits for it instead of re-asking. */
  private listenerCloseOnce(
    entry: ListenerEntry,
    handle: PipeListenerHandle,
    deadline: number,
  ): Promise<FileCleanupObservation> {
    this.requestNativeScope(entry, 'whole');
    if (entry.closeInFlight !== null) return entry.closeInFlight;
    const call = handle.close({ deadlineNativeMs: deadline });
    entry.closeInFlight = call;
    void call
      .then((observed) => {
        entry.cleanup = observed;
        this.observeNative(entry, observed);
        entry.state = proved(observed) ? 'closed' : 'failed';
        this.releaseClaim(entry);
        this.publish(entry);
        this.kickSettlement(entry);
      })
      .catch((error) =>
        this.observeError(entry, this.asError(error, 'cleanup')),
      )
      .finally(() => {
        if (entry.closeInFlight === call) entry.closeInFlight = null;
      });
    return call;
  }

  /** One exact connection close per direction; a retry waits for it. */
  private connectionCloseOnce(
    entry: ConnectionEntry,
    handle: PipeConnectionHandle,
    direction: StreamDirection | undefined,
    deadline: number,
  ): Promise<PipeCloseObservation> {
    const key = direction ?? 'whole';
    this.requestNativeScope(entry, key);
    const existing = entry.closeInFlight.get(key);
    if (existing !== undefined) return existing;
    const offsets = {
      out: entry.readCursor,
      in: entry.ledger?.counters().accepted ?? 0,
    };
    const call = handle.close({
      ...(direction === undefined ? {} : { direction }),
      deadlineNativeMs: deadline,
    });
    entry.closeInFlight.set(key, call);
    void call
      .then((observation) => {
        this.recordCloseFacts(entry, observation, direction, offsets);
      })
      .catch((error) =>
        this.observeError(entry, this.asError(error, 'cleanup')),
      )
      .finally(() => {
        if (entry.closeInFlight.get(key) === call)
          entry.closeInFlight.delete(key);
      });
    return call;
  }

  /** Record late native close facts once, without a duplicate native call. */
  private recordCloseFacts(
    entry: ConnectionEntry,
    observation: PipeCloseObservation,
    direction: StreamDirection | undefined,
    offsets: Readonly<Record<StreamDirection, ExactU64>>,
  ): void {
    const scope = direction ?? 'whole';
    if (proved(observation)) {
      if (
        direction === undefined ||
        observation.closedDirections.includes(direction)
      ) {
        entry.nativeRequestedScopes.set(scope, true);
      }
    } else {
      const proof = this.nativeScopeProof(entry, scope);
      if (proof.available && proof.value.proved)
        entry.nativeRequestedScopes.set(scope, true);
    }
    entry.lastClose = this.mergeClose(entry.lastClose, observation);
    for (const closed of observation.closedDirections) {
      entry.closedDirections.add(closed);
      if (!entry.finalOffsets.has(closed)) {
        entry.finalOffsets.set(closed, offsets[closed]);
      }
    }
    if (direction === undefined || entry.closedDirections.size >= 2) {
      entry.cleanup = {
        complete: entry.lastClose.complete,
        certainty: entry.lastClose.certainty,
        pending: [...entry.lastClose.pending],
      };
      // The merged legacy record may combine an uncertain earlier direction
      // with a proved later direction. Only the exact scope above grants
      // diagnostic proof; the merged record is not a fresh whole-scope fact.
      this.recordNativeCleanup(entry, entry.lastClose);
    }
    this.publish(entry);
    if (direction === undefined || entry.closedDirections.size >= 2) {
      this.kickSettlement(entry);
    }
  }

  /** Truthful observation while a native close is still held. */
  private pendingNative(
    entry: ConnectionEntry,
    direction: StreamDirection | undefined,
  ): PipeCloseObservation {
    const closedDirections =
      direction === undefined
        ? [...entry.closedDirections]
        : [...entry.closedDirections].filter((value) => value === direction);
    const waiting = pending(['native:' + entry.endpointId]);
    return {
      scope: 'job',
      complete: false,
      certainty: waiting.certainty,
      pending: waiting.pending,
      closedDirections,
      disposition: 'discarded',
      discarded: [],
    };
  }

  /** Only the exact durable record of this endpoint may be adopted. */
  private isOwnRecord(entry: PipeEntry, found: AdmissionRecord): boolean {
    if (found.requestId !== entry.requestId) return false;
    if (found.kind !== 'endpoint') return false;
    if (found.canonicalHash !== entry.canonicalHash) return false;
    if (found.workerIncarnation !== null) return false;
    if (found.configVersion !== entry.configVersion) return false;
    if (found.owner === null) return false;
    if (
      found.owner.hostId !== entry.owner.hostId ||
      found.owner.brokerInstance !== entry.owner.brokerInstance ||
      found.owner.sessionId !== entry.owner.sessionId ||
      found.owner.generation !== entry.owner.generation
    ) {
      return false;
    }
    if (found.lookup.lookupKind !== 'endpoint') return false;
    return found.lookup.endpoint.endpointId === entry.endpointId;
  }

  /** Record the latest authoritative native observation, separate from tags. */
  private recordNativeCleanup(
    entry: PipeEntry,
    observation: FileCleanupObservation,
  ): void {
    entry.nativeCleanup = {
      complete: observation.complete,
      certainty: observation.certainty,
      pending: [...observation.pending],
    };
  }

  private observeNative(
    entry: PipeEntry,
    observation: FileCleanupObservation,
  ): void {
    this.recordNativeCleanup(entry, observation);
    if (proved(observation)) {
      for (const scope of entry.nativeRequestedScopes.keys())
        entry.nativeRequestedScopes.set(scope, true);
    } else {
      for (const scope of entry.nativeRequestedScopes.keys()) {
        if (entry.nativeRequestedScopes.get(scope)) continue;
        const proof = this.nativeScopeProof(entry, scope);
        if (proof.available && proof.value.proved)
          entry.nativeRequestedScopes.set(scope, true);
      }
    }
  }

  /** Native work is proved absent or proved cleaned; nothing else resolves. */
  private nativeProved(entry: PipeEntry): boolean {
    if (entry.nativeCleanup !== null) return proved(entry.nativeCleanup);
    return entry.nativeAbsent;
  }

  /** Pump, live read, writes and every borrow must be settled before resolve. */
  private ioSettled(entry: ConnectionEntry): boolean {
    if (entry.pump !== null && !entry.pumpSettled) return false;
    if (entry.liveReadInFlight) return false;
    if (entry.writeInFlight > 0) return false;
    return entry.borrows.size === 0;
  }

  /**
   * Durable resolve is gated on native proof plus, for connections, capture
   * finalization and settled I/O. The terminal transition is not gated.
   */
  private canResolve(entry: PipeEntry): boolean {
    if (!this.nativeProved(entry)) return false;
    if (entry.role !== 'connection') return true;
    if (!entry.captureFinalized) return false;
    return this.ioSettled(entry);
  }

  /** A late I/O or borrow settlement can finish a retained completion. */
  private kickSettlement(entry: PipeEntry): void {
    if (!entry.stopped && !(entry.role === 'connection' && entry.ownerClosed))
      return;
    if (
      entry.role === 'connection'
        ? entry.completion !== null
        : entry.resolveInFlight !== null
    ) {
      entry.settlementRequested = true;
      return;
    }
    void this.settleWithin(
      entry,
      this.nowMs() + entry.limits.endpoints.closeDrainDefaultMs,
    );
  }

  private resumeRequestedSettlement(entry: PipeEntry): void {
    if (!entry.settlementRequested) return;
    entry.settlementRequested = false;
    if (!entry.released) queueMicrotask(() => this.kickSettlement(entry));
  }

  private clearAdmissionPending(entry: PipeEntry): void {
    const current = entry.cleanup;
    if (current === null) return;
    const tag = 'admission:' + entry.endpointId;
    if (!current.pending.includes(tag)) return;
    const remaining = current.pending.filter((item) => item !== tag);
    if (remaining.length > 0) {
      entry.cleanup = {
        complete: false,
        certainty: 'uncertain',
        pending: remaining,
      };
      return;
    }
    entry.cleanup = this.nativeProved(entry)
      ? { complete: true, certainty: 'proved', pending: [] }
      : {
          complete: false,
          certainty: 'uncertain',
          pending: ['cleanup:' + entry.endpointId],
        };
  }

  /** Name the phase that still blocks durable resolution. */
  private markResolutionPending(entry: PipeEntry): void {
    if (entry.record === null) {
      if (!entry.submissionProved)
        this.markPending(entry, 'admission:' + entry.endpointId);
      return;
    }
    if (!this.nativeProved(entry)) {
      this.markPending(entry, 'cleanup:' + entry.endpointId);
      return;
    }
    if (entry.role === 'connection') {
      if (entry.capture !== null && !entry.captureFinalized) {
        this.markPending(entry, 'capture:' + entry.endpointId);
        return;
      }
      if (!this.ioSettled(entry)) {
        this.markPending(entry, 'io:' + entry.endpointId);
        return;
      }
    }
    this.markPending(entry, 'admission:' + entry.endpointId);
  }

  /** Union new uncertainty with whatever cleanup evidence already exists. */
  private markPending(entry: PipeEntry, tag: string): void {
    const items = new Set<string>([tag]);
    for (const item of entry.cleanup?.pending ?? []) items.add(item);
    entry.cleanup = pending([...items]);
  }

  /** Capacity is released only when every completion phase settled truthfully. */
  private releasable(entry: PipeEntry): boolean {
    if (entry.released) return false;
    if (!proved(entry.cleanup)) return false;
    if (entry.record !== null) {
      if (!entry.durableResolved) return false;
    } else if (!entry.submissionProved) {
      // Absence of a record is not proof of no submission.
      return false;
    }
    if (entry.role === 'connection') {
      if (entry.capture !== null && !entry.captureFinalized) return false;
      if (entry.reservation !== null && !entry.reservationReleased)
        return false;
    }
    return true;
  }

  private releaseClaim(entry: PipeEntry): void {
    if (!this.releasable(entry)) return;
    entry.claim.release();
    entry.released = true;
    this.forgetDelivered(entry);
    entry.retirementAt =
      this.admissionTimestamp() + entry.limits.records.completedRetentionMs;
  }

  /**
   * Capacity is occupancy: a connection that is released no longer counts
   * toward its listener's maxConnections, and a rejected open never counted.
   * The set stays for closeConnections until the connection is proved settled,
   * so this runs only at the single release point.
   */
  private forgetDelivered(entry: PipeEntry): void {
    if (entry.role !== 'connection' || entry.listenerId === null) return;
    entry.ledger?.dispose();
    this.listeners.get(entry.listenerId)?.delivered.delete(entry.endpointId);
  }

  /**
   * Single retained settlement for one endpoint: capture finalization, durable
   * terminal/resolve and output release. Observers race their own deadline
   * against the same promise, so a timeout never cancels or duplicates work.
   */
  private settlement(entry: PipeEntry): Promise<void> {
    return entry.role === 'connection'
      ? this.completion(entry)
      : this.resolveEntry(entry);
  }

  private completion(entry: ConnectionEntry): Promise<void> {
    if (entry.completion === null) {
      entry.completion = this.runCompletion(entry).finally(() => {
        entry.completion = null;
        this.resumeRequestedSettlement(entry);
      });
    }
    return entry.completion;
  }

  private async runCompletion(entry: ConnectionEntry): Promise<void> {
    if (entry.capture !== null) {
      if (!entry.captureFinalized) {
        try {
          this.endForced(entry.capture, entry.readCursor);
          const finalized = await entry.capture.finalizeSinks();
          if (finalized.ok) entry.captureFinalized = true;
          else this.adoptError(entry, finalized.error);
        } catch (error) {
          this.adoptError(entry, this.asError(error, 'cleanup'));
        }
        if (!entry.captureFinalized) {
          this.markPending(entry, 'capture:' + entry.endpointId);
        }
        try {
          await entry.capture.owningTerminal(
            this.services.admission.retryTimestamp(),
          );
        } catch {
          // Terminal instant is evidence, not a durability claim.
        }
      }
    } else {
      entry.captureFinalized = true;
    }
    await this.resolveEntry(entry);
    if (!entry.durableResolved) {
      this.markResolutionPending(entry);
    }
    if (
      entry.reservation !== null &&
      entry.durableResolved &&
      entry.record !== null &&
      !entry.reservationReleased
    ) {
      try {
        const released = await entry.reservation.releaseAfterResolution(
          entry.record,
        );
        if (released.ok) entry.reservationReleased = true;
        else {
          this.observeError(entry, released.error);
          this.markPending(entry, 'output:' + entry.endpointId);
        }
      } catch (error) {
        this.observeError(entry, this.asError(error, 'cleanup'));
        this.markPending(entry, 'output:' + entry.endpointId);
      }
    }
    if (entry.reservation === null) entry.reservationReleased = true;
    const close = entry.lastClose;
    const durable =
      entry.record === null ? entry.submissionProved : entry.durableResolved;
    if (
      close !== null &&
      close.complete &&
      close.certainty === 'proved' &&
      close.pending.length === 0 &&
      entry.captureFinalized &&
      entry.reservationReleased &&
      durable
    ) {
      entry.cleanup = { complete: true, certainty: 'proved', pending: [] };
    }
    entry.finalized = proved(entry.cleanup);
    this.releaseClaim(entry);
    this.publish(entry);
  }

  private async settleWithin(
    entry: PipeEntry,
    deadline: number,
  ): Promise<boolean> {
    const settled = await this.raceDeadline(
      this.settlement(entry).then(
        () => true,
        () => false,
      ),
      deadline,
    );
    if (settled !== true) {
      if (
        entry.role === 'connection' &&
        entry.capture !== null &&
        !entry.captureFinalized
      ) {
        this.markPending(entry, 'capture:' + entry.endpointId);
      }
      if (entry.record !== null && !entry.durableResolved) {
        this.markResolutionPending(entry);
      }
      if (!this.nativeProved(entry)) {
        this.markPending(entry, 'cleanup:' + entry.endpointId);
      }
      if (
        entry.role === 'connection' &&
        entry.reservation !== null &&
        !entry.reservationReleased
      ) {
        this.markPending(entry, 'output:' + entry.endpointId);
      }
    }
    return settled === true;
  }

  /** Durable terminal/resolve only; capture and output release stay separate. */
  private resolveEntry(entry: PipeEntry): Promise<void> {
    if (entry.resolveInFlight === null) {
      entry.resolveInFlight = this.commitDurable(entry).finally(() => {
        entry.resolveInFlight = null;
        if (entry.role === 'listener') this.resumeRequestedSettlement(entry);
      });
    }
    return entry.resolveInFlight;
  }

  /** Adopt the exact durable record after an uncertain transition outcome. */
  private async refreshRecord(entry: PipeEntry): Promise<boolean> {
    try {
      const found = await this.services.admission.lookup(entry.requestId);
      if (found === null) return false;
      if (!this.isOwnRecord(entry, found)) return false;
      entry.record = found;
      entry.recordVersion = found.version;
      return true;
    } catch {
      return false;
    }
  }

  private adoptDurable(entry: PipeEntry): void {
    if (entry.record === null) return;
    if (
      entry.record.phase === 'terminal' ||
      entry.record.phase === 'lost' ||
      entry.record.lifecycleResolvedAt !== null
    ) {
      entry.terminalCommitted = true;
    }
    if (entry.record.lifecycleResolvedAt !== null) entry.durableResolved = true;
  }

  private async commitDurable(entry: PipeEntry): Promise<void> {
    if (entry.durableResolved || entry.record === null) return;
    const lookup = {
      lookupKind: 'endpoint' as const,
      endpoint: this.describe(entry),
    };
    try {
      if (!entry.terminalCommitted) {
        const known = entry.record;
        if (
          known.phase === 'terminal' ||
          known.phase === 'lost' ||
          known.lifecycleResolvedAt !== null
        ) {
          entry.terminalCommitted = true;
        } else {
          const terminal = await this.services.admission.transition(
            {
              requestId: entry.requestId,
              version: known.version,
              owner: known.owner,
              workerIncarnation: null,
            },
            { kind: 'terminal', lookup },
          );
          if (terminal.kind !== 'committed') {
            this.observeError(entry, terminal.error);
            // An uncertain CAS is not a failed one: adopt the exact durable
            // record and continue without replaying a transition it committed.
            if (await this.refreshRecord(entry)) {
              this.adoptDurable(entry);
              if (entry.durableResolved) return;
              if (entry.terminalCommitted) return this.commitDurable(entry);
            }
            this.markPending(entry, 'admission:' + entry.endpointId);
            return;
          }
          entry.record = terminal.record;
          entry.recordVersion = terminal.record.version;
          entry.terminalCommitted = true;
        }
      }
      if (entry.record.lifecycleResolvedAt !== null) {
        entry.durableResolved = true;
        this.clearAdmissionPending(entry);
        this.releaseClaim(entry);
        this.publish(entry);
        return;
      }
      // Resolve and the reservation release it licenses wait for native proof,
      // capture finalization and settled I/O even though terminal already committed.
      if (!this.canResolve(entry)) return;
      const resolved = await this.services.admission.transition(
        {
          requestId: entry.requestId,
          version: entry.record.version,
          owner: entry.record.owner,
          workerIncarnation: null,
        },
        { kind: 'resolve', lookup },
      );
      if (resolved.kind !== 'committed') {
        this.observeError(entry, resolved.error);
        if (await this.refreshRecord(entry)) {
          this.adoptDurable(entry);
          if (entry.durableResolved) {
            this.clearAdmissionPending(entry);
            this.releaseClaim(entry);
            this.publish(entry);
            return;
          }
        }
        this.markPending(entry, 'admission:' + entry.endpointId);
        return;
      }
      entry.record = resolved.record;
      entry.recordVersion = resolved.record.version;
      entry.durableResolved = true;
      this.clearAdmissionPending(entry);
      this.releaseClaim(entry);
      this.publish(entry);
    } catch (error) {
      this.observeError(entry, this.asError(error, 'cleanup'));
      this.markPending(entry, 'admission:' + entry.endpointId);
    }
  }

  private async shutdownConnection(
    entry: ConnectionEntry,
    closeNative: boolean,
  ): Promise<void> {
    this.requestNativeScope(entry, 'whole');
    entry.stopped = true;
    entry.ownerClosed = true;
    entry.opened.resolve();
    const deadline = this.nowMs() + entry.limits.endpoints.closeDrainDefaultMs;
    if (entry.handle !== null && closeNative) {
      const observation = await this.raceDeadline(
        this.connectionCloseOnce(entry, entry.handle, undefined, deadline),
        deadline,
      );
      if (observation === null)
        this.markPending(entry, 'native:' + entry.endpointId);
    } else if (entry.handle === null) {
      // A failed native open is not absence proof: reconcile the exact owner.
      const observed = await this.raceDeadline(
        this.cleanupOpenOnce(entry, deadline),
        deadline,
      );
      if (observed === null) {
        this.markPending(entry, 'native:' + entry.endpointId);
      } else {
        entry.cleanup = observed;
        this.observeNative(entry, observed);
      }
    }
    entry.state = entry.error === null ? 'closed' : 'failed';
    if (entry.record !== null && entry.recordVersion > 0) {
      await this.settleWithin(entry, deadline);
    } else {
      entry.cleanup = entry.cleanup ?? {
        complete: true,
        certainty: 'proved',
        pending: [],
      };
      entry.finalized = entry.cleanup.complete;
    }
    this.releaseClaim(entry);
    this.publish(entry);
  }

  private async shutdownListener(
    entry: ListenerEntry,
    closeNative: boolean,
  ): Promise<void> {
    this.requestNativeScope(entry, 'whole');
    entry.stopped = true;
    entry.opened.resolve();
    const deadline = this.nowMs() + entry.limits.endpoints.closeDrainDefaultMs;
    if (entry.handle !== null && closeNative) {
      const observed = await this.raceDeadline(
        this.listenerCloseOnce(entry, entry.handle, deadline),
        deadline,
      );
      if (observed === null)
        this.markPending(entry, 'native:' + entry.endpointId);
    } else if (entry.handle === null) {
      const observed = await this.raceDeadline(
        this.cleanupOpenOnce(entry, deadline),
        deadline,
      );
      if (observed === null)
        this.markPending(entry, 'native:' + entry.endpointId);
      else {
        entry.cleanup = observed;
        this.observeNative(entry, observed);
      }
    }
    entry.state = entry.error === null ? 'closed' : 'failed';
    if (entry.record !== null && entry.recordVersion > 0) {
      await this.settleWithin(entry, deadline);
    } else {
      entry.cleanup = entry.cleanup ?? {
        complete: true,
        certainty: 'proved',
        pending: [],
      };
      entry.finalized = entry.cleanup.complete;
    }
    this.releaseClaim(entry);
    this.publish(entry);
  }

  private connection(
    session: string,
    endpointId: string,
  ):
    | { ok: true; value: ConnectionEntry }
    | { ok: false; error: OperationError } {
    const descriptor = this.services.registry.describe(session);
    if (descriptor === null) {
      return { ok: false, error: this.sessionUnknown() };
    }
    const entry = this.entries.get(endpointId);
    if (entry === undefined || entry.role !== 'connection') {
      return {
        ok: false,
        error: pipeError(
          'ENDPOINT_MISSING',
          'lookup',
          'no such pipe connection',
        ),
      };
    }
    if (!this.owns(entry, session)) {
      return { ok: false, error: this.conflict() };
    }
    return { ok: true, value: entry };
  }

  private owns(entry: PipeEntry, session: string): boolean {
    const descriptor = this.services.registry.describe(session);
    return (
      descriptor !== null &&
      entry.owner.hostId === descriptor.hostId &&
      entry.owner.brokerInstance === descriptor.brokerInstance &&
      entry.owner.sessionId === descriptor.sessionId &&
      entry.owner.generation === descriptor.generation
    );
  }

  private describe(
    entry: PipeEntry,
    endpointKind?: 'pipe-listener' | 'pipe-connection',
  ): EndpointDescriptor {
    const kind =
      endpointKind ?? (isListener(entry) ? 'pipe-listener' : 'pipe-connection');
    const connection = isListener(entry) ? null : entry;
    const streams =
      connection === null
        ? []
        : connection.streams.map((stream) => ({
            ...stream,
            owner: { ...stream.owner },
          }));
    const counters =
      connection === null
        ? { accepted: 0, written: 0, peerRead: null, retained: 0, discarded: 0 }
        : this.connectionCounters(connection);
    const capture = connection?.capture?.snapshot() ?? null;
    const endpoint: FileEndpoint | null = isListener(entry)
      ? (entry.resolvedEndpoint ?? null)
      : entry.endpoint;
    return {
      endpointId: entry.endpointId,
      requestId: entry.requestId,
      owner: { ...entry.owner },
      workerIncarnation:
        connection === null
          ? (entry.handle?.workerIncarnation ?? null)
          : (entry.handle?.workerIncarnation ?? null),
      state: entry.state,
      kind,
      listenerId: isListener(entry) ? entry.listenerId : entry.listenerId,
      endpoint,
      streams,
      consumerMode: entry.state === 'opening' ? null : entry.consumerMode,
      retainedRange:
        capture === null
          ? null
          : { start: 0, end: capture.status.counters.accepted },
      capture: capture?.status.artifact ?? null,
      createdAt: entry.createdAtIso,
      deadlineAt: entry.deadlineAt,
      counters,
      error: entry.error,
    };
  }

  private connectionCounters(entry: ConnectionEntry): ByteCounters {
    if (entry.ledger !== null) return entry.ledger.counters();
    if (entry.capture !== null) {
      return { ...entry.capture.snapshot().status.counters };
    }
    return {
      accepted: entry.readCursor,
      written: entry.readCursor,
      peerRead: null,
      retained: 0,
      discarded: 0,
    };
  }

  private projectStreams(
    entry: ConnectionEntry,
    handle: PipeConnectionHandle,
  ): StreamRef[] {
    return (['out', 'in'] as StreamDirection[]).map((direction) => ({
      owner: { ...entry.owner },
      workerIncarnation: handle.workerIncarnation,
      operationId: null,
      endpointId: entry.endpointId,
      streamNumber: handle.streamNumber,
      kind: 'pipe' as const,
      direction,
      media: 'bytes' as const,
      halfClose: 'unsupported' as const,
      finalOffset: entry.finalOffsets.get(direction) ?? null,
    }));
  }

  private streamFor(
    entry: ConnectionEntry,
    direction: StreamDirection,
  ): StreamRef {
    const stream = entry.streams.find((value) => value.direction === direction);
    if (stream === undefined)
      throw pipeError('ENDPOINT_CLOSED', 'write', 'the direction is not open');
    return stream;
  }

  private streamMatches(
    entry: ConnectionEntry,
    streamNumber: ExactU64,
    direction: StreamDirection,
  ): boolean {
    return entry.streams.some(
      (stream) =>
        stream.streamNumber === streamNumber && stream.direction === direction,
    );
  }

  private captureOrigin(
    entry: ConnectionEntry,
    handle: PipeConnectionHandle,
  ): ArtifactOrigin {
    return {
      kind: 'endpoint',
      endpointKind: 'pipe-connection',
      endpointId: entry.endpointId,
      requestId: entry.requestId,
      owner: { ...entry.owner },
      workerIncarnation: null,
      streamNumber: handle.streamNumber,
      direction: 'out',
    };
  }

  private captureStream(
    entry: ConnectionEntry,
    handle: PipeConnectionHandle,
  ): StreamRef {
    return {
      owner: { ...entry.owner },
      workerIncarnation: null,
      operationId: null,
      endpointId: entry.endpointId,
      streamNumber: handle.streamNumber,
      kind: 'pipe',
      direction: 'out',
      media: 'bytes',
      halfClose: 'unsupported',
      finalOffset: null,
    };
  }

  private retainedDescriptor(
    record: AdmissionRecord,
    hash: string | null,
    session: SessionDescriptor | null,
  ): ToolResult<EndpointDescriptor> {
    if (record.kind !== 'endpoint' || record.lookup.lookupKind !== 'endpoint') {
      return failure(this.conflict(), session);
    }
    if (hash !== null && record.canonicalHash !== hash) {
      return failure(this.conflict(), session);
    }
    if (
      session === null ||
      record.owner === null ||
      record.owner.hostId !== session.hostId ||
      record.owner.brokerInstance !== session.brokerInstance ||
      record.owner.sessionId !== session.sessionId ||
      record.owner.generation !== session.generation
    ) {
      return failure(
        pipeError(
          'ENDPOINT_MISSING',
          'lookup',
          'the retained record belongs to another owner',
        ),
        session,
      );
    }
    const live = this.byRequest.get(record.requestId);
    if (live !== undefined) return success(this.describe(live), session);
    return success(
      { ...record.lookup.endpoint, owner: { ...record.lookup.endpoint.owner } },
      session,
    );
  }

  private publish(entry: PipeEntry): void {
    entry.version += 1;
    for (const waiter of [...entry.waiters]) waiter();
    entry.waiters.clear();
  }

  private nowMs(): number {
    return this.services.transport?.clock().nowMs() ?? performance.now();
  }

  private admissionTimestamp(): number {
    return this.services.admission.retryTimestamp();
  }

  /** Record actual failures once per adopted occurrence, never during projection. */
  private adoptError(
    entry: PipeEntry,
    failure: OperationError,
    replace = false,
    newOccurrence = false,
  ): void {
    const previous = entry.error;
    if (replace || previous === null) entry.error = failure;
    this.observeError(entry, failure, previous, newOccurrence);
  }

  private observeError(
    entry: PipeEntry,
    failure: OperationError,
    previous: OperationError | null = entry.error,
    newOccurrence = false,
  ): void {
    if (
      !newOccurrence &&
      (entry.diagnosticError === failure || previous === failure)
    )
      return;
    entry.diagnosticError = failure;
    try {
      const observer = this.services.diagnostics;
      if (
        observer === undefined ||
        !ERROR_CODES.includes(failure.code) ||
        ![
          'admission',
          'queue',
          'launch',
          'running',
          'read',
          'write',
          'close',
          'cleanup',
          'artifact',
          'lookup',
          'drain',
        ].includes(failure.phase)
      )
        return;
      const borrow = isListener(entry)
        ? null
        : failure.phase === 'read'
          ? entry.borrows.get('out')
          : failure.phase === 'write'
            ? entry.borrows.get('in')
            : null;
      const fact: DiagnosticErrorFact = {
        code: failure.code,
        phase: failure.phase,
        at: new Date().toISOString(),
        requestId: entry.requestId,
        ...(borrow == null ? {} : { operationId: borrow.operationId }),
        owner: {
          sessionId: entry.owner.sessionId,
          generation: entry.owner.generation,
        },
        ...(failure.certainty === 'proved' || failure.certainty === 'uncertain'
          ? { certainty: failure.certainty }
          : {}),
        ...((typeof failure.nativeCode === 'number' &&
          Number.isSafeInteger(failure.nativeCode)) ||
        (typeof failure.nativeCode === 'string' &&
          DIAGNOSTIC_NATIVE_CODES.has(failure.nativeCode))
          ? { nativeCode: failure.nativeCode }
          : {}),
        ...(failure.cleanup == null ||
        ![null, 'job', 'cgroup', 'process-group'].includes(
          failure.cleanup.scope,
        ) ||
        typeof failure.cleanup.complete !== 'boolean'
          ? {}
          : {
              cleanup: {
                scope: failure.cleanup.scope,
                complete: failure.cleanup.complete,
              },
            }),
      };
      const capture = isListener(entry) ? null : entry.capture;
      const retainedBytes =
        capture?.snapshot().status.counters.retained ??
        failure.partialOutput?.retainedBytes;
      observer.error(
        typeof retainedBytes === 'number' &&
          Number.isSafeInteger(retainedBytes) &&
          retainedBytes >= 0
          ? { ...fact, partialOutput: { retainedBytes } }
          : fact,
      );
    } catch {
      // Diagnostics cannot change ownership, first cause or cleanup.
    }
  }

  private asError(
    error: unknown,
    phase: OperationError['phase'],
  ): OperationError {
    if (
      typeof error === 'object' &&
      error !== null &&
      'code' in error &&
      'message' in error
    ) {
      return error as OperationError;
    }
    return pipeError(
      'ENDPOINT_BROKEN',
      phase,
      error instanceof Error ? error.message : 'pipe endpoint failed',
      { certainty: 'uncertain' },
    );
  }

  private conflict(): OperationError {
    return pipeError(
      'REQUEST_CONFLICT',
      'admission',
      'the request identity belongs to another resource',
    );
  }

  private sessionUnknown(): OperationError {
    return pipeError('SESSION_UNKNOWN', 'admission', 'Unknown session handle.');
  }

  private closingError(): OperationError {
    return pipeError(
      'OPERATION_TERMINAL',
      'admission',
      'the pipe registry is closing',
      { certainty: 'proved' },
    );
  }

  private transportUnavailable(): OperationError {
    // The transport's own detail names a worker denial; a null transport has none.
    const detail = this.services.transport?.capabilities().detail ?? null;
    return pipeError(
      'CAPABILITY_UNAVAILABLE',
      'launch',
      detail === null
        ? 'the native pipe transport is not connected'
        : `the native pipe transport is not connected: ${detail}`,
      {
        capability: 'io.pipe.local-duplex',
        certainty: 'proved',
      },
    );
  }
}

function validateCommon(
  input: {
    requestId?: unknown;
    endpoint?: unknown;
    consumerMode?: unknown;
    deadlineMs?: unknown;
  },
  kind: 'listen' | 'connect',
  host: 'windows-pipe' | 'unix-socket',
): OperationError | null {
  if (
    typeof input.requestId !== 'string' ||
    input.requestId.length === 0 ||
    input.requestId.length > 256 ||
    input.requestId.includes('\0')
  ) {
    return pipeError(
      'ARGUMENT_INVALID',
      'admission',
      `${kind} requires a bounded requestId`,
    );
  }
  const endpoint = input.endpoint as Record<string, unknown> | undefined;
  if (
    typeof endpoint !== 'object' ||
    endpoint === null ||
    typeof endpoint['kind'] !== 'string'
  ) {
    return pipeError(
      'ARGUMENT_INVALID',
      'admission',
      `${kind} requires an endpoint`,
    );
  }
  if (endpoint['kind'] === 'fifo') {
    const direction = endpoint['direction'];
    if (direction !== 'read' && direction !== 'write') {
      return pipeError(
        'ARGUMENT_INVALID',
        'admission',
        'a one-way endpoint needs a read or write direction',
      );
    }
    if (
      typeof endpoint['path'] !== 'string' ||
      endpoint['path'].length === 0 ||
      endpoint['path'].includes('\0')
    ) {
      return pipeError(
        'ARGUMENT_INVALID',
        'admission',
        'a one-way endpoint needs a bounded path',
      );
    }
    // A writable-only endpoint has no readable side to retain (CAP-07).
    if (direction === 'write' && input.consumerMode === 'retained') {
      return pipeError(
        'CONSUMER_MODE_UNSUPPORTED',
        'admission',
        'a writable-only endpoint cannot retain output',
        { certainty: 'proved' },
      );
    }
  }
  if (endpoint['kind'] === 'local') {
    if (typeof endpoint['name'] !== 'string' || endpoint['name'].length === 0) {
      return pipeError(
        'ARGUMENT_INVALID',
        'admission',
        'local endpoints need a bounded name',
      );
    }
  } else if (endpoint['kind'] === 'fifo') {
    // Shape validated above; the worker owns the platform path form.
  } else if (
    endpoint['kind'] === 'windows-pipe' ||
    endpoint['kind'] === 'unix-socket'
  ) {
    if (endpoint['kind'] !== host) {
      // platforms.md:72: an explicit kind requests exact semantics and a
      // foreign path is not reinterpreted. api.md:1430 names this refusal.
      return pipeError(
        'ENDPOINT_UNSUPPORTED',
        'admission',
        `the ${endpoint['kind']} endpoint kind is not provided by this host`,
        { capability: 'io.pipe.local-duplex', certainty: 'proved' },
      );
    }
    if (
      typeof endpoint['path'] !== 'string' ||
      endpoint['path'].length === 0 ||
      endpoint['path'].includes('\0')
    ) {
      return pipeError(
        'ARGUMENT_INVALID',
        'admission',
        'explicit endpoints need a bounded path',
      );
    }
  } else {
    return pipeError(
      'ENDPOINT_UNSUPPORTED',
      'admission',
      'unsupported endpoint kind',
      {
        capability: 'io.pipe.local-duplex',
      },
    );
  }
  if (
    input.consumerMode !== undefined &&
    input.consumerMode !== 'live' &&
    input.consumerMode !== 'retained'
  ) {
    return pipeError(
      'ARGUMENT_INVALID',
      'admission',
      'consumerMode must be live or retained',
    );
  }
  if (
    input.deadlineMs !== undefined &&
    (!Number.isSafeInteger(input.deadlineMs) ||
      (input.deadlineMs as number) <= 0)
  ) {
    return pipeError(
      'ARGUMENT_INVALID',
      'admission',
      'deadlineMs must be a positive exact count',
    );
  }
  return null;
}

export function createPipeEndpointRegistry(
  services: PipeServices,
): PipeEndpointRegistry {
  return new PipeEndpointRegistry(services);
}
