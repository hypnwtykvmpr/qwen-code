import { constants as diagnosticOsConstants } from 'node:os';
import { ERROR_CODES } from './types.js';
import type { DiagnosticErrorFact } from './diagnostics.js';
/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Standalone file endpoints: session-owned resources, not operations.
 *
 * The registry owns lifecycle, admission, budget and retained capture. Stream
 * numbers come only from EndpointIdentityBackend and file bytes only from
 * FileEndpointBackend; this module never mints an identity and never touches a
 * file itself.
 */

import { createHash, randomBytes } from 'node:crypto';

import type {
  AdmissionCandidate,
  AdmissionRecord,
  AdmissionService,
} from './admission-types.js';
import { lookupForStart } from './admission-types.js';
import type {
  EndpointBinding,
  EndpointIdentityBackend,
  FileCleanupObservation,
  FileEndpointBackend,
  FileReadOutcome,
  FileSinkHandle,
  FileSourceHandle,
} from './endpoint-contract.js';
import type { WriteOutcome } from './process-contract.js';
import type {
  OutputCapture,
  OutputReservation,
  OutputStore,
} from './output-contract.js';
import type {
  EndpointClaimHandle,
  ManagedCapture,
} from '../sessions/managed-operations.js';
import type { SessionResult } from '../sessions/registry.js';
import type {
  BorrowedFileEndpoint,
  BorrowedFileSink,
  BorrowedFileSource,
} from './endpoint-borrow-contract.js';
import { WriteLedger } from './writes.js';
import type {
  ArtifactOrigin,
  ByteCounters,
  ConsumerMode,
  EndpointDescriptor,
  EndpointState,
  ExactU64,
  Iso8601,
  LimitSet,
  OperationError,
  Owner,
  RequestId,
  SessionDescriptor,
  StreamRef,
  ToolResult,
} from './types.js';
import { failure, success } from './response.js';
import type {
  NativeDiagnosticObservation,
  NativeDiagnosticOwner,
  NativeEndpointDiagnosticProvider,
  NativeEndpointScopeObservation,
} from './native-diagnostics.js';

const DIAGNOSTIC_NATIVE_CODES: ReadonlySet<string> = new Set([
  ...ERROR_CODES,
  'DEADLINE_ELAPSED',
  ...Object.keys(diagnosticOsConstants.errno),
]);

export interface EndpointSessionRegistry {
  describe(handle: string): SessionDescriptor | null;
  captureManagedConfiguration(handle: string):
    | {
        ok: true;
        result: ManagedCapture;
      }
    | {
        ok: false;
        error: OperationError;
      };
  acquireEndpoint(
    handle: string,
    endpointId: string,
    requestId: string,
    resources: { processes: number; streams: number; ptys: number },
  ): Promise<SessionResult<EndpointClaimHandle>>;
}

export interface EndpointServices {
  readonly registry: EndpointSessionRegistry;
  readonly admission: AdmissionService;
  readonly output: OutputStore;
  readonly diagnostics?: { error(fact: DiagnosticErrorFact): void };
  readonly identity:
    | (EndpointIdentityBackend & NativeEndpointDiagnosticProvider)
    | null;
  readonly files: FileEndpointBackend | null;
}

export type FileEndpointKind = 'file-source' | 'file-sink';

export interface EndpointCreateInput {
  readonly session: string;
  readonly requestId: RequestId;
  readonly spec: {
    readonly kind: FileEndpointKind;
    readonly path: string;
    readonly overwrite?: boolean;
  };
  readonly deadlineMs?: number;
  readonly consumerMode?: ConsumerMode;
  /** Bounded wait for the native open before returning an opening record. */
  readonly waitMs?: number;
}

export interface EndpointCloseResult {
  /** True only when cleanup is proved complete and durable ownership resolved. */
  readonly closed: boolean;
  readonly state: EndpointState;
  readonly disposition: 'drained' | 'discarded';
  readonly committed: boolean | null;
  readonly bytes: ExactU64;
  readonly partialPath: string | null;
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
    const timer = setTimeout(resolve, milliseconds);
    timer.unref();
  });
}

function endpointError(
  code: OperationError['code'],
  phase: OperationError['phase'],
  message: string,
  extra: Partial<OperationError> = {},
): OperationError {
  return { code, phase, message, retryable: false, ...extra };
}

function canonicalHash(
  session: string,
  requestId: string,
  spec: EndpointCreateInput['spec'],
  consumerMode: ConsumerMode,
  deadlineMs: number,
): string {
  return createHash('sha256')
    .update(
      JSON.stringify([
        session,
        requestId,
        spec.kind,
        spec.path,
        spec.overwrite ?? false,
        consumerMode,
        deadlineMs,
      ]),
    )
    .digest('hex');
}

interface EndpointEntry {
  readonly endpointId: string;
  readonly requestId: RequestId;
  readonly owner: Owner;
  readonly kind: FileEndpointKind;
  readonly path: string;
  readonly overwrite: boolean;
  readonly consumerMode: ConsumerMode;
  readonly createdAtIso: Iso8601;
  readonly deadlineAt: Iso8601;
  readonly deadlineNativeMs: number;
  readonly limits: LimitSet;
  readonly configVersion: number;
  readonly canonicalHash: string;
  readonly claim: EndpointClaimHandle;
  readonly stop: AbortController;
  readonly opened: Deferred;
  openAttempted: boolean;
  identityAttempted: boolean;
  openingSettled: boolean;
  nativeIdentityRequested: boolean;
  nativeIdentityProved: boolean;
  readCursor: ExactU64;
  writeInFlight: number;
  borrow: {
    readonly operationId: string;
    readonly direction: 'out' | 'in';
    readonly controller: AbortController;
    /** Set synchronously when a release starts; new I/O is refused. */
    releasing: boolean;
    /** One in-flight read at a time; the cursor is not shared concurrently. */
    readInFlight: boolean;
    /** Sink only: exact final written offset, frozen at a proved release. */
    frozenOffset: number | null;
  } | null;
  terminalCommitted: boolean;
  finalizeAttempted: boolean;
  sinksClosed: boolean;
  sinksPending: readonly StreamRef[];
  reservationReleased: boolean;
  retireAt: number | null;
  state: EndpointState;
  binding: EndpointBinding | null;
  stream: StreamRef | null;
  source: import('./endpoint-contract.js').FileSourceHandle | null;
  sink: import('./endpoint-contract.js').FileSinkHandle | null;
  reservation: OutputReservation | null;
  capture: OutputCapture | null;
  ledger: WriteLedger | null;
  error: OperationError | null;
  diagnosticError: OperationError | null;
  committed: boolean | null;
  bytes: ExactU64;
  partialPath: string | null;
  cleanup: FileCleanupObservation | null;
  recordVersion: number;
  record: AdmissionRecord | null;
  resolved: boolean;
  version: number;
  pumpStop: boolean;
  pump: Promise<void> | null;
  stopping: Promise<void> | null;
  timer: NodeJS.Timeout | null;
  abortListener: (() => void) | null;
  pendingRequest: boolean;
  waiters: Set<() => void>;
}

export class EndpointRegistry {
  private readonly entries = new Map<string, EndpointEntry>();
  private readonly pendingByRequest = new Map<RequestId, EndpointEntry>();

  /** Pure selected native identity facts; capture/durable waits are separate. */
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
      if (
        !entry.identityAttempted &&
        (entry.openingSettled || !entry.nativeIdentityRequested)
      )
        continue;
      let nativeProved = entry.openingSettled && entry.nativeIdentityProved;
      if (
        entry.nativeIdentityRequested &&
        entry.openingSettled &&
        entry.identityAttempted &&
        !nativeProved
      ) {
        const proof = this.nativeIdentityProof(entry);
        if (!proof.available) return proof;
        nativeProved = proof.value.proved;
      }
      rows.push({
        owner: {
          sessionId: entry.owner.sessionId,
          generation: entry.owner.generation,
        },
        endpointId: entry.endpointId,
        scope: 'identity',
        requested: entry.nativeIdentityRequested,
        proved: nativeProved,
      });
    }
    return { available: true, value: rows };
  }

  private nativeIdentityProof(
    entry: EndpointEntry,
  ): NativeDiagnosticObservation<{ readonly proved: boolean }> {
    const identity = this.services.identity;
    if (identity?.diagnosticNativeEndpoint === undefined)
      return { available: false, reason: 'not-instrumented' };
    try {
      const proof = identity.diagnosticNativeEndpoint({
        endpointId: entry.endpointId,
        scope: 'identity',
      });
      return proof.available
        ? { available: true, value: { proved: proof.value.proved } }
        : { available: false, reason: proof.reason };
    } catch {
      return { available: false, reason: 'proof-unavailable' };
    }
  }
  private readonly starting = new Map<
    RequestId,
    { hash: string; result: Promise<ToolResult<EndpointDescriptor>> }
  >();
  private closing = false;

  constructor(private readonly services: EndpointServices) {}

  // ---- creation --------------------------------------------------------

  async create(
    input: EndpointCreateInput,
  ): Promise<ToolResult<EndpointDescriptor>> {
    const session = this.services.registry.describe(input.session);
    if (this.closing) {
      return failure(this.closingError(), session);
    }
    const specError = validateSpec(input);
    if (specError !== null) {
      return failure(specError, session);
    }
    if (session === null) {
      return failure(
        endpointError(
          'SESSION_UNKNOWN',
          'admission',
          'Unknown session handle.',
        ),
        null,
      );
    }
    const mode: ConsumerMode = input.consumerMode ?? 'live';
    const deadlineMs =
      input.deadlineMs ?? session.limits.operations.deadlineDefaultMs;
    const hash = canonicalHash(
      input.session,
      input.requestId,
      input.spec,
      mode,
      deadlineMs,
    );
    const { retained, ageRefusal } = await lookupForStart(
      this.services.admission,
      input.requestId,
    );
    if (this.closing) {
      return failure(this.closingError(), session);
    }
    if (retained === null) {
      const pending = this.pendingByRequest.get(input.requestId);
      if (pending !== undefined) {
        if (pending.canonicalHash !== hash) {
          return failure(this.conflict(), session);
        }
        return success(this.describe(pending), session);
      }
    }
    if (retained !== null) {
      if (retained.canonicalHash !== hash) {
        return failure(this.conflict(), session);
      }
      if (retained.lookup.lookupKind === 'endpoint') {
        const live = this.entries.get(retained.lookup.endpoint.endpointId);
        if (live !== undefined) {
          return success(this.describe(live), session);
        }
        return success(
          {
            ...retained.lookup.endpoint,
            owner: { ...retained.lookup.endpoint.owner },
          },
          session,
        );
      }
      return failure(this.conflict(), session);
    }

    // A retained record wins over fresh-only mode and capability checks.
    if (mode === 'retained' && input.spec.kind === 'file-sink') {
      return failure(
        endpointError(
          'CONSUMER_MODE_UNSUPPORTED',
          'admission',
          'a file sink has no readable output to capture',
          { capability: 'io.file.sink', certainty: 'proved' },
        ),
        session,
      );
    }

    const inflight = this.starting.get(input.requestId);
    if (inflight !== undefined) {
      if (inflight.hash !== hash) {
        return failure(this.conflict(), session);
      }
      return inflight.result;
    }
    // The request-ID age rule refuses before any provisional endpoint owner.
    if (ageRefusal !== null) return failure(ageRefusal, session);
    // The check and the registration are one synchronous step, so two identical
    // concurrent starts cannot both reach a fresh owner allocation.
    const start = this.startEndpoint(input, session, mode, deadlineMs, hash);
    this.starting.set(input.requestId, { hash, result: start });
    try {
      return await start;
    } finally {
      if (this.starting.get(input.requestId)?.result === start) {
        this.starting.delete(input.requestId);
      }
    }
  }

  private async startEndpoint(
    input: EndpointCreateInput,
    session: SessionDescriptor,
    mode: ConsumerMode,
    deadlineMs: number,
    hash: string,
  ): Promise<ToolResult<EndpointDescriptor>> {
    const identity = this.services.identity;
    const files = this.services.files;
    if (identity === null || files === null) {
      return failure(
        endpointError(
          'CAPABILITY_UNAVAILABLE',
          'launch',
          'no endpoint identity or file backend is connected',
          {
            capability:
              input.spec.kind === 'file-source'
                ? 'io.file.source'
                : 'io.file.sink',
            certainty: 'proved',
          },
        ),
        session,
      );
    }
    const capabilities = files.capabilities();
    const supported =
      input.spec.kind === 'file-source'
        ? capabilities.fileSource
        : capabilities.fileSink;
    if (!supported) {
      return failure(
        endpointError(
          'CAPABILITY_UNAVAILABLE',
          'launch',
          capabilities.detail ?? 'this host has no file endpoint backend',
          {
            capability:
              input.spec.kind === 'file-source'
                ? 'io.file.source'
                : 'io.file.sink',
            certainty: 'proved',
          },
        ),
        session,
      );
    }
    let clock: ReturnType<EndpointIdentityBackend['clock']>;
    try {
      clock = identity.clock();
    } catch (error) {
      return failure(this.asError(error, 'launch'), session);
    }
    if (clock.capability.kind !== 'monotonic') {
      return failure(
        endpointError(
          'CAPABILITY_UNAVAILABLE',
          'launch',
          'endpoint deadlines require a monotonic native clock',
          {
            capability:
              input.spec.kind === 'file-source'
                ? 'io.file.source'
                : 'io.file.sink',
            certainty: 'proved',
          },
        ),
        session,
      );
    }
    const captured = this.services.registry.captureManagedConfiguration(
      input.session,
    );
    if (!captured.ok) {
      return failure(captured.error, session);
    }
    const endpointId = `ep.${randomBytes(16).toString('hex')}`;
    const acquired = await this.services.registry.acquireEndpoint(
      input.session,
      endpointId,
      input.requestId,
      { processes: 0, streams: 1, ptys: 0 },
    );
    if (!acquired.ok) {
      return failure(acquired.error, session);
    }
    const nowMs = clock.nowMs();
    const entry: EndpointEntry = {
      endpointId,
      requestId: input.requestId,
      owner: { ...captured.result.owner },
      kind: input.spec.kind,
      path: input.spec.path,
      overwrite: input.spec.overwrite === true,
      consumerMode: mode,
      createdAtIso: new Date().toISOString(),
      deadlineAt: new Date(Date.now() + deadlineMs).toISOString(),
      deadlineNativeMs: nowMs + deadlineMs,
      limits: captured.result.limits,
      configVersion: captured.result.configVersion,
      canonicalHash: hash,
      claim: acquired.result,
      stop: new AbortController(),
      opened: deferred(),
      openAttempted: false,
      identityAttempted: false,
      openingSettled: false,
      nativeIdentityRequested: false,
      nativeIdentityProved: false,
      readCursor: 0,
      writeInFlight: 0,
      borrow: null,
      terminalCommitted: false,
      finalizeAttempted: false,
      sinksClosed: false,
      sinksPending: [],
      reservationReleased: false,
      retireAt: null,
      state: 'opening',
      binding: null,
      stream: null,
      source: null,
      sink: null,
      reservation: null,
      capture: null,
      ledger:
        input.spec.kind === 'file-sink'
          ? new WriteLedger(captured.result.limits, captured.result.owner)
          : null,
      error: null,
      diagnosticError: null,
      committed: null,
      bytes: 0,
      partialPath: null,
      cleanup: null,
      recordVersion: 0,
      record: null,
      resolved: false,
      version: 0,
      pumpStop: false,
      pump: null,
      stopping: null,
      timer: null,
      abortListener: null,
      pendingRequest: true,
      waiters: new Set(),
    };
    this.entries.set(endpointId, entry);
    this.pendingByRequest.set(input.requestId, entry);
    entry.abortListener = () => {
      void this.finish(entry, 'discarded', false);
    };
    entry.claim.signal.addEventListener('abort', entry.abortListener, {
      once: true,
    });
    if (entry.claim.signal.aborted) {
      entry.abortListener();
    }
    entry.timer = setTimeout(() => {
      void this.finish(entry, 'discarded', true);
    }, deadlineMs);
    entry.timer.unref();
    void this.open(entry, captured.result);
    await Promise.race([
      entry.opened.promise,
      sleep(input.waitMs ?? captured.result.limits.operations.runWaitDefaultMs),
    ]);
    return success(this.describe(entry), session);
  }

  // ---- opening ---------------------------------------------------------

  private async open(
    entry: EndpointEntry,
    capture: ManagedCapture,
  ): Promise<void> {
    const admission = this.services.admission;
    const identity = this.services.identity as EndpointIdentityBackend;
    const files = this.services.files as FileEndpointBackend;
    let phase: OperationError['phase'] = 'admission';
    try {
      const candidate: AdmissionCandidate = {
        requestId: entry.requestId,
        kind: 'endpoint',
        canonicalHash: entry.canonicalHash,
        owner: { ...entry.owner },
        workerIncarnation: null,
        configVersion: entry.configVersion,
        lookup: { lookupKind: 'endpoint', endpoint: this.describe(entry) },
        reservations: { 'streams.global': 1 },
      };
      const admitted = await admission.admitOrResolve(candidate);
      if (admitted.kind === 'rejected') {
        await this.failOpening(entry, admitted.error);
        return;
      }
      if (admitted.kind === 'retained') {
        // A concurrent identical request already owns this endpoint. This
        // provisional entry owns nothing native, so it drops its capacity.
        this.forgetPending(entry);
        entry.state = 'closed';
        this.forgetEntry(entry);
        entry.claim.release();
        return;
      }
      if (admitted.kind === 'uncertain') {
        entry.record = admitted.record;
        entry.recordVersion = admitted.record?.version ?? 0;
        await this.failOpening(entry, admitted.error);
        return;
      }
      entry.record = admitted.record;
      entry.recordVersion = admitted.record.version;
      phase = 'launch';
      const dispatched = await admission.transition(
        {
          requestId: entry.requestId,
          version: entry.record.version,
          owner: entry.record.owner,
          workerIncarnation: entry.record.workerIncarnation,
        },
        {
          kind: 'dispatch',
          startToken: admitted.startToken,
          lookup: { lookupKind: 'endpoint', endpoint: this.describe(entry) },
        },
      );
      if (dispatched.kind !== 'committed') {
        await this.failOpening(
          entry,
          dispatched.kind === 'uncertain'
            ? dispatched.error
            : endpointError(
                'OPERATION_TERMINAL',
                'admission',
                'the endpoint admission was not dispatched',
              ),
        );
        return;
      }
      entry.record = dispatched.record;
      entry.recordVersion = dispatched.record.version;

      entry.identityAttempted = true;
      const binding = await identity.open({
        owner: entry.owner,
        requestId: entry.requestId,
        endpointId: entry.endpointId,
        directions: [entry.kind === 'file-source' ? 'out' : 'in'],
        deadlineNativeMs: entry.deadlineNativeMs,
        signal: AbortSignal.any([entry.claim.signal, entry.stop.signal]),
      });
      entry.binding = binding;
      entry.stream = this.projectStream(entry);

      if (entry.consumerMode === 'retained') {
        const prepared = this.services.output.prepare([
          {
            origin: this.origin(entry),
            stream: this.captureStream(entry),
            output: { capture: 'artifact' },
            producerBufferedBytes: 0,
            maxBatchBytes: entry.limits.bytes.rawChunkMax,
          },
        ]);
        if (!prepared.ok) {
          await this.failOpening(entry, prepared.error);
          return;
        }
        entry.reservation = prepared.value;
        entry.capture = prepared.value.captures[0] as OutputCapture;
        const settled = entry.reservation.settleAdmission(admitted);
        if (!settled.ok) {
          await this.failOpening(entry, settled.error);
          return;
        }
        const opened = await entry.reservation.openSinks(
          dispatched,
          entry.claim.signal,
        );
        if (!opened.ok) {
          await this.failOpening(entry, opened.error);
          return;
        }
      }

      this.forgetPending(entry);
      if (entry.kind === 'file-source') {
        entry.openAttempted = true;
        entry.source = await files.openSource({
          owner: entry.owner,
          endpointId: entry.endpointId,
          path: entry.path,
          cwd: capture.cwd,
          deadlineNativeMs: entry.deadlineNativeMs,
          signal: AbortSignal.any([entry.claim.signal, entry.stop.signal]),
        });
      } else {
        entry.openAttempted = true;
        entry.sink = await files.openSink({
          owner: entry.owner,
          endpointId: entry.endpointId,
          path: entry.path,
          cwd: capture.cwd,
          overwrite: entry.overwrite,
          deadlineNativeMs: entry.deadlineNativeMs,
          signal: AbortSignal.any([entry.claim.signal, entry.stop.signal]),
          onWriteProgress: (facts) => {
            const failure = entry.ledger?.observeProgress(
              facts.writtenBytes,
              facts.discardedBytes,
            );
            if (failure) {
              this.adoptError(entry, failure);
            }
            this.publish(entry);
          },
        });
        entry.partialPath = entry.sink.partialPath;
      }
      if (entry.state === 'opening') {
        entry.state = 'ready';
        this.publish(entry);
      }
      if (entry.kind === 'file-source' && entry.consumerMode === 'retained') {
        entry.pump = this.pump(entry);
      }
    } catch (error) {
      await this.failOpening(entry, this.asError(error, phase));
    } finally {
      entry.openingSettled = true;
      entry.opened.resolve();
    }
  }

  private async failOpening(
    entry: EndpointEntry,
    error: OperationError,
  ): Promise<void> {
    this.adoptError(entry, error);
    this.forgetPending(entry);
    // Never await here: shutdown waits for this open handoff to settle.
    void this.finish(entry, 'discarded', false);
  }

  private forgetPending(entry: EndpointEntry): void {
    if (!entry.pendingRequest) return;
    entry.pendingRequest = false;
    if (this.pendingByRequest.get(entry.requestId) === entry) {
      this.pendingByRequest.delete(entry.requestId);
    }
  }

  /** Record actual failures once per adopted occurrence, never during projection. */
  /**
   * A shutdown step that ran out of the close drain budget is pending cleanup,
   * not a terminal failure (api.md:804/:806): the claim is retained and a later
   * close re-observes it. Only a real cleanup error is adopted.
   */
  private adoptShutdownError(
    entry: EndpointEntry,
    error: OperationError,
  ): void {
    if (error.code === 'DEADLINE_EXPIRED') {
      entry.cleanup = pendingObservation(
        entry.cleanup,
        'cleanup:' + entry.endpointId,
      );
      return;
    }
    this.adoptError(entry, error);
  }

  private adoptError(
    entry: EndpointEntry,
    failure: OperationError,
    replace = false,
  ): void {
    const previous = entry.error;
    if (replace || previous === null) entry.error = failure;
    this.observeError(entry, failure, previous);
  }

  private observeError(
    entry: EndpointEntry,
    failure: OperationError,
    previous: OperationError | null = entry.error,
  ): void {
    if (entry.diagnosticError === failure || previous === failure) return;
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
      const fact: DiagnosticErrorFact = {
        code: failure.code,
        phase: failure.phase,
        at: new Date().toISOString(),
        requestId: entry.requestId,
        ...(entry.borrow === null
          ? {}
          : { operationId: entry.borrow.operationId }),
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
      const capture = entry.capture;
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

  // ---- retained source pump -------------------------------------------

  private async pump(entry: EndpointEntry): Promise<void> {
    const capture = entry.capture;
    const source = entry.source;
    if (capture === null || source === null) return;
    let cursor: ExactU64 = 0;
    try {
      for (;;) {
        if (entry.pumpStop) {
          this.endForced(capture, cursor);
          return;
        }
        const chunk = await source.read({
          cursor,
          maxBytes: Math.min(
            capture.maxBatchBytes,
            entry.limits.bytes.rawChunkMax,
          ),
          deadlineNativeMs: entry.deadlineNativeMs,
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
            void this.finish(entry, 'discarded', false);
            return;
          }
          const outcome = await attempt.completion;
          if (outcome.error !== null) {
            this.adoptError(entry, outcome.error);
            void this.finish(entry, 'discarded', false);
            return;
          }
          offset += outcome.acceptedBytes;
          remaining = remaining.subarray(outcome.acceptedBytes);
          entry.bytes = offset;
          this.publish(entry);
        }
        cursor = offset;
        if (chunk.eof) {
          entry.bytes = cursor;
          capture.endProducer({ kind: 'eof', finalOffset: cursor });
          return;
        }
      }
    } catch (error) {
      if (entry.pumpStop && !entry.claim.signal.aborted) {
        // The owner stopped intake by aborting its own signal; that is a forced
        // end, never a terminal failure the close would report.
        this.endForced(capture, cursor);
        return;
      }
      this.adoptError(entry, this.asError(error, 'running'));
      this.endForced(capture, cursor);
      void this.finish(entry, 'discarded', false);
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
    entry: EndpointEntry,
    capture: OutputCapture,
  ): Promise<void> {
    const identity = this.services.identity as EndpointIdentityBackend;
    const remaining = Math.max(
      0,
      entry.deadlineNativeMs - identity.clock().nowMs(),
    );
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

  // ---- reading and writing --------------------------------------------

  async read(input: {
    session: string;
    endpointId: string;
    streamNumber: ExactU64;
    direction: 'out' | 'in';
    cursor: ExactU64;
    maxBytes: number;
    decoder: 'utf-8' | 'utf-8-lossy' | 'utf-16le' | 'system-codepage' | 'bytes';
    gapCursor?: string;
    render?: 'raw' | 'lines';
  }): Promise<ToolResult<unknown>> {
    const session = this.services.registry.describe(input.session);
    const located = this.locate(input.session, input.endpointId);
    if (!located.ok) return failure(located.error, session);
    const entry = located.value;
    if (
      entry.stream === null ||
      entry.stream.streamNumber !== input.streamNumber ||
      entry.stream.direction !== input.direction
    ) {
      return failure(
        endpointError(
          'ENDPOINT_UNSUPPORTED',
          'read',
          'the stream does not belong to this endpoint',
        ),
        session,
      );
    }
    if (entry.capture === null) {
      return failure(
        endpointError(
          'OUTPUT_NOT_RETAINED',
          'read',
          'this endpoint is live and has no retained capture',
          { capability: 'io.file.source' },
        ),
        session,
      );
    }
    const result = await entry.capture.read({
      cursor: input.cursor,
      maxBytes: Math.min(input.maxBytes, entry.limits.bytes.ioReadMaxBytes),
      decoder: input.decoder,
      ...(input.gapCursor === undefined ? {} : { gapCursor: input.gapCursor }),
      ...(input.render === undefined ? {} : { render: input.render }),
    });
    if (!result.ok) {
      return failure(result.error, session);
    }
    return success({ ...result.value, retained: true }, session);
  }

  async write(input: {
    session: string;
    endpointId: string;
    streamNumber: ExactU64;
    direction: 'out' | 'in';
    writeId: string;
    offset: ExactU64;
    bytes: Uint8Array;
    deadlineMs?: number;
  }): Promise<ToolResult<unknown>> {
    const session = this.services.registry.describe(input.session);
    const located = this.locate(input.session, input.endpointId);
    if (!located.ok) return failure(located.error, session);
    const entry = located.value;
    if (entry.kind !== 'file-sink' || entry.ledger === null) {
      return failure(
        endpointError(
          'ENDPOINT_UNSUPPORTED',
          'write',
          'this endpoint has no writable stream',
        ),
        session,
      );
    }
    if (
      entry.stream === null ||
      entry.stream.streamNumber !== input.streamNumber ||
      input.direction !== 'in'
    ) {
      return failure(
        endpointError(
          'ENDPOINT_UNSUPPORTED',
          'write',
          'the stream does not belong to this endpoint',
        ),
        session,
      );
    }
    if (entry.state !== 'ready' || entry.sink === null) {
      return failure(
        endpointError(
          'ENDPOINT_CLOSED',
          'write',
          'the endpoint is not open for writing',
        ),
        session,
      );
    }
    if (entry.borrow !== null && entry.borrow.direction === 'in') {
      return failure(
        endpointError(
          'CONSUMER_MODE_CONFLICT',
          'write',
          'the endpoint is borrowed by a destructive writer',
          { capability: 'io.file.sink', certainty: 'proved' },
        ),
        session,
      );
    }
    const begin = entry.ledger.begin({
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
          counters: entry.ledger.counters(),
          deadlineAt: entry.deadlineAt,
        },
        session,
      );
    }
    if (begin.kind === 'rejected') {
      return failure(begin.error, session);
    }
    let outcome;
    entry.writeInFlight += 1;
    const identity = this.services.identity as EndpointIdentityBackend;
    const deadlineNativeMs = Math.min(
      entry.deadlineNativeMs,
      identity.clock().nowMs() +
        (input.deadlineMs ?? entry.limits.operations.writeDeadlineDefaultMs),
    );
    try {
      outcome = await entry.sink.write({
        offset: input.offset,
        bytes: input.bytes,
        deadlineNativeMs,
        signal: AbortSignal.any([entry.claim.signal, entry.stop.signal]),
      });
    } catch (error) {
      entry.writeInFlight -= 1;
      const failed = this.asError(error, 'write');
      entry.ledger.uncertain(input.writeId, failed);
      this.adoptError(entry, failed);
      this.publish(entry);
      return failure(failed, session);
    }
    entry.writeInFlight -= 1;
    if (outcome.kind === 'accepted') {
      const settled = entry.ledger.settle(input.writeId, {
        acceptedBytes: outcome.acceptedBytes,
        nextOffset: outcome.nextOffset,
        writtenBytes: outcome.writtenBytes,
        peerRead: null,
      });
      if (settled.kind === 'rejected') {
        this.observeError(entry, settled.error);
        return failure(settled.error, session);
      }
      entry.bytes = entry.ledger.counters().accepted;
      this.publish(entry);
      return success(
        {
          acceptedBytes: settled.acknowledgement.acceptedBytes,
          nextOffset: settled.acknowledgement.nextOffset,
          replayed: false,
          counters: entry.ledger.counters(),
          deadlineAt: entry.deadlineAt,
        },
        session,
      );
    }
    const rejected = entry.ledger.reject(input.writeId, {
      acceptedBytes: outcome.acceptedBytes,
      writtenBytes: outcome.writtenBytes,
      certainty: outcome.certainty,
      error: outcome.error,
    });
    this.adoptError(
      entry,
      rejected.kind === 'recorded' ? rejected.error : rejected.error,
    );
    this.publish(entry);
    return failure(
      rejected.kind === 'recorded' ? rejected.error : rejected.error,
      session,
    );
  }

  // ---- close and cancel ------------------------------------------------

  async close(input: {
    session: string;
    endpointId: string;
    disposition?: 'drained' | 'discarded';
    expired?: boolean;
    drainDeadlineMs?: number;
  }): Promise<ToolResult<EndpointCloseResult>> {
    const entry = this.entries.get(input.endpointId);
    let session: SessionDescriptor | null = null;
    if (input.session !== '') {
      session = this.services.registry.describe(input.session);
      const located = this.locate(input.session, input.endpointId);
      if (!located.ok) return failure(located.error, session);
    }
    if (entry === undefined) {
      return failure(
        endpointError('ENDPOINT_MISSING', 'lookup', 'no such endpoint'),
        session,
      );
    }
    await this.finish(
      entry,
      input.disposition ?? 'drained',
      input.expired === true,
      input.drainDeadlineMs,
    );
    return success(
      {
        closed:
          entry.cleanup !== null &&
          entry.cleanup.complete &&
          entry.cleanup.pending.length === 0 &&
          entry.resolved,
        state: entry.state,
        disposition:
          entry.committed === false
            ? 'discarded'
            : (input.disposition ?? 'drained'),
        committed: entry.committed,
        bytes: entry.bytes,
        partialPath: entry.partialPath,
        pending: entry.cleanup?.pending ?? [],
      },
      session,
    );
  }

  private finish(
    entry: EndpointEntry,
    disposition: 'drained' | 'discarded',
    expired: boolean,
    drainDeadlineMs?: number,
  ): Promise<void> {
    if (
      entry.cleanup?.complete === true &&
      entry.resolved &&
      entry.reservationReleased
    ) {
      return Promise.resolve();
    }
    if (entry.stopping !== null) return entry.stopping;
    const task = this.shutdown(
      entry,
      disposition,
      expired,
      drainDeadlineMs,
    ).finally(() => {
      if (entry.stopping === task) entry.stopping = null;
    });
    entry.stopping = task;
    return task;
  }

  private async shutdown(
    entry: EndpointEntry,
    disposition: 'drained' | 'discarded',
    expired: boolean,
    drainDeadlineMs?: number,
  ): Promise<void> {
    entry.nativeIdentityRequested = true;
    entry.state = 'draining';
    entry.pumpStop = true;
    // Intake stops here; cleanup is never vetoed by this signal.
    entry.stop.abort();
    if (entry.timer !== null) {
      clearTimeout(entry.timer);
      entry.timer = null;
    }
    if (expired) {
      this.adoptError(
        entry,
        endpointError(
          'DEADLINE_EXPIRED',
          'cleanup',
          'the endpoint deadline elapsed',
          { certainty: 'proved' },
        ),
      );
    }
    this.publish(entry);
    const identity = this.services.identity as EndpointIdentityBackend | null;
    // The one absolute deadline is anchored at invocation, so waiting for an
    // opening handoff cannot extend the drain budget.
    const budget =
      drainDeadlineMs ?? entry.limits.endpoints.closeDrainDefaultMs;
    const absoluteDeadline =
      (identity === null ? 0 : identity.clock().nowMs()) + budget;
    const realDeadline = Date.now() + Math.max(0, budget);
    // A close that wins the race must still observe the open handoff, but only
    // within that budget. An unfinished open keeps its owner and its native
    // identity unreleased, and is retried by a later close.
    const opened = await Promise.race([
      entry.opened.promise.then(() => true),
      this.sleepUntil(absoluteDeadline),
    ]);
    if (!opened) {
      entry.cleanup = pendingObservation(
        entry.cleanup,
        'open:' + entry.endpointId,
      );
      this.publish(entry);
      return;
    }
    if (this.entries.get(entry.endpointId) !== entry) {
      // A concurrent identical creation won and dropped this provisional entry.
      return;
    }
    // Each close attempt recomputes cleanup from its own fresh observations, so a
    // retry can clear stale pending identities once the backend really proves them.
    entry.cleanup = null;
    // An owner close never merely refuses: it revokes the destructive consumer and
    // waits, bounded, for that consumer's own I/O settlement.
    if (entry.borrow !== null) {
      const revoked =
        entry.claim.signal.aborted &&
        typeof entry.claim.signal.reason === 'object' &&
        entry.claim.signal.reason !== null &&
        'code' in entry.claim.signal.reason
          ? (entry.claim.signal.reason as OperationError)
          : endpointError(
              'ENDPOINT_CLOSED',
              'cleanup',
              'the endpoint owner revoked the borrowed consumer',
              { certainty: 'proved' },
            );
      entry.borrow.controller.abort(revoked);
      const settled = await Promise.race([
        this.settleBorrow(entry, absoluteDeadline),
        this.sleepUntil(absoluteDeadline),
      ]);
      if (!settled) {
        entry.cleanup = pendingObservation(
          entry.cleanup,
          'borrow:' + entry.endpointId,
        );
      }
    }
    const cleanupSignal = new AbortController().signal;
    try {
      if (entry.kind === 'file-sink' && entry.sink !== null) {
        if (disposition === 'drained' && entry.error === null && !expired) {
          const committed = await entry.sink.commit({
            deadlineNativeMs: absoluteDeadline,
            signal: cleanupSignal,
          });
          entry.committed = committed.committed;
          entry.bytes = committed.bytes;
          entry.partialPath = committed.partialPath;
          if (committed.error !== null) {
            this.adoptError(entry, committed.error);
          }
        } else {
          const cancelled = await entry.sink.cancel({
            deadlineNativeMs: absoluteDeadline,
            signal: cleanupSignal,
          });
          entry.committed = cancelled.committed;
          entry.bytes = cancelled.bytes;
          entry.partialPath = cancelled.partialPath;
          if (cancelled.error !== null) {
            this.adoptError(entry, cancelled.error);
          }
        }
        entry.cleanup = mergeObservation(
          entry.cleanup,
          await entry.sink.close({
            deadlineNativeMs: absoluteDeadline,
            signal: cleanupSignal,
          }),
        );
        // A commit observer can time out while the OS publication still lands.
        // Once close proved completion, cancel is a safe observation (it never
        // starts a publication) that recovers the late committed fact without
        // overwriting the first error or replaying the publication.
        if (
          entry.committed !== true &&
          disposition === 'drained' &&
          !expired &&
          entry.cleanup !== null &&
          entry.cleanup.complete &&
          entry.cleanup.pending.length === 0
        ) {
          try {
            const observed = await entry.sink.cancel({
              deadlineNativeMs: absoluteDeadline,
              signal: cleanupSignal,
            });
            entry.bytes = Math.max(entry.bytes, observed.bytes);
            entry.committed = observed.committed;
            entry.partialPath = observed.partialPath;
          } catch {
            // Observation only; the first error and pending ownership stand.
          }
        }
      } else if (entry.source !== null) {
        if (entry.pump !== null) {
          const finished = await Promise.race([
            entry.pump.then(() => true),
            this.sleepUntil(absoluteDeadline),
          ]);
          if (!finished) {
            // The pump still owns the source; keep the claim until it settles.
            entry.cleanup = pendingObservation(
              entry.cleanup,
              'pump:' + entry.endpointId,
            );
          }
        }
        entry.cleanup = mergeObservation(
          entry.cleanup,
          await entry.source.close({
            deadlineNativeMs: absoluteDeadline,
            signal: cleanupSignal,
          }),
        );
      }
      if (entry.openAttempted && entry.source === null && entry.sink === null) {
        const files = this.services.files as FileEndpointBackend | null;
        if (files !== null) {
          try {
            const observed = await files.cleanupOpen({
              endpointId: entry.endpointId,
              deadlineNativeMs: absoluteDeadline,
            });
            entry.cleanup = mergeObservation(entry.cleanup, observed);
          } catch {
            entry.cleanup = pendingObservation(
              entry.cleanup,
              'open:' + entry.endpointId,
            );
          }
        }
      }
      if (entry.capture !== null) {
        this.endForced(entry.capture, entry.bytes);
        if (!entry.finalizeAttempted) {
          const finalized = await entry.capture.finalizeSinks();
          if (!finalized.ok) {
            this.adoptShutdownError(entry, finalized.error);
          }
          entry.finalizeAttempted = true;
        }
        // Capture handles close after finalization and before durable resolution,
        // with bounded retries inside this attempt's absolute deadline.
        await this.closeCapture(entry, absoluteDeadline, realDeadline);
        await entry.capture.owningTerminal(
          this.services.admission.retryTimestamp(),
        );
      }
      // The native identity is returned even when no durable record exists, and
      // a revoked open signal never vetoes it.
      if (entry.identityAttempted && identity !== null) {
        try {
          const released = await identity.release({
            requestId: entry.requestId,
            endpointId: entry.endpointId,
            deadlineNativeMs: absoluteDeadline,
          });
          if (released) entry.nativeIdentityProved = true;
          else {
            const proof = this.nativeIdentityProof(entry);
            if (proof.available && proof.value.proved)
              entry.nativeIdentityProved = true;
          }
          if (!released) {
            entry.cleanup = pendingObservation(
              entry.cleanup,
              'identity:' + entry.endpointId,
            );
          }
        } catch (error) {
          this.observeError(entry, this.asError(error, 'cleanup'));
          entry.cleanup = pendingObservation(
            entry.cleanup,
            'identity:' + entry.endpointId,
          );
        }
      }
    } catch (error) {
      this.adoptShutdownError(entry, this.asError(error, 'cleanup'));
      entry.cleanup = pendingObservation(
        entry.cleanup,
        'cleanup:' + entry.endpointId,
      );
    }
    entry.state = entry.error === null ? 'closed' : 'failed';
    if (entry.cleanup === null) {
      // No native handle was acquired, so the failure owns nothing to retry.
      const owned = entry.source !== null || entry.sink !== null;
      entry.cleanup = owned
        ? {
            complete: false,
            certainty: 'uncertain',
            pending: [entry.endpointId],
          }
        : { complete: true, certainty: 'proved', pending: [] };
    }
    entry.retireAt =
      this.services.admission.retryTimestamp() +
      entry.limits.records.completedRetentionMs;
    await this.commitTerminal(entry);
    const sinksSettled =
      entry.reservation === null ||
      (entry.sinksClosed &&
        entry.capture !== null &&
        entry.capture.snapshot().pendingIo === 0);
    const settled =
      entry.cleanup.complete &&
      entry.cleanup.pending.length === 0 &&
      sinksSettled;
    if (settled) {
      if (await this.resolveEndpoint(entry)) {
        for (;;) {
          const released = await entry.reservation?.releaseAfterResolution(
            entry.record as AdmissionRecord,
          );
          if (released === undefined || released.ok) {
            entry.reservationReleased = true;
            break;
          }
          // The claim stays owned; retry within the same bounded attempt.
          this.adoptError(entry, released.error);
          if (this.nowMs() >= absoluteDeadline || Date.now() >= realDeadline) {
            entry.cleanup = pendingObservation(
              entry.cleanup,
              'release:' + entry.endpointId,
            );
            break;
          }
          await this.sleep(10);
        }
      }
      if (
        entry.resolved &&
        entry.reservationReleased &&
        entry.cleanup.complete &&
        entry.cleanup.pending.length === 0
      ) {
        entry.claim.release();
      }
    }
    this.publish(entry);
  }

  private nowMs(): number {
    const identity = this.services.identity as EndpointIdentityBackend | null;
    return identity === null ? 0 : identity.clock().nowMs();
  }

  private async sleep(milliseconds: number): Promise<void> {
    await new Promise<void>((resolve) => {
      const timer = setTimeout(resolve, Math.max(0, milliseconds));
      timer.unref();
    });
  }

  private sleepUntil(deadlineNativeMs: number): Promise<boolean> {
    const identity = this.services.identity as EndpointIdentityBackend | null;
    const now = identity === null ? 0 : identity.clock().nowMs();
    const remaining = Math.max(0, deadlineNativeMs - now);
    return new Promise((resolve) => {
      const timer = setTimeout(() => resolve(false), remaining);
      timer.unref();
    });
  }

  /**
   * Close capture sink handles and prove settled I/O, retrying within the one
   * absolute deadline of this close attempt. Pending work keeps the claim.
   */
  private async closeCapture(
    entry: EndpointEntry,
    deadlineNativeMs: number,
    realDeadlineMs: number,
  ): Promise<void> {
    if (entry.reservation === null) return;
    for (;;) {
      if (!entry.sinksClosed) {
        const closed = await entry.reservation.closeSinks();
        if (!closed.ok) {
          this.adoptShutdownError(entry, closed.error);
          entry.cleanup = pendingObservation(
            entry.cleanup,
            'capture:' + entry.endpointId,
          );
          return;
        }
        entry.sinksPending = [...closed.value.pending];
        if (closed.value.complete && closed.value.pending.length === 0) {
          entry.sinksClosed = true;
        }
      }
      const pendingIo = entry.capture?.snapshot().pendingIo ?? 0;
      if (entry.sinksClosed && pendingIo === 0) return;
      if (this.nowMs() >= deadlineNativeMs || Date.now() >= realDeadlineMs) {
        entry.cleanup = pendingObservation(
          entry.cleanup,
          'capture:' + entry.endpointId,
        );
        return;
      }
      await this.sleep(10);
    }
  }

  /** The first terminal may commit while cleanup is still unfinished. */
  private async commitTerminal(entry: EndpointEntry): Promise<void> {
    if (entry.terminalCommitted) return;
    if (entry.recordVersion === 0 || entry.record === null) return;
    const lookup = {
      lookupKind: 'endpoint' as const,
      endpoint: this.describe(entry),
    };
    const terminal = await this.services.admission.transition(
      {
        requestId: entry.requestId,
        version: entry.record.version,
        owner: entry.record.owner,
        workerIncarnation: entry.record.workerIncarnation,
      },
      { kind: 'terminal', lookup },
    );
    if (terminal.kind !== 'committed') {
      this.observeError(entry, terminal.error);
      return;
    }
    entry.record = terminal.record;
    entry.recordVersion = terminal.record.version;
    entry.terminalCommitted = true;
  }

  /** Resolution waits for proved cleanup; pending ownership is never released early. */
  private async resolveEndpoint(entry: EndpointEntry): Promise<boolean> {
    if (entry.resolved) return true;
    if (!entry.terminalCommitted || entry.record === null) return false;
    const lookup = {
      lookupKind: 'endpoint' as const,
      endpoint: this.describe(entry),
    };
    const resolved = await this.services.admission.transition(
      {
        requestId: entry.requestId,
        version: entry.record.version,
        owner: entry.record.owner,
        workerIncarnation: entry.record.workerIncarnation,
      },
      { kind: 'resolve', lookup },
    );
    if (resolved.kind !== 'committed') {
      this.observeError(entry, resolved.error);
      return false;
    }
    entry.record = resolved.record;
    entry.recordVersion = resolved.record.version;
    entry.resolved = true;
    return true;
  }

  // ---- projections -----------------------------------------------------

  private describe(entry: EndpointEntry): EndpointDescriptor {
    const snapshot = entry.capture?.snapshot() ?? null;
    const counters: ByteCounters =
      entry.ledger !== null
        ? entry.ledger.counters()
        : snapshot !== null
          ? { ...snapshot.status.counters }
          : entry.kind === 'file-source'
            ? {
                accepted: entry.readCursor,
                written: entry.readCursor,
                peerRead: null,
                retained: 0,
                discarded: 0,
              }
            : {
                accepted: 0,
                written: 0,
                peerRead: null,
                retained: 0,
                discarded: 0,
              };
    const streams: StreamRef[] =
      entry.stream === null
        ? []
        : [{ ...entry.stream, owner: { ...entry.stream.owner } }];
    return {
      endpointId: entry.endpointId,
      requestId: entry.requestId,
      owner: { ...entry.owner },
      workerIncarnation: entry.binding?.workerIncarnation ?? null,
      state: entry.state,
      kind: entry.kind,
      listenerId: null,
      endpoint: null,
      streams,
      consumerMode: entry.state === 'opening' ? null : entry.consumerMode,
      retainedRange:
        snapshot === null
          ? null
          : { start: 0, end: snapshot.status.counters.accepted },
      capture: snapshot?.status.artifact ?? null,
      // Recovery identity for a cancelled sink; null for a source.
      ...(entry.kind === 'file-sink'
        ? { partialPath: entry.partialPath, committed: entry.committed }
        : {}),
      createdAt: entry.createdAtIso,
      deadlineAt: entry.deadlineAt,
      counters,
      error: entry.error,
    };
  }

  private projectStream(entry: EndpointEntry): StreamRef {
    const binding = entry.binding as EndpointBinding;
    return {
      owner: { ...entry.owner },
      workerIncarnation: binding.workerIncarnation,
      operationId: null,
      endpointId: entry.endpointId,
      streamNumber: binding.streamNumber,
      kind: entry.kind,
      direction: entry.kind === 'file-source' ? 'out' : 'in',
      media: 'bytes',
      halfClose: 'unsupported',
      finalOffset: null,
    };
  }

  /**
   * Capture provenance is the admission-time value, which is null because the
   * durable endpoint admission precedes the native open. The public stream and
   * descriptor still carry the worker-issued incarnation from the binding.
   */
  private origin(entry: EndpointEntry): ArtifactOrigin {
    const binding = entry.binding as EndpointBinding;
    return {
      kind: 'endpoint',
      endpointKind: 'file-source',
      endpointId: entry.endpointId,
      requestId: entry.requestId,
      owner: { ...entry.owner },
      workerIncarnation: null,
      streamNumber: binding.streamNumber,
      direction: 'out',
    };
  }

  private captureStream(entry: EndpointEntry): StreamRef {
    return { ...this.projectStream(entry), workerIncarnation: null };
  }

  private locate(
    session: string,
    endpointId: string,
  ): { ok: true; value: EndpointEntry } | { ok: false; error: OperationError } {
    const descriptor = this.services.registry.describe(session);
    if (descriptor === null) {
      return {
        ok: false,
        error: endpointError(
          'SESSION_UNKNOWN',
          'lookup',
          'Unknown session handle.',
        ),
      };
    }
    const entry = this.entries.get(endpointId);
    if (entry === undefined) {
      return {
        ok: false,
        error: endpointError('ENDPOINT_MISSING', 'lookup', 'no such endpoint'),
      };
    }
    if (
      entry.owner.sessionId !== descriptor.sessionId ||
      entry.owner.generation !== descriptor.generation
    ) {
      return {
        ok: false,
        error: endpointError(
          'REQUEST_CONFLICT',
          'lookup',
          'the endpoint belongs to another owner',
        ),
      };
    }
    return { ok: true, value: entry };
  }

  private publish(entry: EndpointEntry): void {
    entry.version += 1;
    for (const resolve of [...entry.waiters]) resolve();
    entry.waiters.clear();
  }

  private closingError(): OperationError {
    return endpointError(
      'OPERATION_TERMINAL',
      'admission',
      'the endpoint registry is closing',
      { certainty: 'proved' },
    );
  }

  private conflict(): OperationError {
    return endpointError(
      'REQUEST_CONFLICT',
      'admission',
      'the request ID was used with different arguments or from another owner',
    );
  }

  private asError(
    error: unknown,
    phase: OperationError['phase'],
  ): OperationError {
    if (
      typeof error === 'object' &&
      error !== null &&
      'code' in error &&
      'phase' in error &&
      'message' in error
    ) {
      return error as OperationError;
    }
    return endpointError(
      'ENDPOINT_BROKEN',
      phase,
      error instanceof Error ? error.message : 'endpoint operation failed',
      { certainty: 'uncertain' },
    );
  }

  // ---- inventory and lifetime -----------------------------------------

  /**
   * Reserve the one destructive consumer for a live source or the one writer for
   * a sink. The reservation is synchronous, so two borrowers or a concurrent
   * io_write cannot both win. A retained source is never borrowable.
   */
  async borrow(input: {
    session: string;
    operationId: string;
    stream: StreamRef;
    direction: 'out' | 'in';
  }): Promise<ToolResult<BorrowedFileEndpoint>> {
    const session = this.services.registry.describe(input.session);
    const located = this.locate(input.session, input.stream.endpointId ?? '');
    if (!located.ok) return failure(located.error, session);
    const entry = located.value;
    const conflict = (message: string) =>
      failure(
        endpointError('CONSUMER_MODE_CONFLICT', 'write', message, {
          capability:
            input.direction === 'out' ? 'io.file.source' : 'io.file.sink',
          certainty: 'proved',
        }),
        session,
      );
    if (
      entry.state !== 'ready' ||
      entry.binding === null ||
      entry.stream === null
    ) {
      return conflict('the endpoint is not live');
    }
    if (
      input.stream.operationId !== null ||
      input.stream.endpointId !== entry.endpointId ||
      input.stream.streamNumber !== entry.stream.streamNumber ||
      input.stream.kind !== entry.kind ||
      input.stream.media !== 'bytes' ||
      input.stream.halfClose !== 'unsupported' ||
      input.stream.direction !== input.direction ||
      input.stream.workerIncarnation !== entry.stream.workerIncarnation ||
      input.stream.owner.hostId !== entry.owner.hostId ||
      input.stream.owner.brokerInstance !== entry.owner.brokerInstance ||
      input.stream.owner.sessionId !== entry.owner.sessionId ||
      input.stream.owner.generation !== entry.owner.generation
    ) {
      return conflict('the stream identity does not match this endpoint');
    }
    const expected = entry.kind === 'file-source' ? 'out' : 'in';
    if (input.direction !== expected) {
      return conflict('the direction does not belong to this endpoint kind');
    }
    if (entry.kind === 'file-source' && entry.consumerMode === 'retained') {
      return conflict('a retained source is not borrowable');
    }
    if (entry.borrow !== null) {
      return conflict('the endpoint already has a destructive consumer');
    }
    if (entry.kind === 'file-sink' && entry.writeInFlight > 0) {
      return conflict('a write is already in flight');
    }
    const controller = new AbortController();
    entry.borrow = {
      operationId: input.operationId,
      direction: input.direction,
      controller,
      releasing: false,
      readInFlight: false,
      frozenOffset: null,
    };
    const release = (options: { deadlineNativeMs: number }) =>
      this.releaseBorrow(entry, controller, options.deadlineNativeMs);
    if (entry.kind === 'file-source') {
      const source = entry.source as FileSourceHandle;
      const borrowed: BorrowedFileSource = {
        kind: 'source',
        stream: { ...entry.stream },
        path: entry.path,
        identity: source.identity,
        settleIo: (options) => source.settleIo(options),
        signal: controller.signal,
        release,
        offset: () => entry.readCursor,
        read: async (window) => {
          this.assertBorrow(entry, controller);
          const current = entry.borrow;
          if (current === null || current.readInFlight) {
            throw endpointError(
              'CONSUMER_MODE_CONFLICT',
              'write',
              'the borrowed source already has a read in flight',
              { certainty: 'proved' },
            );
          }
          current.readInFlight = true;
          let chunk: FileReadOutcome;
          try {
            chunk = await source.read({
              cursor: entry.readCursor,
              maxBytes: window.maxBytes,
              deadlineNativeMs: window.deadlineNativeMs,
              signal: AbortSignal.any([
                window.signal,
                controller.signal,
                entry.stop.signal,
              ]),
            });
          } finally {
            current.readInFlight = false;
          }
          entry.readCursor += chunk.bytes.length;
          entry.bytes = entry.readCursor;
          this.publish(entry);
          return chunk;
        },
      };
      return success(borrowed, session);
    }
    const sink = entry.sink as FileSinkHandle;
    const ledger = entry.ledger as WriteLedger;
    const record = entry.borrow;
    if (record === null) {
      return conflict('the endpoint is not live');
    }
    const borrowed: BorrowedFileSink = {
      kind: 'sink',
      stream: { ...entry.stream },
      path: entry.path,
      signal: controller.signal,
      release,
      // A released borrow keeps its own proved final offset even if a later
      // writer or borrow advances the shared ledger.
      offset: () => record.frozenOffset ?? ledger.counters().accepted,
      writtenOffset: () => record.frozenOffset ?? ledger.counters().written,
      settleIo: (options) => sink.settleIo(options),
      write: async (window) => {
        this.assertBorrow(entry, controller);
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
        let outcome: WriteOutcome;
        try {
          outcome = await sink.write({
            offset: window.offset,
            bytes: window.bytes,
            deadlineNativeMs: window.deadlineNativeMs,
            signal: AbortSignal.any([
              window.signal,
              controller.signal,
              entry.stop.signal,
            ]),
          });
        } catch (error) {
          const failed = this.asError(error, 'write');
          ledger.uncertain(window.writeId, failed);
          this.observeError(entry, failed);
          throw failed;
        } finally {
          entry.writeInFlight -= 1;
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
          entry.bytes = ledger.counters().accepted;
          this.publish(entry);
          return outcome;
        }
        ledger.reject(window.writeId, {
          acceptedBytes: outcome.acceptedBytes,
          writtenBytes: outcome.writtenBytes,
          certainty: outcome.certainty,
          error: outcome.error,
        });
        this.observeError(entry, outcome.error);
        return outcome;
      },
    };
    return success(borrowed, session);
  }

  private assertBorrow(
    entry: EndpointEntry,
    controller: AbortController,
  ): void {
    if (controller.signal.aborted) {
      const reason = controller.signal.reason;
      if (
        typeof reason === 'object' &&
        reason !== null &&
        'code' in reason &&
        'phase' in reason &&
        'message' in reason
      ) {
        throw reason;
      }
      throw endpointError(
        'OPERATION_TERMINAL',
        'write',
        'the endpoint owner revoked the borrow',
        { certainty: 'proved' },
      );
    }
    if (entry.borrow === null || entry.borrow.controller !== controller) {
      throw endpointError(
        'ENDPOINT_CLOSED',
        'write',
        'the borrowed consumer was released',
        { certainty: 'proved' },
      );
    }
    if (entry.borrow.releasing) {
      throw endpointError(
        'ENDPOINT_CLOSED',
        'write',
        'the borrowed consumer is releasing',
        { certainty: 'proved' },
      );
    }
  }

  /** Idempotent, signalless; the consumer stays reserved while I/O is unproved. */
  private async releaseBorrow(
    entry: EndpointEntry,
    controller: AbortController,
    deadlineNativeMs: number,
  ): Promise<FileCleanupObservation> {
    const current = entry.borrow;
    if (current === null || current.controller !== controller) {
      // A stale release never clears a later borrow, even under the same id.
      return { complete: true, certainty: 'proved', pending: [] };
    }
    current.releasing = true;
    const handle: FileSourceHandle | FileSinkHandle | null =
      entry.kind === 'file-source' ? entry.source : entry.sink;
    if (handle === null) {
      if (entry.borrow?.controller === controller) entry.borrow = null;
      this.publish(entry);
      return { complete: true, certainty: 'proved', pending: [] };
    }
    const observed = await handle.settleIo({ deadlineNativeMs });
    if (entry.borrow?.controller !== controller) {
      // Superseded while settling; this release owns nothing any more.
      return { complete: true, certainty: 'proved', pending: [] };
    }
    if (
      !observed.complete ||
      observed.pending.length > 0 ||
      entry.writeInFlight > 0 ||
      current.readInFlight
    ) {
      return {
        complete: false,
        certainty: 'uncertain',
        pending: [
          ...new Set(['borrow:' + entry.endpointId, ...observed.pending]),
        ],
      };
    }
    if (entry.kind === 'file-sink') {
      // Freeze exact proved bytes on this borrow record before the record is
      // cleared, and only after I/O settlement and ledger progress are proved.
      current.frozenOffset = entry.ledger?.counters().accepted ?? 0;
    }
    entry.borrow = null;
    this.publish(entry);
    return observed;
  }

  private async settleBorrow(
    entry: EndpointEntry,
    deadlineNativeMs: number,
  ): Promise<boolean> {
    while (entry.borrow !== null) {
      if (this.nowMs() >= deadlineNativeMs) return false;
      await this.sleep(5);
    }
    return true;
  }

  /** Retire fully closed entries after the completed-retention window. */
  /** Owner-validated readiness/status read; never executes and never opens. */
  status(input: {
    session: string;
    endpointId?: string;
    requestId?: RequestId;
  }): ToolResult<EndpointDescriptor> {
    const session = this.services.registry.describe(input.session);
    if (session === null) {
      return failure(
        endpointError('SESSION_UNKNOWN', 'lookup', 'Unknown session handle.'),
        null,
      );
    }
    this.expireRetained();
    const entry =
      input.endpointId !== undefined
        ? this.entries.get(input.endpointId)
        : input.requestId !== undefined
          ? [...this.entries.values()].find(
              (candidate) => candidate.requestId === input.requestId,
            )
          : undefined;
    if (entry === undefined) {
      return failure(
        endpointError('ENDPOINT_MISSING', 'lookup', 'no such endpoint'),
        session,
      );
    }
    if (
      entry.owner.sessionId !== session.sessionId ||
      entry.owner.generation !== session.generation
    ) {
      return failure(
        endpointError(
          'REQUEST_CONFLICT',
          'lookup',
          'the endpoint belongs to another owner',
        ),
        session,
      );
    }
    return success(this.describe(entry), session);
  }

  /** Drop one endpoint and release its write-budget entries. */
  private forgetEntry(entry: EndpointEntry): void {
    entry.ledger?.dispose();
    this.entries.delete(entry.endpointId);
  }

  expireRetained(): number {
    const now = this.services.admission.retryTimestamp();
    let removed = 0;
    for (const entry of [...this.entries.values()]) {
      if (entry.retireAt === null || now < entry.retireAt) continue;
      // Pending native ownership is never retired as if it were settled.
      if (entry.cleanup !== null && !entry.cleanup.complete) continue;
      this.forgetEntry(entry);
      removed += 1;
    }
    return removed;
  }

  list(session: string): EndpointDescriptor[] {
    this.expireRetained();
    const descriptor = this.services.registry.describe(session);
    if (descriptor === null) return [];
    return [...this.entries.values()]
      .filter(
        (entry) =>
          entry.owner.sessionId === descriptor.sessionId &&
          entry.owner.generation === descriptor.generation,
      )
      .map((entry) => this.describe(entry));
  }

  lookup(requestId: RequestId): EndpointDescriptor | null {
    this.expireRetained();
    for (const entry of this.entries.values()) {
      if (entry.requestId === requestId) return this.describe(entry);
    }
    return null;
  }

  async dispose(): Promise<{ closed: number; pending: string[] }> {
    this.closing = true;
    const pending: string[] = [];
    let closed = 0;
    for (const entry of [...this.entries.values()]) {
      if (entry.abortListener !== null) {
        entry.claim.signal.removeEventListener('abort', entry.abortListener);
        entry.abortListener = null;
      }
      await this.finish(entry, 'discarded', false);
      closed += 1;
      if (entry.cleanup !== null && entry.cleanup.pending.length > 0) {
        pending.push(...entry.cleanup.pending);
      }
      this.forgetPending(entry);
      if (entry.cleanup?.complete) {
        this.forgetEntry(entry);
      }
    }
    return { closed, pending };
  }
}

function validateSpec(input: EndpointCreateInput): OperationError | null {
  if (input.spec.kind !== 'file-source' && input.spec.kind !== 'file-sink') {
    return endpointError(
      'ENDPOINT_UNSUPPORTED',
      'admission',
      'unsupported endpoint kind',
      { capability: 'io.file.source' },
    );
  }
  if (typeof input.spec.path !== 'string' || input.spec.path.length === 0) {
    return endpointError(
      'ARGUMENT_INVALID',
      'admission',
      'path must be a non-empty string',
    );
  }
  if (input.spec.path.includes('\0')) {
    return endpointError('ARGUMENT_NUL', 'admission', 'path contains NUL');
  }
  if (
    input.consumerMode !== undefined &&
    input.consumerMode !== 'live' &&
    input.consumerMode !== 'retained'
  ) {
    return endpointError(
      'ARGUMENT_INVALID',
      'admission',
      'consumerMode must be live or retained',
    );
  }
  if (
    input.deadlineMs !== undefined &&
    (!Number.isSafeInteger(input.deadlineMs) || input.deadlineMs <= 0)
  ) {
    return endpointError(
      'ARGUMENT_INVALID',
      'admission',
      'deadlineMs must be a positive exact count',
    );
  }
  return null;
}

function mergeObservation(
  current: FileCleanupObservation | null,
  next: FileCleanupObservation,
): FileCleanupObservation {
  if (current === null) return next;
  const pending = [...new Set([...current.pending, ...next.pending])];
  const complete = current.complete && next.complete && pending.length === 0;
  return {
    complete,
    certainty: complete ? 'proved' : 'uncertain',
    pending,
  };
}

function pendingObservation(
  current: FileCleanupObservation | null,
  identity: string,
): FileCleanupObservation {
  const pending = [...new Set([...(current?.pending ?? []), identity])];
  return { complete: false, certainty: 'uncertain', pending };
}
