import type {
  BackendCapabilities,
  CleanupFacts,
  LaunchClaim,
  ProcessBackend,
} from './process-contract.js';
import type { OperationError, Owner } from './types.js';
import { resolveExecutable } from './executable.js';
import type { EndpointIdentityBackend } from './endpoint-contract.js';
import { PipeWorkerRouter, type PipeWorker } from './pipe-worker-router.js';
import {
  observeNativeOwner,
  sameDiagnosticOwner,
  type NativeDiagnosticObservation,
  type NativeDiagnosticOwner,
  type NativeEndpointDiagnosticProvider,
  type NativeOwnerDiagnosticProvider,
  type NativeWorkerDiagnosticSubject,
} from './native-diagnostics.js';

interface EndpointWorker {
  /** Unique per worker instance; a retiring worker and its successor coexist. */
  readonly key: string;
  readonly ownerKey: string;
  readonly backend: EndpointIdentityBackend &
    NativeOwnerDiagnosticProvider &
    NativeEndpointDiagnosticProvider;
  readonly owner: NativeDiagnosticOwner;
  readonly endpoints: Map<string, string>;
  closing: boolean;
  releaseTail: Promise<void>;
  pendingReleases: number;
}

interface OwnedBackend {
  readonly backend: ProcessBackend & NativeOwnerDiagnosticProvider;
  readonly owner: NativeDiagnosticOwner;
  readonly claim: LaunchClaim;
  release: Promise<CleanupFacts> | null;
}

export interface ProcessBackendRouterOptions {
  readonly maxWorkers: number;
  readonly capabilities: () => BackendCapabilities;
  readonly clock: ProcessBackend['clock'];
  /** One bounded native worker per claim; release must retire the whole worker. */
  readonly create: (owner: Readonly<Owner>) => ProcessBackend;
  /** One identity worker per session generation; shares the process worker cap. */
  readonly createEndpointIdentity?: (
    owner: Readonly<Owner>,
  ) => EndpointIdentityBackend;
  readonly createPipeWorker?: (owner: Readonly<Owner>) => PipeWorker;
}

function failure(
  code: OperationError['code'],
  message: string,
): OperationError {
  return {
    code,
    phase: 'admission',
    message,
    retryable: false,
    certainty: 'proved',
  };
}

/** Routes opaque claims to their exact native owner, retaining uncertain release. */
export class ProcessBackendRouter implements ProcessBackend {
  private readonly live = new Map<LaunchClaim, OwnedBackend>();
  /**
   * The last observation of a retired worker, kept per owner: the cleanup scope
   * names what the host performed and must outlive the live entry, so a session
   * that finished its work still reports it.
   */
  private readonly retiredWorkers = new Map<
    string,
    NativeWorkerDiagnosticSubject
  >();
  private readonly completed = new WeakMap<LaunchClaim, CleanupFacts>();
  private readonly endpointWorkers = new Map<string, EndpointWorker>();
  private readonly endpointOwners = new Map<string, EndpointWorker>();
  private endpointWorkerSerial = 0;
  private closed = false;
  readonly pipeTransport: PipeWorkerRouter;

  constructor(private readonly options: ProcessBackendRouterOptions) {
    if (!Number.isSafeInteger(options.maxWorkers) || options.maxWorkers < 0)
      throw new RangeError(
        'The native worker limit must be an exact non-negative integer.',
      );
    this.pipeTransport = new PipeWorkerRouter({
      ...(options.createPipeWorker === undefined
        ? {}
        : { create: options.createPipeWorker }),
      capacity: () =>
        this.live.size + this.endpointWorkers.size + this.pipeTransport.size <
        options.maxWorkers,
      clock: () => this.options.clock(),
    });
  }

  capabilities(): BackendCapabilities {
    return this.options.capabilities();
  }
  clock(): ReturnType<ProcessBackend['clock']> {
    return this.options.clock();
  }
  resolveProgram: ProcessBackend['resolveProgram'] = resolveExecutable;

  claim: ProcessBackend['claim'] = (owner, operationId, requestId, signal) => {
    if (this.closed)
      throw failure('OPERATION_TERMINAL', 'Native worker intake is closed.');
    if (signal.aborted)
      throw failure('SESSION_RESET', 'The launch lease was already revoked.');
    if (
      this.live.size + this.endpointWorkers.size + this.pipeTransport.size >=
      this.options.maxWorkers
    )
      throw {
        ...failure(
          'CAPACITY_EXCEEDED',
          'Native worker capacity is occupied, including pending cleanup.',
        ),
        retryable: true,
        dimension: 'threads.maxWorkers',
        scope: 'installation',
      } satisfies OperationError;
    const backend = this.options.create(Object.freeze({ ...owner }));
    const claim = backend.claim(owner, operationId, requestId, signal);
    this.live.set(claim, {
      backend,
      claim,
      owner: { sessionId: owner.sessionId, generation: owner.generation },
      release: null,
    });
    return claim;
  };

  readonly endpointIdentity: EndpointIdentityBackend &
    NativeEndpointDiagnosticProvider = {
    diagnosticNativeEndpoint: (input) => {
      const provider = this.endpointOwners.get(input.endpointId)?.backend;
      if (provider?.diagnosticNativeEndpoint === undefined)
        return { available: false, reason: 'not-instrumented' };
      try {
        return provider.diagnosticNativeEndpoint(input);
      } catch {
        return { available: false, reason: 'proof-unavailable' };
      }
    },
    clock: () => {
      const clock = this.options.clock();
      if (clock.capability.kind !== 'monotonic')
        throw failure(
          'CAPABILITY_UNAVAILABLE',
          'Endpoint deadlines require a monotonic clock.',
        );
      return {
        capability: {
          kind: 'monotonic',
          suspendAware: clock.capability.suspendAware,
        },
        nowMs: () => clock.nowMs(),
      };
    },
    open: (input) => {
      if (this.closed)
        return Promise.reject(
          failure('ENDPOINT_CLOSED', 'Native worker intake is closed.'),
        );
      if (input.signal.aborted)
        return Promise.reject(
          failure('SESSION_RESET', 'The endpoint lease was revoked.'),
        );
      const ownerKey = JSON.stringify([
        input.owner.hostId,
        input.owner.brokerInstance,
        input.owner.sessionId,
        input.owner.generation,
      ]);
      const holder = this.endpointOwners.get(input.endpointId);
      if (holder !== undefined && holder.ownerKey !== ownerKey)
        return Promise.reject(
          failure(
            'REQUEST_CONFLICT',
            'Another session owns this endpoint identity.',
          ),
        );
      // An identity the retiring worker still holds is never re-issued on a
      // successor: its exact owner answers or refuses it.
      if (holder?.closing)
        return Promise.reject(
          failure(
            'BACKEND_UNAVAILABLE',
            'The session identity worker is still retiring.',
          ),
        );
      let worker = holder ?? this.currentEndpointWorker(ownerKey);
      if (worker === undefined) {
        if (this.options.createEndpointIdentity === undefined)
          return Promise.reject(
            failure(
              'CAPABILITY_UNAVAILABLE',
              'Endpoint allocation is unavailable.',
            ),
          );
        if (
          this.live.size +
            this.endpointWorkers.size +
            this.pipeTransport.size >=
          this.options.maxWorkers
        )
          return Promise.reject({
            ...failure(
              'CAPACITY_EXCEEDED',
              'Native worker capacity is occupied.',
            ),
            dimension: 'threads.maxWorkers',
            scope: 'installation',
          });
        worker = {
          key: `${ownerKey}#${this.endpointWorkerSerial++}`,
          ownerKey,
          owner: {
            sessionId: input.owner.sessionId,
            generation: input.owner.generation,
          },
          backend: this.options.createEndpointIdentity(
            Object.freeze({ ...input.owner }),
          ),
          endpoints: new Map(),
          closing: false,
          releaseTail: Promise.resolve(),
          pendingReleases: 0,
        };
        this.endpointWorkers.set(worker.key, worker);
      }
      const request = worker.endpoints.get(input.endpointId);
      if (request !== undefined && request !== input.requestId)
        return Promise.reject(
          failure(
            'REQUEST_CONFLICT',
            'The endpoint already has another request identity.',
          ),
        );
      worker.endpoints.set(input.endpointId, input.requestId);
      this.endpointOwners.set(input.endpointId, worker);
      // Failed or timed-out opens stay registered until release proves cleanup.
      return worker.backend.open(input);
    },
    release: async (input) => {
      const worker = this.endpointOwners.get(input.endpointId);
      if (worker === undefined) return true;
      if (worker.endpoints.get(input.endpointId) !== input.requestId)
        throw failure(
          'REQUEST_CONFLICT',
          'The release request does not own this endpoint.',
        );
      worker.pendingReleases++;
      const result = worker.releaseTail
        .then(async () => {
          if (!worker.endpoints.has(input.endpointId)) return true;
          if (worker.endpoints.size === 1) worker.closing = true;
          const complete = await worker.backend.release(input);
          if (complete) {
            worker.endpoints.delete(input.endpointId);
            if (this.endpointOwners.get(input.endpointId) === worker)
              this.endpointOwners.delete(input.endpointId);
            if (
              worker.endpoints.size === 0 &&
              this.endpointWorkers.get(worker.key) === worker
            )
              this.endpointWorkers.delete(worker.key);
          }
          return complete;
        })
        .finally(() => {
          worker.pendingReleases--;
        });
      worker.releaseTail = result.then(
        () => undefined,
        () => undefined,
      );
      return result;
    },
  };

  /** The newest worker of this owner that is not retiring its last endpoint. */
  private currentEndpointWorker(ownerKey: string): EndpointWorker | undefined {
    let current: EndpointWorker | undefined;
    for (const worker of this.endpointWorkers.values())
      if (worker.ownerKey === ownerKey && !worker.closing) current = worker;
    return current;
  }

  private get(claim: LaunchClaim): OwnedBackend {
    const entry = this.live.get(claim);
    if (entry === undefined)
      throw failure(
        'NATIVE_HANDLE_STALE',
        'No live native owner matches this launch claim.',
      );
    return entry;
  }

  allocateStreams: ProcessBackend['allocateStreams'] = (claim, config) =>
    this.get(claim).backend.allocateStreams(claim, config);
  allocatePipelineStreams: NonNullable<
    ProcessBackend['allocatePipelineStreams']
  > = (claim, config) => {
    const backend = this.get(claim).backend;
    if (backend.allocatePipelineStreams === undefined)
      return Promise.reject({
        ...failure(
          'CAPABILITY_UNAVAILABLE',
          'Native graph reservation is unavailable.',
        ),
        capability: 'io.process.pipeline',
      });
    return backend.allocatePipelineStreams(claim, config);
  };
  spawnPipeline: NonNullable<ProcessBackend['spawnPipeline']> = (input) => {
    const backend = this.get(input.claim).backend;
    if (backend.spawnPipeline === undefined)
      return Promise.reject({
        ...failure(
          'CAPABILITY_UNAVAILABLE',
          'Native graph launch is unavailable.',
        ),
        capability: 'io.process.pipeline',
      });
    return backend.spawnPipeline(input);
  };
  allocateTerminalStreams: NonNullable<
    ProcessBackend['allocateTerminalStreams']
  > = (claim, config) => {
    const backend = this.get(claim).backend;
    if (backend.allocateTerminalStreams === undefined)
      return Promise.reject(this.terminalUnavailable());
    return backend.allocateTerminalStreams(claim, config);
  };
  spawnTerminal: NonNullable<ProcessBackend['spawnTerminal']> = (input) => {
    const backend = this.get(input.claim).backend;
    if (backend.spawnTerminal === undefined)
      return Promise.reject(this.terminalUnavailable());
    return backend.spawnTerminal(input);
  };
  resizeTerminal: NonNullable<ProcessBackend['resizeTerminal']> = (input) => {
    const backend = this.get(input.claim).backend;
    if (backend.resizeTerminal === undefined)
      return Promise.reject(this.terminalUnavailable());
    return backend.resizeTerminal(input);
  };
  closeTerminal: NonNullable<ProcessBackend['closeTerminal']> = (input) => {
    const backend = this.get(input.claim).backend;
    if (backend.closeTerminal === undefined)
      return Promise.reject(this.terminalUnavailable());
    return backend.closeTerminal(input);
  };
  interruptTerminal: NonNullable<ProcessBackend['interruptTerminal']> = (
    input,
  ) => {
    const backend = this.get(input.claim).backend;
    if (backend.interruptTerminal === undefined)
      return Promise.reject(this.terminalUnavailable());
    return backend.interruptTerminal(input);
  };
  private terminalUnavailable(): OperationError {
    return {
      ...failure(
        'CAPABILITY_UNAVAILABLE',
        'Native terminal operations are unavailable.',
      ),
      capability: 'io.terminal',
    };
  }
  spawn: ProcessBackend['spawn'] = (input) =>
    this.get(input.claim).backend.spawn(input);
  write: ProcessBackend['write'] = (input) =>
    this.get(input.claim).backend.write(input);
  closeStdin: ProcessBackend['closeStdin'] = (input) =>
    this.get(input.claim).backend.closeStdin(input);
  cancel: ProcessBackend['cancel'] = (claim) =>
    this.get(claim).backend.cancel(claim);
  extendDeadline: ProcessBackend['extendDeadline'] = (claim, deadline) =>
    this.get(claim).backend.extendDeadline(claim, deadline);

  cleanup: ProcessBackend['cleanup'] = (claim) => {
    const retired = this.completed.get(claim);
    return retired === undefined
      ? this.get(claim).backend.cleanup(claim)
      : Promise.resolve(structuredClone(retired));
  };

  release: ProcessBackend['release'] = (claim) => {
    const retired = this.completed.get(claim);
    if (retired !== undefined) return Promise.resolve(structuredClone(retired));
    const entry = this.get(claim);
    if (entry.release === null) {
      entry.release = Promise.resolve()
        .then(() => entry.backend.release(claim))
        .then((facts) => {
          if (
            facts.complete &&
            facts.certainty === 'proved' &&
            facts.pending.length === 0
          ) {
            this.completed.set(claim, structuredClone(facts));
            this.rememberRetired(entry);
            this.live.delete(claim);
          }
          return facts;
        })
        .finally(() => {
          entry.release = null;
        });
    }
    return entry.release;
  };

  /** Keep the last observed owner row so diagnostics outlive the live entry. */
  private rememberRetired(entry: OwnedBackend): void {
    const observed = observeNativeOwner(entry.backend, entry.owner);
    if (!observed.available) return;
    this.retiredWorkers.set(
      entry.owner.sessionId + '#' + String(entry.owner.generation),
      {
        native: {
          ...observed.value,
          state: 'retired',
          incarnation: null,
          cleanupRequested: true,
          cleanupProved: true,
        },
        operationId: null,
        endpointIds: [],
      },
    );
  }

  /** Close intake and request revocation before awaiting any cleanup observation. */
  async dispose(): Promise<{
    complete: boolean;
    pending: LaunchClaim[];
    pendingEndpoints: string[];
  }> {
    this.closed = true;
    this.retiredWorkers.clear();
    const claims = [...this.live.keys()];
    for (const claim of claims) {
      try {
        claim.revoke(
          failure('OPERATION_TERMINAL', 'The native backend is closing.'),
        );
      } catch {
        // One failed notification cannot skip revocation/release of other owners.
        // Release remains authoritative and retains any uncertain claim below.
      }
    }
    await Promise.allSettled(claims.map((claim) => this.release(claim)));
    const deadline = this.options.clock().nowMs() + 10_000;
    // Releases sharing one owner are serialized: the final one retires it.
    await Promise.allSettled(
      [...this.endpointWorkers.values()].map(async (worker) => {
        worker.closing = true;
        for (const [endpointId, requestId] of worker.endpoints)
          await this.endpointIdentity.release({
            endpointId,
            requestId,
            deadlineNativeMs: deadline,
          });
      }),
    );
    await this.pipeTransport.dispose(deadline);
    return {
      complete:
        this.live.size === 0 &&
        this.endpointWorkers.size === 0 &&
        this.pipeTransport.size === 0,
      pending: [...this.live.keys()],
      pendingEndpoints: [
        ...this.endpointOwners.keys(),
        ...this.pipeTransport.pendingEndpoints,
      ],
    };
  }

  diagnosticNativeWorkers(
    selector?: NativeDiagnosticOwner,
  ): NativeDiagnosticObservation<readonly NativeWorkerDiagnosticSubject[]> {
    const rows: NativeWorkerDiagnosticSubject[] = [];
    for (const entry of this.live.values()) {
      if (!sameDiagnosticOwner(entry.owner, selector)) continue;
      const observed = observeNativeOwner(entry.backend, entry.owner);
      if (!observed.available) return observed;
      rows.push({
        native: observed.value,
        operationId: entry.claim.operationId,
        endpointIds: [],
      });
    }
    for (const entry of this.endpointWorkers.values()) {
      if (!sameDiagnosticOwner(entry.owner, selector)) continue;
      const observed = observeNativeOwner(entry.backend, entry.owner);
      if (!observed.available) return observed;
      rows.push({
        native: observed.value,
        operationId: null,
        endpointIds: [...entry.endpoints.keys()],
      });
    }
    for (const subject of this.retiredWorkers.values()) {
      if (!sameDiagnosticOwner(subject.native.owner, selector)) continue;
      rows.push(subject);
    }
    const pipes = this.pipeTransport.diagnosticNativeWorkers(selector);
    if (!pipes.available) return pipes;
    rows.push(...pipes.value);
    return { available: true, value: rows };
  }

  /**
   * Transport bytes the broker currently holds for live operation workers:
   * received and not yet consumed, and queued toward each worker. Backends
   * without a framed transport (the reference byte path) contribute nothing.
   * The workers' own internal buffers are not visible here.
   */
  diagnosticTransportBytes(): {
    inbound: number;
    outboundData: number;
    outboundControl: number;
    workerBuffered: number;
  } {
    const total = {
      inbound: 0,
      outboundData: 0,
      outboundControl: 0,
      workerBuffered: 0,
    };
    for (const entry of [
      ...this.live.values(),
      ...this.endpointWorkers.values(),
    ]) {
      const backend = entry.backend as {
        transportQueuedBytes?: () => {
          inbound: number;
          outboundData: number;
          outboundControl: number;
          workerBuffered: number;
        };
      };
      const queued = backend.transportQueuedBytes?.();
      if (queued === undefined) continue;
      total.inbound += queued.inbound;
      total.outboundData += queued.outboundData;
      total.outboundControl += queued.outboundControl;
      total.workerBuffered += queued.workerBuffered;
    }
    return total;
  }

  diagnostics(): {
    activeWorkers: number;
    maxWorkers: number;
    closed: boolean;
  } {
    return {
      activeWorkers:
        this.live.size + this.endpointWorkers.size + this.pipeTransport.size,
      maxWorkers: this.options.maxWorkers,
      closed: this.closed,
    };
  }
}
