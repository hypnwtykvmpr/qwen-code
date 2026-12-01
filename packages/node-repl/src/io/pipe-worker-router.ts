import type {
  PipeConnectionHandle,
  PipeListenerHandle,
  PipeTransportBackend,
} from './pipe-contract.js';
import type { CleanupFacts } from './process-contract.js';
import type { OperationError, Owner } from './types.js';
import {
  observeNativeOwner,
  sameDiagnosticOwner,
  type NativeDiagnosticObservation,
  type NativeDiagnosticOwner,
  type NativeEndpointDiagnosticProvider,
  type NativeOwnerDiagnosticProvider,
  type NativeWorkerDiagnosticSubject,
} from './native-diagnostics.js';

export interface PipeWorker extends NativeOwnerDiagnosticProvider {
  readonly transport: PipeTransportBackend & NativeEndpointDiagnosticProvider;
  /** Exact worker retirement, used only when all owners close or host disposal revokes the group. */
  retire(deadlineNativeMs: number): Promise<CleanupFacts>;
}

interface Group {
  /** Unique per worker instance; a retiring worker and its successor coexist. */
  readonly key: string;
  readonly ownerKey: string;
  readonly owner: NativeDiagnosticOwner;
  readonly worker: PipeWorker;
  readonly owners: Map<string, string>;
  closing: boolean;
  retirement: Promise<CleanupFacts> | null;
}

interface Options {
  readonly create?: (owner: Readonly<Owner>) => PipeWorker;
  readonly capacity: () => boolean;
  readonly clock: PipeTransportBackend['clock'];
}

const keyOf = (owner: Owner): string =>
  JSON.stringify([
    owner.hostId,
    owner.brokerInstance,
    owner.sessionId,
    owner.generation,
  ]);
const proved = (facts: CleanupFacts): boolean =>
  facts.complete && facts.certainty === 'proved' && facts.pending.length === 0;
function failure(
  code: OperationError['code'],
  message: string,
): OperationError {
  return {
    code,
    message,
    phase: 'admission',
    certainty: 'proved',
    retryable: false,
  };
}

/** Keeps one isolated pipe worker per session generation under the shared worker cap. */
export class PipeWorkerRouter
  implements PipeTransportBackend, NativeEndpointDiagnosticProvider
{
  private readonly groups = new Map<string, Group>();
  private readonly owners = new Map<string, Group>();
  private groupSerial = 0;
  private closed = false;

  constructor(private readonly options: Options) {}
  get size(): number {
    return this.groups.size;
  }
  get pendingEndpoints(): string[] {
    return [...this.owners.keys()];
  }
  diagnosticNativeWorkers(
    selector?: NativeDiagnosticOwner,
  ): NativeDiagnosticObservation<readonly NativeWorkerDiagnosticSubject[]> {
    const rows: NativeWorkerDiagnosticSubject[] = [];
    for (const group of this.groups.values()) {
      if (!sameDiagnosticOwner(group.owner, selector)) continue;
      const observed = observeNativeOwner(group.worker, group.owner);
      if (!observed.available) return observed;
      rows.push({
        native: observed.value,
        operationId: null,
        endpointIds: [...group.owners.keys()],
      });
    }
    return { available: true, value: rows };
  }
  diagnosticNativeEndpoint: NonNullable<
    NativeEndpointDiagnosticProvider['diagnosticNativeEndpoint']
  > = (input) => {
    const provider = this.owners.get(input.endpointId)?.worker.transport;
    if (provider?.diagnosticNativeEndpoint === undefined)
      return { available: false, reason: 'not-instrumented' };
    try {
      return provider.diagnosticNativeEndpoint(input);
    } catch {
      return { available: false, reason: 'proof-unavailable' };
    }
  };
  clock(): ReturnType<PipeTransportBackend['clock']> {
    return this.options.clock();
  }
  capabilities(): ReturnType<PipeTransportBackend['capabilities']> {
    const available = this.options.create !== undefined;
    // Every accepted group must declare it; a router with no accepted hello
    // has nothing to read the fact from.
    const groups = [...this.groups.values()];
    const oneWay =
      available &&
      groups.length > 0 &&
      groups.every(
        (group) => group.worker.transport.capabilities().oneWay === true,
      );
    // Any adopted group that lacks the adapter can serve a one-way open, so one
    // narrowed group narrows the router.
    const oneWayNarrowed =
      available &&
      groups.some(
        (group) =>
          group.worker.transport.capabilities().oneWayNarrowed === true,
      );
    return {
      listen: available,
      connect: available,
      halfClose: false,
      bytePath: 'native',
      oneWay,
      oneWayNarrowed,
      detail: available
        ? null
        : 'The provisioned worker has no native pipe transport.',
    };
  }

  private prepare(input: {
    owner: Owner;
    endpointId: string;
    requestId: string;
    signal: AbortSignal;
  }): Group {
    if (this.closed)
      throw failure('ENDPOINT_CLOSED', 'Pipe worker intake is closed.');
    if (input.signal.aborted)
      throw failure('SESSION_RESET', 'The pipe owner was revoked.');
    const key = keyOf(input.owner);
    const holder = this.owners.get(input.endpointId);
    if (holder !== undefined && holder.ownerKey !== key)
      throw failure(
        'ENDPOINT_MISSING',
        'This session does not own the pipe endpoint.',
      );
    // An identity the retiring worker still holds is never re-issued on a
    // successor: its exact owner answers or refuses it.
    if (holder?.closing)
      throw failure(
        'BACKEND_UNAVAILABLE',
        'The session pipe worker is still retiring.',
      );
    let group = holder ?? this.currentGroup(key);
    if (group === undefined) {
      if (this.options.create === undefined)
        throw failure(
          'CAPABILITY_UNAVAILABLE',
          'Native pipes are unavailable.',
        );
      if (!this.options.capacity())
        throw {
          ...failure(
            'CAPACITY_EXCEEDED',
            'Native worker capacity is occupied.',
          ),
          dimension: 'threads.maxWorkers',
          scope: 'installation',
          retryable: true,
        } satisfies OperationError;
      group = {
        key: `${key}#${this.groupSerial++}`,
        ownerKey: key,
        owner: {
          sessionId: input.owner.sessionId,
          generation: input.owner.generation,
        },
        worker: this.options.create(Object.freeze({ ...input.owner })),
        owners: new Map(),
        closing: false,
        retirement: null,
      };
      this.groups.set(group.key, group);
    }
    const request = group.owners.get(input.endpointId);
    if (request !== undefined && request !== input.requestId)
      throw failure(
        'REQUEST_CONFLICT',
        'The pipe endpoint has another request identity.',
      );
    // Register before awaiting dispatch: even a timeout retains the exact provisional owner.
    group.owners.set(input.endpointId, input.requestId);
    this.owners.set(input.endpointId, group);
    return group;
  }

  /** The newest worker of this owner that is not retiring its last endpoint. */
  private currentGroup(ownerKey: string): Group | undefined {
    let current: Group | undefined;
    for (const group of this.groups.values())
      if (group.ownerKey === ownerKey && !group.closing) current = group;
    return current;
  }

  listen: PipeTransportBackend['listen'] = async (input) => {
    const group = this.prepare(input);
    const handle = await group.worker.transport.listen(input);
    // A one-way endpoint answers with its single connection handle.
    return 'streamNumber' in handle
      ? this.wrapConnection(group, handle)
      : this.wrapListener(group, handle);
  };
  connect: PipeTransportBackend['connect'] = async (input) => {
    const group = this.prepare(input);
    return this.wrapConnection(
      group,
      await group.worker.transport.connect(input),
    );
  };
  accept: PipeTransportBackend['accept'] = async (input) => {
    const key = keyOf(input.owner);
    if (
      this.owners.get(input.endpointId) === undefined &&
      this.currentGroup(key) === undefined
    )
      throw failure(
        'ENDPOINT_MISSING',
        'No pipe worker belongs to this session.',
      );
    const group = this.prepare(input);
    return this.wrapConnection(
      group,
      await group.worker.transport.accept(input),
    );
  };

  cleanupOpen: PipeTransportBackend['cleanupOpen'] = async (input) => {
    const group = this.owners.get(input.endpointId);
    if (group === undefined)
      return { scope: 'job', complete: true, certainty: 'proved', pending: [] };
    if (group.ownerKey !== keyOf(input.owner))
      throw failure(
        'ENDPOINT_MISSING',
        'This session does not own the pipe endpoint.',
      );
    if (group.owners.get(input.endpointId) !== input.requestId)
      throw failure(
        'REQUEST_CONFLICT',
        'Cleanup does not match the pipe opening request.',
      );
    if (group.owners.size === 1) group.closing = true;
    const facts = await group.worker.transport.cleanupOpen(input);
    return this.release(group, input.endpointId, facts, input.deadlineNativeMs);
  };

  private wrapListener(
    group: Group,
    handle: PipeListenerHandle,
  ): PipeListenerHandle {
    return {
      endpointId: handle.endpointId,
      listenerId: handle.listenerId,
      workerIncarnation: handle.workerIncarnation,
      resolved: handle.resolved,
      consumerMode: handle.consumerMode,
      maxConnections: handle.maxConnections,
      close: async (input) => {
        if (group.owners.size === 1) group.closing = true;
        const facts = await handle.close(input);
        return this.release(
          group,
          handle.endpointId,
          facts,
          input.deadlineNativeMs,
        );
      },
    };
  }

  private wrapConnection(
    group: Group,
    handle: PipeConnectionHandle,
  ): PipeConnectionHandle {
    // Explicit forwarding also preserves prototype methods and live property getters.
    return {
      endpointId: handle.endpointId,
      listenerId: handle.listenerId,
      peer: handle.peer,
      halfClose: handle.halfClose,
      streamNumber: handle.streamNumber,
      workerIncarnation: handle.workerIncarnation,
      outputBounds: handle.outputBounds,
      counters: (direction) => handle.counters(direction),
      offset: (direction) => handle.offset(direction),
      read: (input) => handle.read(input),
      write: (input) => handle.write(input),
      settleIo: (input) => handle.settleIo(input),
      close: async (input) => {
        if (input.direction === undefined && group.owners.size === 1)
          group.closing = true;
        const observed = await handle.close(input);
        if (input.direction !== undefined) return observed;
        const facts = await this.release(
          group,
          handle.endpointId,
          observed,
          input.deadlineNativeMs,
        );
        return { ...observed, ...facts };
      },
    };
  }

  private async retire(group: Group, deadline: number): Promise<CleanupFacts> {
    if (group.retirement === null) {
      group.retirement = group.worker.retire(deadline).finally(() => {
        group.retirement = null;
      });
    }
    return group.retirement;
  }

  private async release(
    group: Group,
    endpointId: string,
    facts: CleanupFacts,
    deadline: number,
  ): Promise<CleanupFacts> {
    if (!proved(facts) || !group.owners.has(endpointId)) return facts;
    if (group.owners.size === 1) {
      group.closing = true;
      const retired = await this.retire(group, deadline);
      if (!proved(retired))
        return {
          ...retired,
          pending: [...new Set([...retired.pending, endpointId])],
        };
    }
    group.owners.delete(endpointId);
    if (this.owners.get(endpointId) === group) this.owners.delete(endpointId);
    if (group.owners.size === 0 && this.groups.get(group.key) === group)
      this.groups.delete(group.key);
    return facts;
  }

  async dispose(deadline: number): Promise<void> {
    this.closed = true;
    await Promise.allSettled(
      [...this.groups.values()].map(async (group) => {
        group.closing = true;
        const facts = await this.retire(group, deadline);
        if (!proved(facts)) return;
        for (const endpointId of group.owners.keys()) {
          if (this.owners.get(endpointId) === group)
            this.owners.delete(endpointId);
        }
        group.owners.clear();
        if (this.groups.get(group.key) === group) this.groups.delete(group.key);
      }),
    );
  }
}
