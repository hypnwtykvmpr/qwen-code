import type {
  EndpointBinding,
  EndpointIdentityBackend,
} from './endpoint-contract.js';
import type { OperationError, Owner, StreamDirection } from './types.js';
import { ERROR_CODES } from './types.js';
import type {
  NativeDiagnosticObservation,
  NativeEndpointDiagnosticProvider,
  NativeEndpointScope,
} from './native-diagnostics.js';

const MAX_BINDINGS = 256;

type OpenInput = Parameters<EndpointIdentityBackend['open']>[0];
type ReleaseInput = Parameters<EndpointIdentityBackend['release']>[0];
type ObjectValue = Record<string, unknown>;

export interface EndpointControl {
  readonly owner: Owner;
  now(): number;
  start(): Promise<void>;
  incarnation(): string | null;
  request(payload: ObjectValue, deadline: number): Promise<ObjectValue>;
  numberInUse(number: number): boolean;
}

interface Entry {
  readonly input: OpenInput;
  readonly directions: readonly StreamDirection[];
  readonly seen: Set<StreamDirection>;
  binding: EndpointBinding | null;
  failure: OperationError | null;
  opening: boolean;
  release: Promise<boolean> | null;
  promise: Promise<EndpointBinding>;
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

function object(value: unknown): value is ObjectValue {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function sameOwner(left: Owner, right: unknown): boolean {
  return (
    object(right) &&
    left.hostId === right['hostId'] &&
    left.brokerInstance === right['brokerInstance'] &&
    left.sessionId === right['sessionId'] &&
    left.generation === right['generation']
  );
}

function responseError(reply: ObjectValue): OperationError {
  const detail = reply['error'];
  if (
    object(detail) &&
    typeof detail['code'] === 'string' &&
    (ERROR_CODES as readonly string[]).includes(detail['code'])
  ) {
    return failure(
      detail['code'] as OperationError['code'],
      String(detail['message'] ?? 'Endpoint allocation was refused.'),
    );
  }
  return failure(
    'PROTOCOL_VIOLATION',
    'The endpoint refusal has no recognized error.',
  );
}

/** Endpoint OPEN is validated before its acknowledgement can publish an identity. */
export class NativeEndpointBindings
  implements NativeEndpointDiagnosticProvider
{
  private readonly entries = new Map<string, Entry>();
  private readonly byRequest = new Map<string, string>();
  /** Exact release/retirement proof only; evicted identities are unavailable. */
  private readonly resolved = new Set<string>();

  constructor(private readonly control: EndpointControl) {}

  get size(): number {
    return this.entries.size;
  }
  ownsNumber(number: number): boolean {
    return [...this.entries.values()].some(
      (entry) => entry.binding?.streamNumber === number,
    );
  }
  get opening(): boolean {
    return [...this.entries.values()].some((entry) => entry.opening);
  }

  diagnosticNativeEndpoint(input: {
    readonly endpointId: string;
    readonly scope: NativeEndpointScope;
  }): NativeDiagnosticObservation<{ readonly proved: boolean }> {
    if (input.scope !== 'identity')
      return { available: false, reason: 'proof-unavailable' };
    if (this.entries.has(input.endpointId))
      return { available: true, value: { proved: false } };
    if (this.resolved.has(input.endpointId))
      return { available: true, value: { proved: true } };
    return { available: false, reason: 'proof-unavailable' };
  }

  open(input: OpenInput): Promise<EndpointBinding> {
    if (!sameOwner(this.control.owner, input.owner))
      return Promise.reject(
        failure(
          'SESSION_WRONG_BROKER',
          'Endpoint owner does not match this worker.',
        ),
      );
    const directions = [...new Set(input.directions)].sort();
    if (
      !input.endpointId ||
      Buffer.byteLength(input.endpointId) > 256 ||
      input.endpointId.includes('\0') ||
      !input.requestId ||
      Buffer.byteLength(input.requestId) > 256 ||
      input.requestId.includes('\0') ||
      directions.length !== input.directions.length ||
      directions.length < 1 ||
      directions.length > 2 ||
      directions.some((direction) => direction !== 'in' && direction !== 'out')
    )
      return Promise.reject(
        failure(
          'ARGUMENT_INVALID',
          'Endpoint identity and directions must be bounded.',
        ),
      );
    const existing = this.entries.get(input.endpointId);
    if (existing !== undefined) {
      if (
        existing.input.requestId !== input.requestId ||
        existing.directions.join() !== directions.join()
      )
        return Promise.reject(
          failure(
            'REQUEST_CONFLICT',
            'The endpoint allocation has different arguments.',
          ),
        );
      return existing.promise.then((binding) => ({ ...binding }));
    }
    if (this.byRequest.has(input.requestId))
      return Promise.reject(
        failure(
          'REQUEST_CONFLICT',
          'The allocation request already names another endpoint.',
        ),
      );
    if (this.entries.size >= MAX_BINDINGS)
      return Promise.reject(
        failure(
          'CAPACITY_EXCEEDED',
          'The endpoint binding capacity is occupied.',
        ),
      );
    if (input.signal.aborted)
      return Promise.reject(
        failure('SESSION_RESET', 'The endpoint lease was revoked.'),
      );
    if (this.control.now() >= input.deadlineNativeMs)
      return Promise.reject(
        failure('DEADLINE_EXPIRED', 'Endpoint allocation is no longer live.'),
      );
    const entry: Entry = {
      input: { ...input, owner: { ...input.owner } },
      directions,
      seen: new Set(),
      binding: null,
      failure: null,
      opening: true,
      release: null,
      promise: Promise.resolve(null as unknown as EndpointBinding),
    };
    // Keep the reservation reachable before startup or any native request.
    this.resolved.delete(input.endpointId);
    this.entries.set(input.endpointId, entry);
    this.byRequest.set(input.requestId, input.endpointId);
    entry.promise = this.allocate(entry).finally(() => {
      entry.opening = false;
    });
    // The caller owns the error; release also observes it before reclaiming.
    void entry.promise.catch(() => undefined);
    return entry.promise.then((binding) => ({ ...binding }));
  }

  private async allocate(entry: Entry): Promise<EndpointBinding> {
    const input = entry.input;
    await this.control.start();
    if (input.signal.aborted)
      throw failure(
        'SESSION_RESET',
        'The endpoint lease was revoked during startup.',
      );
    if (this.control.now() >= input.deadlineNativeMs)
      throw failure(
        'DEADLINE_EXPIRED',
        'Endpoint allocation ended during worker startup.',
      );
    const reply = await this.control.request(
      {
        kind: 'endpoint-open',
        requestId: input.requestId,
        endpointId: input.endpointId,
        directions: entry.directions,
      },
      input.deadlineNativeMs,
    );
    if (
      reply['requestId'] !== input.requestId ||
      reply['endpointId'] !== input.endpointId
    )
      throw failure(
        'PROTOCOL_VIOLATION',
        'Endpoint acknowledgement identity does not match the request.',
      );
    if (reply['accepted'] !== true) throw responseError(reply);
    if (entry.failure !== null) throw entry.failure;
    const streams = reply['streams'];
    if (
      entry.binding === null ||
      !object(streams) ||
      Object.keys(streams).length !== entry.directions.length ||
      entry.directions.some(
        (direction) =>
          !entry.seen.has(direction) ||
          streams[direction] !== entry.binding!.streamNumber,
      )
    )
      throw failure(
        'PROTOCOL_VIOLATION',
        'Endpoint acknowledgement disagrees with its OPEN binding.',
      );
    if (input.signal.aborted)
      throw failure(
        'SESSION_RESET',
        'The endpoint lease was revoked before acknowledgement.',
      );
    if (this.control.now() >= input.deadlineNativeMs)
      throw failure(
        'DEADLINE_EXPIRED',
        'Endpoint allocation ended before acknowledgement.',
      );
    return { ...entry.binding };
  }

  /** Returns an error for an unsolicited or contradictory OPEN. */
  onOpen(open: ObjectValue): OperationError | null {
    const entry =
      typeof open['endpointId'] === 'string'
        ? this.entries.get(open['endpointId'])
        : undefined;
    const invalid = (message: string) => {
      const reason = failure('PROTOCOL_VIOLATION', message);
      if (entry !== undefined) entry.failure ??= reason;
      return reason;
    };
    if (entry === undefined || !entry.opening)
      return invalid('Endpoint OPEN has no pending allocation.');
    const number = open['streamNumber'];
    const direction = open['direction'];
    const incarnation = this.control.incarnation();
    if (
      !Number.isSafeInteger(number) ||
      (number as number) <= 0 ||
      this.control.numberInUse(number as number) ||
      open['operationId'] !== null ||
      open['workerIncarnation'] !== incarnation ||
      incarnation === null ||
      !sameOwner(entry.input.owner, open['owner']) ||
      open['media'] !== 'bytes' ||
      open['halfClose'] !== 'unsupported' ||
      open['finalOffset'] !== null ||
      (direction !== 'in' && direction !== 'out') ||
      !entry.directions.includes(direction) ||
      open['kindName'] !==
        (direction === 'out' ? 'endpoint-source' : 'endpoint-sink')
    )
      return invalid(
        'Endpoint OPEN does not match its reserved owner, incarnation or direction.',
      );
    for (const other of this.entries.values()) {
      if (other !== entry && other.binding?.streamNumber === number)
        return invalid('Endpoint OPEN reuses another endpoint stream number.');
    }
    if (entry.binding !== null && entry.binding.streamNumber !== number)
      return invalid('Duplex endpoint OPEN changed its stream number.');
    entry.binding = {
      streamNumber: number as number,
      workerIncarnation: incarnation,
    };
    entry.seen.add(direction);
    return null;
  }

  release(input: ReleaseInput): Promise<boolean> {
    const entry = this.entries.get(input.endpointId);
    if (entry === undefined) return Promise.resolve(true);
    if (entry.input.requestId !== input.requestId)
      return Promise.reject(
        failure(
          'REQUEST_CONFLICT',
          'The release request does not own this endpoint.',
        ),
      );
    if (entry.release !== null) return entry.release;
    entry.release = this.releaseEntry(entry, input).finally(() => {
      entry.release = null;
    });
    return entry.release;
  }

  private async releaseEntry(
    entry: Entry,
    input: ReleaseInput,
  ): Promise<boolean> {
    // Do not issue a release while its open can still create a later binding.
    if (entry.opening) return false;
    if (this.control.now() >= input.deadlineNativeMs) return false;
    try {
      const reply = await this.control.request(
        {
          kind: 'endpoint-release',
          requestId: input.requestId,
          endpointId: input.endpointId,
        },
        input.deadlineNativeMs,
      );
      if (
        reply['requestId'] !== input.requestId ||
        reply['endpointId'] !== input.endpointId ||
        typeof reply['released'] !== 'boolean'
      )
        return false;
      // released:false explicitly means the binding was already absent. This
      // method reports cleanup proof, not whether this request changed the map.
      this.rememberResolved(input.endpointId);
      this.entries.delete(input.endpointId);
      this.byRequest.delete(input.requestId);
      return true;
    } catch {
      return false;
    }
  }

  /** Only the adapter may call this after proving this exact worker retired. */
  retired(): void {
    for (const endpointId of this.entries.keys())
      this.rememberResolved(endpointId);
    this.entries.clear();
    this.byRequest.clear();
  }

  private rememberResolved(endpointId: string): void {
    this.resolved.delete(endpointId);
    this.resolved.add(endpointId);
    if (this.resolved.size > MAX_BINDINGS) {
      const oldest = this.resolved.values().next();
      if (!oldest.done) this.resolved.delete(oldest.value);
    }
  }
}
