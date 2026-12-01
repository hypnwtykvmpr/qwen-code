/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Development-only in-memory stand-in for the documented JavaScript bridge and
 * the MCP tool shapes used by the typed recipes.
 *
 * This is a stub: it proves that recipes run against the declared surface with
 * deterministic identities. It is not a runtime, a native backend or a hub, and
 * its output is never acceptance evidence. It writes no files.
 */

import { createHash } from 'node:crypto';

import { createDefaultLimits } from '../../../../src/io/limits.js';
import type { RunResult } from '../../../../src/io/operations.js';
import { failure, success } from '../../../../src/io/response.js';
import {
  CAPABILITY_NAMES,
  type ArtifactOrigin,
  type ArtifactReceipt,
  type CapabilitySet,
  type ErrorCode,
  type ConsumerMode,
  type EndpointDescriptor,
  type FileEndpoint,
  type FileSink,
  type FileSource,
  type GapPage,
  type IoSpec,
  type LookupResult,
  type NodeReplBridge,
  type OperationHandle,
  type OperationRef,
  type OperationStatus,
  type OperationStreams,
  type Owner,
  type PipeConnection,
  type PipeConnectionCloseResult,
  type PipeListener,
  type PipeListenerCloseResult,
  type RenderMode,
  type RequestId,
  type SessionDescriptor,
  type SessionPage,
  type SpawnSpec,
  type StageStatus,
  type StreamRef,
  type StreamStatus,
  type TimingCoverage,
} from '../../../../src/io/types.js';
import { isRequestId } from '../../../../src/io/validation.js';
import {
  descriptorHandle,
  parseSessionHandle,
} from '../../../../src/sessions/handles.js';
import type { RecipeToolClient } from '../../recipes/tools.js';

export const DEVELOPMENT_STUB_MARKER =
  'development stub: in-memory fake, not execution evidence';

const OWNER: Owner = {
  hostId: 'stub-host',
  brokerInstance: 'stub-broker',
  sessionId: 's-00000000-0000-7000-8000-000000000000',
  generation: 1,
};
const INCARNATION = 'stub-worker-1';
const LIMITS = createDefaultLimits();

function iso(seconds: number): string {
  return new Date(Date.UTC(2026, 0, 2, 3, 4, seconds)).toISOString();
}

function hex32(value: number): string {
  return value.toString(16).padStart(32, '0');
}

function capabilities(): CapabilitySet {
  const features = {} as CapabilitySet['features'];
  for (const name of CAPABILITY_NAMES) {
    features[name] = { supported: false, reason: 'not-implemented' };
  }
  return { features };
}

function backend(): SessionDescriptor['backend'] {
  return {
    broker: { kind: 'typescript', version: 'stub' },
    kernel: { kind: 'node-persistent', nodeVersion: 'stub' },
    native: {
      kind: 'node-reference',
      version: 'stub',
      workerIncarnation: INCARNATION,
      cleanupScope: 'job',
    },
  };
}

function emptyGaps(streamNumber: number, direction: 'in' | 'out'): GapPage {
  return {
    streamNumber,
    direction,
    ranges: [],
    nextCursor: null,
    truncated: false,
    retainedRanges: 0,
  };
}

function timing(): TimingCoverage {
  return {
    state: 'complete',
    reason: null,
    indexedThrough: 0,
    retainedRecords: 0,
    retainedBytes: 0,
    residentBytes: 0,
  };
}

interface DirectionBuffer {
  buffer: Buffer;
  readCursor: number;
  readonly writes: Map<string, { offset: number; bytes: Buffer }>;
}

function directionBuffer(): DirectionBuffer {
  return { buffer: Buffer.alloc(0), readCursor: 0, writes: new Map() };
}

interface StubPipeEndpoint {
  readonly endpointId: string;
  readonly streamNumber: number;
  readonly consumerMode: ConsumerMode;
  readonly endpoint: FileEndpoint;
  closed: boolean;
  /** Bytes this endpoint reads. */
  readonly inbound: DirectionBuffer;
  /** Bytes this endpoint writes; the peer reads the same buffer. */
  readonly outbound: DirectionBuffer;
}

interface StubListener {
  readonly listenerId: string;
  readonly endpointId: string;
  readonly requestId: RequestId;
  readonly endpoint: FileEndpoint;
  readonly consumerMode: ConsumerMode;
  readonly pending: Map<
    RequestId,
    {
      resolve: (connection: PipeConnection) => void;
      reject: (error: unknown) => void;
    }
  >;
  readonly accepted: Map<RequestId, PipeConnection>;
  readonly acceptedSpecs: Map<
    RequestId,
    { consumerMode: ConsumerMode | undefined; deadlineMs: number | undefined }
  >;
  readonly clients: StubPipeEndpoint[];
}

interface StubOperation {
  readonly requestId: RequestId;
  readonly operationId: string;
  readonly kind: 'process' | 'pipeline' | 'terminal' | 'copy';
  readonly spec: IoSpec;
  readonly streams: OperationStreams;
  readonly content: Buffer;
  readonly artifacts: ArtifactReceipt[];
  version: number;
}

interface StubArtifact {
  readonly receipt: ArtifactReceipt;
  readonly payload: Buffer;
}

export interface DevelopmentStub extends RecipeToolClient {
  readonly bridge: NodeReplBridge;
  /** The canonical codec handle for the current descriptor. */
  initialSessionHandle(): string;
  reset(): void;
  simulateLostReset(): void;
  simulateLostClose(): void;
  loseResetReply(): void;
  loseCloseReply(): void;
  setPendingCleanup(endpointId: string, pending: boolean): void;
  operationCount(): number;
}

class World {
  sequence = 0;
  streamNumber = 0;
  generation = 1;
  state: 'open' | 'closed' | 'expired' = 'open';
  readonly listeners = new Map<string, StubListener>();
  readonly pipes = new Map<string, StubPipeEndpoint>();
  readonly operations = new Map<RequestId, StubOperation>();
  readonly lookups = new Map<RequestId, LookupResult>();
  readonly artifacts = new Map<string, StubArtifact>();
  readonly pendingCleanup = new Set<string>();

  initialSessionHandle(): string {
    return this.session().handle;
  }

  nextRequestId(): RequestId {
    this.sequence += 1;
    return `r1.${1_760_000_000_000 + this.sequence}.${hex32(this.sequence)}`;
  }

  nextId(prefix: string): string {
    this.sequence += 1;
    return `${prefix}.${this.sequence}`;
  }

  nextStream(): number {
    this.streamNumber += 2;
    return this.streamNumber;
  }

  session(): SessionDescriptor {
    const base: Omit<SessionDescriptor, 'handle'> = {
      hostId: OWNER.hostId,
      brokerInstance: OWNER.brokerInstance,
      sessionId: OWNER.sessionId,
      generation: this.generation,
      label: 'recipe',
      cwd: 'stub-cwd',
      envBaselineId: 'stub-env',
      configVersion: 1,
      state: this.state,
      backend: backend(),
      capabilities: capabilities(),
      limits: LIMITS,
      activeJobs: this.operations.size,
      usage: { rssBytes: null, cpuMs: null, openHandles: null },
      protocolVersion: LIMITS.protocolVersion,
      createdAt: iso(0),
      lastActivityAt: iso(1),
      expiresAt: this.state === 'closed' ? null : iso(3600),
    };
    return { ...base, handle: descriptorHandle(base) };
  }

  streamRef(
    kind: StreamRef['kind'],
    direction: 'in' | 'out',
    streamNumber: number,
    media: 'bytes' | 'terminal',
    operationId: string | null,
    endpointId: string | null,
  ): StreamRef {
    return {
      owner: OWNER,
      workerIncarnation: INCARNATION,
      operationId,
      endpointId,
      streamNumber,
      kind,
      direction,
      media,
      halfClose: 'unsupported',
      finalOffset: null,
    };
  }

  receipt(origin: ArtifactOrigin, payload: Buffer): ArtifactReceipt {
    const receiptId = this.nextId('rcpt');
    const artifactId = this.nextId('art');
    const receipt: ArtifactReceipt = {
      receiptId,
      artifactId,
      hostId: OWNER.hostId,
      installationId: 'stub-installation',
      origin,
      byteRange: { start: 0, end: payload.length },
      state: 'complete',
      digest: {
        algorithm: 'sha-256',
        hex: createHash('sha256').update(payload).digest('hex'),
      },
      mediaType: 'application/octet-stream',
      localPath: `stub-artifacts/${artifactId}.bin`,
      pinnedUntil: null,
      expiresAt: iso(7200),
      retentionDeadline: 2,
      releasedAt: null,
    };
    this.artifacts.set(receiptId, { receipt, payload: Buffer.from(payload) });
    return receipt;
  }

  operationOrigin(
    requestId: RequestId,
    operationId: string,
    streamNumber: number,
    name: 'stdout' | 'stderr' | 'terminal',
  ): ArtifactOrigin {
    return {
      requestId,
      owner: OWNER,
      workerIncarnation: INCARNATION,
      streamNumber,
      direction: 'out',
      kind: 'operation',
      operationId,
      name,
    };
  }

  endpointOrigin(
    requestId: RequestId,
    endpointId: string,
    streamNumber: number,
    endpointKind: 'file-source' | 'pipe-connection',
  ): ArtifactOrigin {
    return {
      requestId,
      owner: OWNER,
      workerIncarnation: INCARNATION,
      streamNumber,
      direction: 'out',
      kind: 'endpoint',
      endpointId,
      endpointKind,
    };
  }

  streamStatus(
    stream: StreamRef,
    artifact: ArtifactReceipt | null,
  ): StreamStatus {
    return {
      stream,
      counters: {
        accepted: 0,
        written: 0,
        peerRead: null,
        retained: 0,
        discarded: 0,
      },
      oldestReplayableOffset: null,
      finalOffset: null,
      outputComplete: true,
      disposition: 'complete',
      gaps: null,
      lineTiming: null,
      artifact,
    };
  }

  stage(index: number): StageStatus {
    return {
      index,
      state: 'draining',
      terminal: 'succeeded',
      exitCode: 0,
      signal: null,
      counters: { stdin: 0, stdout: 0, stderr: 0 },
      gaps: null,
      stderrArtifact: null,
      cleanup: { scope: 'job', complete: true, certainty: 'proved' },
    };
  }

  operationRef(op: StubOperation): OperationRef {
    return {
      owner: OWNER,
      workerIncarnation: INCARNATION,
      operationId: op.operationId,
      requestId: op.requestId,
      lifetime: 'session',
      state: 'draining',
      terminal: 'succeeded',
    };
  }

  operationStatus(op: StubOperation): OperationStatus {
    op.version += 1;
    const streams: StreamStatus[] = [];
    const add = (
      stream: StreamRef | null,
      artifact: ArtifactReceipt | null,
    ) => {
      if (stream !== null) streams.push(this.streamStatus(stream, artifact));
    };
    if (op.streams.kind === 'process') {
      add(op.streams.stdout, op.artifacts[0] ?? null);
      add(op.streams.stderr, null);
    } else if (op.streams.kind === 'pipeline') {
      add(op.streams.stdout, op.artifacts[0] ?? null);
    } else if (op.streams.kind === 'terminal') {
      add(op.streams.output, op.artifacts[0] ?? null);
    } else if (op.streams.kind === 'copy') {
      add(op.streams.sink, null);
    }
    return {
      version: op.version,
      owner: OWNER,
      workerIncarnation: INCARNATION,
      operationId: op.operationId,
      requestId: op.requestId,
      lifetime: 'session',
      state: 'draining',
      terminal: 'succeeded',
      terminalCause: { kind: 'completed' },
      secondaryErrors: [],
      cleanupComplete: true,
      cleanupScope: 'job',
      cleanupCertainty: 'proved',
      outputComplete: true,
      cleanupPredicates: {
        termination: 'observed',
        ownedScope: 'empty',
        pendingIo: 'none',
        finalization: 'complete',
      },
      milestones: {
        processExitAt: null,
        treeExitAt: null,
        outputEofAt: { stdout: null, stderr: null },
      },
      streams,
      stages:
        op.streams.kind === 'pipeline'
          ? op.streams.stages
          : op.kind === 'pipeline'
            ? [this.stage(0), this.stage(1)]
            : [],
      startedAt: iso(2),
      deadlineAt: iso(1800),
      expiresAt: this.state === 'closed' ? null : iso(3600),
      heartbeatAt: iso(3),
      resolved: {
        program: null,
        cwd: 'stub-cwd',
        envBaselineId: 'stub-env',
        engine: null,
        profile: null,
        interactive: null,
        backend: 'node-reference',
        cleanupScope: 'job',
      },
      retainedRange: { start: 0, end: op.content.length },
      artifacts: [...op.artifacts],
      nativeError: null,
    };
  }

  createOperation(
    operationId: string,
    kind: StubOperation['kind'],
    requestId: RequestId,
    spec: IoSpec,
    streams: OperationStreams,
    content: Buffer,
    artifacts: ArtifactReceipt[],
  ): StubOperation {
    const op: StubOperation = {
      requestId,
      operationId,
      kind,
      spec,
      streams,
      content,
      artifacts,
      version: 0,
    };
    this.operations.set(requestId, op);
    this.lookups.set(requestId, {
      lookupKind: 'operation',
      operation: this.operationStatus(op),
    });
    return op;
  }

  endpointDescriptor(
    endpoint: StubPipeEndpoint,
    requestId: RequestId,
    capture: boolean,
  ): EndpointDescriptor {
    const readable = {
      ...this.streamRef(
        'pipe',
        'out',
        endpoint.streamNumber,
        'bytes',
        null,
        endpoint.endpointId,
      ),
    };
    const writable = {
      ...this.streamRef(
        'pipe',
        'in',
        endpoint.streamNumber,
        'bytes',
        null,
        endpoint.endpointId,
      ),
    };
    const receipt =
      capture && endpoint.inbound.buffer.length > 0
        ? this.receipt(
            this.endpointOrigin(
              requestId,
              endpoint.endpointId,
              endpoint.streamNumber,
              'pipe-connection',
            ),
            endpoint.inbound.buffer,
          )
        : null;
    return {
      endpointId: endpoint.endpointId,
      requestId,
      owner: OWNER,
      workerIncarnation: INCARNATION,
      state: endpoint.closed ? 'closed' : 'ready',
      kind: 'pipe-connection',
      listenerId: null,
      endpoint: endpoint.endpoint,
      streams: [readable, writable],
      consumerMode: endpoint.consumerMode,
      retainedRange: { start: 0, end: endpoint.inbound.buffer.length },
      capture: receipt,
      createdAt: iso(4),
      deadlineAt: iso(1800),
      counters: {
        accepted: endpoint.inbound.buffer.length,
        written: endpoint.inbound.buffer.length,
        peerRead: null,
        retained: endpoint.inbound.buffer.length,
        discarded: 0,
      },
      error: null,
    };
  }
}

const world = new World();

interface HandleOk {
  readonly ok: true;
  readonly descriptor: SessionDescriptor;
}

interface HandleError {
  readonly ok: false;
  readonly error: {
    readonly code: ErrorCode;
    readonly phase: 'admission' | 'lookup';
    readonly message: string;
    readonly retryable: boolean;
    readonly hostId?: string;
  };
}

function handleFailure(
  code: ErrorCode,
  phase: 'admission' | 'lookup',
  message: string,
): HandleError {
  return {
    ok: false,
    error: { code, phase, message, retryable: false, hostId: OWNER.hostId },
  };
}

/** Wrong host/broker precedes unknown; generation follows identity. */
function checkHandle(
  handle: string,
  forExecution: boolean,
): HandleOk | HandleError {
  const parsed = parseSessionHandle(handle);
  if (parsed === null) {
    return handleFailure(
      'ARGUMENT_INVALID',
      'admission',
      'The session handle is not a bounded structural handle.',
    );
  }
  if (
    (parsed.hostId !== null && parsed.hostId !== OWNER.hostId) ||
    (parsed.brokerInstance !== null &&
      parsed.brokerInstance !== OWNER.brokerInstance)
  ) {
    return handleFailure(
      'SESSION_WRONG_BROKER',
      'admission',
      'The handle belongs to another host or broker instance.',
    );
  }
  if (parsed.sessionId !== OWNER.sessionId) {
    return handleFailure(
      'SESSION_UNKNOWN',
      'admission',
      'Unknown session handle.',
    );
  }
  if (parsed.generation !== world.generation) {
    return handleFailure(
      'SESSION_GENERATION_STALE',
      forExecution ? 'admission' : 'lookup',
      `The handle names generation ${parsed.generation}; the session is at ${world.generation}.`,
    );
  }
  if (forExecution && world.state === 'closed') {
    return handleFailure(
      'SESSION_CLOSED',
      'admission',
      'The session is closed.',
    );
  }
  return { ok: true, descriptor: world.session() };
}

/** Resume is a recovery read: it may present an older generation, never newer. */
function checkResume(handle: string): HandleOk | HandleError {
  const parsed = parseSessionHandle(handle);
  if (parsed === null) {
    return handleFailure(
      'ARGUMENT_INVALID',
      'admission',
      'The session handle is not a bounded structural handle.',
    );
  }
  if (
    (parsed.hostId !== null && parsed.hostId !== OWNER.hostId) ||
    (parsed.brokerInstance !== null &&
      parsed.brokerInstance !== OWNER.brokerInstance)
  ) {
    return handleFailure(
      'SESSION_WRONG_BROKER',
      'admission',
      'The handle belongs to another host or broker instance.',
    );
  }
  if (parsed.sessionId !== OWNER.sessionId) {
    return handleFailure(
      'SESSION_UNKNOWN',
      'admission',
      'Unknown session handle.',
    );
  }
  if (world.state === 'closed') {
    return handleFailure(
      'SESSION_CLOSED',
      'admission',
      'The session is closed.',
    );
  }
  if (world.state === 'expired') {
    return handleFailure(
      'SESSION_EXPIRED',
      'admission',
      'The session expired.',
    );
  }
  if (parsed.generation > world.generation) {
    return handleFailure(
      'SESSION_GENERATION_STALE',
      'admission',
      `The handle names generation ${parsed.generation}; the session is at ${world.generation}.`,
    );
  }
  return { ok: true, descriptor: world.session() };
}

function unavailable(method: string): never {
  throw new Error(`${DEVELOPMENT_STUB_MARKER} (${method})`);
}

function retainedPage(
  content: Buffer,
  cursor: number,
  maxBytes: number,
  decoder: 'utf-8' | 'utf-8-lossy' | 'utf-16le' | 'system-codepage' | 'bytes',
  render: RenderMode | undefined,
  streamNumber: number,
  direction: 'in' | 'out',
): {
  data: string;
  encoding: 'utf8' | 'base64';
  cursor: number;
  gaps: GapPage;
  truncated: boolean;
  retainedEnd: number;
  render: RenderMode;
  renderedText: string | null;
  timingCoverage: TimingCoverage;
} {
  if (!Number.isSafeInteger(cursor) || cursor < 0 || cursor > content.length) {
    throw {
      code: 'STREAM_CURSOR_OUT_OF_RANGE',
      message: 'cursor is outside retained data',
    };
  }
  if (!Number.isSafeInteger(maxBytes) || maxBytes <= 0) {
    throw { code: 'ARGUMENT_INVALID', message: 'maxBytes must be positive' };
  }
  const end = Math.min(content.length, cursor + maxBytes);
  const slice = content.subarray(cursor, end);
  const mode: RenderMode = render ?? 'raw';
  const data =
    mode === 'lines'
      ? ''
      : decoder === 'bytes'
        ? slice.toString('base64')
        : slice.toString('utf8');
  return {
    data,
    encoding: decoder === 'bytes' ? 'base64' : 'utf8',
    cursor: end,
    gaps: emptyGaps(streamNumber, direction),
    truncated: false,
    retainedEnd: content.length,
    render: mode,
    renderedText: mode === 'lines' ? slice.toString('utf8') : null,
    timingCoverage: timing(),
  };
}

function makeOperationHandle(op: StubOperation): OperationHandle {
  return {
    operationId: op.operationId,
    requestId: op.requestId,
    status: async () => world.operationStatus(op),
    wait: async () => ({ status: world.operationStatus(op), done: true }),
    ready: async () => ({ launched: true, status: world.operationStatus(op) }),
    cancel: async () => ({
      requested: true,
      acknowledgedAt: iso(5),
      cleanup: 'complete',
      scope: 'job',
      discarded: null,
    }),
    deadline: {
      extend: async () => ({ accepted: true, deadlineAt: iso(1900) }),
    },
    streams: op.streams,
    write: async (spec) => ({
      acceptedBytes: spec.bytes.length,
      nextOffset: spec.offset + spec.bytes.length,
      replayed: false,
    }),
    closeStdin: async () => ({ fence: 'applied' }),
    readRetained: async (spec) => {
      if (op.streams.kind === 'copy' || op.streams.kind === 'none') {
        throw {
          code: 'STREAM_UNBOUND',
          message: 'the operation has no readable stream',
        };
      }
      return retainedPage(
        op.content,
        spec.cursor,
        spec.maxBytes,
        spec.decoder,
        spec.render,
        1,
        'out',
      );
    },
    resize: async () => {
      if (op.streams.kind !== 'terminal') {
        throw {
          code: 'CAPABILITY_UNAVAILABLE',
          message: 'resize requires a terminal operation',
        };
      }
      return { applied: true };
    },
    artifacts: async () => [...op.artifacts],
  };
}

function spawnOperation(
  requestId: RequestId,
  spec: SpawnSpec,
  kind: 'process' | 'terminal',
): OperationHandle {
  const terminal = spec.mode === 'terminal';
  const streamNumber = world.nextStream();
  const content = Buffer.from(
    terminal ? 'hello\r\nexit\r\n' : 'producer output\n',
  );
  const operationId = world.nextId('op');
  const streams: OperationStreams = terminal
    ? {
        kind: 'terminal',
        input: world.streamRef(
          'terminal-input',
          'in',
          streamNumber,
          'terminal',
          operationId,
          null,
        ),
        output: world.streamRef(
          'terminal-output',
          'out',
          streamNumber,
          'terminal',
          operationId,
          null,
        ),
      }
    : {
        kind: 'process',
        stdin: world.streamRef(
          'process-stdin',
          'in',
          streamNumber,
          'bytes',
          operationId,
          null,
        ),
        stdout: world.streamRef(
          'process-stdout',
          'out',
          streamNumber,
          'bytes',
          operationId,
          null,
        ),
        stderr: world.streamRef(
          'process-stderr',
          'out',
          streamNumber + 1,
          'bytes',
          operationId,
          null,
        ),
      };
  const op = world.createOperation(
    operationId,
    kind,
    requestId,
    { kind: 'spawn', ...spec },
    streams,
    content,
    [],
  );
  if (spec.output?.capture === 'artifact' || spec.output?.capture === 'auto') {
    op.artifacts.push(
      world.receipt(
        world.operationOrigin(
          requestId,
          op.operationId,
          streamNumber,
          terminal ? 'terminal' : 'stdout',
        ),
        content,
      ),
    );
  }
  return makeOperationHandle(op);
}

function pipelineOperation(
  requestId: RequestId,
  spec: IoSpec,
): OperationHandle {
  if (spec.kind !== 'pipeline') {
    throw { code: 'ARGUMENT_INVALID', message: 'expected a pipeline spec' };
  }
  const streamNumber = world.nextStream();
  const operationId = world.nextId('op');
  const content = Buffer.from('pipeline output\n');
  const stages = spec.stages.map((_stage, index) => world.stage(index));
  const streams: OperationStreams = {
    kind: 'pipeline',
    stdin: null,
    stdout: world.streamRef(
      'process-stdout',
      'out',
      streamNumber,
      'bytes',
      operationId,
      null,
    ),
    stderr: [],
    stages,
  };
  const op = world.createOperation(
    operationId,
    'pipeline',
    requestId,
    spec,
    streams,
    content,
    [],
  );
  if (spec.output?.capture === 'artifact' || spec.output?.capture === 'auto') {
    op.artifacts.push(
      world.receipt(
        world.operationOrigin(
          requestId,
          op.operationId,
          streamNumber,
          'stdout',
        ),
        content,
      ),
    );
  }
  return makeOperationHandle(op);
}

function copyOperation(requestId: RequestId, spec: IoSpec): OperationHandle {
  if (spec.kind !== 'copy') {
    throw { code: 'ARGUMENT_INVALID', message: 'expected a copy spec' };
  }
  const streamNumber = world.nextStream();
  const operationId = world.nextId('op');
  const source = world.streamRef(
    'file-source',
    'out',
    streamNumber,
    'bytes',
    null,
    world.nextId('ep'),
  );
  const sink = world.streamRef(
    'file-sink',
    'in',
    streamNumber + 1,
    'bytes',
    null,
    world.nextId('ep'),
  );
  const op = world.createOperation(
    operationId,
    'copy',
    requestId,
    spec,
    { kind: 'copy', source, sink },
    Buffer.alloc(0),
    [],
  );
  return makeOperationHandle(op);
}

function pipeConnection(
  endpoint: StubPipeEndpoint,
  peer: StubPipeEndpoint,
  requestId: RequestId,
): PipeConnection {
  return {
    streamNumber: endpoint.streamNumber,
    endpoint: world.endpointDescriptor(endpoint, requestId, true),
    readable: world.streamRef(
      'pipe',
      'out',
      endpoint.streamNumber,
      'bytes',
      null,
      endpoint.endpointId,
    ),
    writable: world.streamRef(
      'pipe',
      'in',
      endpoint.streamNumber,
      'bytes',
      null,
      endpoint.endpointId,
    ),
    readBytes: async (spec) => {
      if (endpoint.consumerMode === 'retained') {
        throw {
          code: 'CONSUMER_MODE_CONFLICT',
          message: 'a retained endpoint is not destructively readable',
        };
      }
      if (spec.maxBytes <= 0) {
        throw {
          code: 'ARGUMENT_INVALID',
          message: 'maxBytes must be positive',
        };
      }
      if (endpoint.inbound.readCursor >= endpoint.inbound.buffer.length) {
        return { bytes: new Uint8Array(0), eof: true };
      }
      const end = Math.min(
        endpoint.inbound.buffer.length,
        endpoint.inbound.readCursor + spec.maxBytes,
      );
      const bytes = Uint8Array.from(
        endpoint.inbound.buffer.subarray(endpoint.inbound.readCursor, end),
      );
      endpoint.inbound.readCursor = end;
      return { bytes, eof: end >= endpoint.inbound.buffer.length };
    },
    readRetained: async (spec) =>
      retainedPage(
        endpoint.inbound.buffer,
        spec.cursor,
        spec.maxBytes,
        spec.decoder,
        spec.render,
        endpoint.streamNumber,
        'out',
      ),
    writeBytes: async (spec) => {
      const prior = endpoint.inbound.writes.get(spec.writeId);
      if (prior !== undefined) {
        if (
          prior.offset !== spec.offset ||
          !prior.bytes.equals(Buffer.from(spec.bytes))
        ) {
          throw {
            code: 'REQUEST_CONFLICT',
            message: 'write id reused with different bytes',
          };
        }
        return {
          acceptedBytes: 0,
          nextOffset: spec.offset + prior.bytes.length,
          deadlineAt: iso(1800),
          replayed: true,
        };
      }
      const destination = endpoint.outbound;
      if (spec.offset !== destination.buffer.length) {
        throw {
          code: 'STREAM_OFFSET_MISMATCH',
          message: 'write offset is not the accepted frontier',
        };
      }
      const bytes = Buffer.from(spec.bytes);
      destination.buffer = Buffer.concat([destination.buffer, bytes]);
      endpoint.inbound.writes.set(spec.writeId, { offset: spec.offset, bytes });
      return {
        acceptedBytes: bytes.length,
        nextOffset: spec.offset + bytes.length,
        deadlineAt: iso(1800),
        replayed: false,
      };
    },
    shutdownWrite: async () => ({
      supported: false,
      fence: null,
      code: 'CAPABILITY_UNAVAILABLE',
    }),
    close: async (): Promise<PipeConnectionCloseResult> => {
      endpoint.closed = true;
      peer.closed = true;
      const pending = world.pendingCleanup.has(endpoint.endpointId)
        ? [endpoint.endpointId]
        : [];
      return {
        closed: pending.length === 0,
        closedDirections: ['out', 'in'],
        disposition: pending.length === 0 ? 'drained' : 'discarded',
        discarded: [],
        pendingCleanup: pending,
      };
    },
  };
}

function completeAccept(
  listener: StubListener,
  requestId: RequestId,
  clientEndpoint: StubPipeEndpoint,
): void {
  const pending = listener.pending.get(requestId);
  if (pending === undefined) return;
  listener.pending.delete(requestId);
  const server: StubPipeEndpoint = {
    endpointId: world.nextId('ep.server'),
    streamNumber: clientEndpoint.streamNumber,
    consumerMode: listener.consumerMode,
    endpoint: listener.endpoint,
    closed: false,
    inbound: clientEndpoint.outbound,
    outbound: clientEndpoint.inbound,
  };
  const connection = pipeConnection(server, clientEndpoint, requestId);
  listener.accepted.set(requestId, connection);
  world.pipes.set(server.endpointId, server);
  world.lookups.set(requestId, {
    lookupKind: 'endpoint',
    endpoint: world.endpointDescriptor(server, requestId, true),
  });
  pending.resolve(connection);
}

function createListener(spec: {
  requestId: RequestId;
  endpoint: FileEndpoint;
  consumerMode?: ConsumerMode;
}): PipeListener {
  const listenerId = world.nextId('ls');
  const endpointId = world.nextId('ep.listener');
  const listener: StubListener = {
    listenerId,
    endpointId,
    requestId: spec.requestId,
    endpoint: spec.endpoint,
    consumerMode: spec.consumerMode ?? 'live',
    pending: new Map(),
    accepted: new Map(),
    acceptedSpecs: new Map(),
    clients: [],
  };
  const key =
    spec.endpoint.kind === 'local'
      ? spec.endpoint.name
      : spec.endpoint.kind +
        ':' +
        ('path' in spec.endpoint ? spec.endpoint.path : '');
  world.listeners.set(key, listener);
  return {
    listenerId,
    endpointId,
    requestId: spec.requestId,
    endpoint: {
      endpointId,
      requestId: spec.requestId,
      owner: OWNER,
      workerIncarnation: INCARNATION,
      state: 'ready',
      kind: 'pipe-listener',
      listenerId,
      endpoint: spec.endpoint,
      streams: [],
      consumerMode: listener.consumerMode,
      retainedRange: null,
      capture: null,
      createdAt: iso(6),
      deadlineAt: iso(1800),
      counters: {
        accepted: 0,
        written: 0,
        peerRead: null,
        retained: 0,
        discarded: 0,
      },
      error: null,
    },
    consumerMode: listener.consumerMode,
    accept: (acceptSpec) => {
      const mode = acceptSpec.consumerMode;
      if (mode !== undefined && mode !== 'live' && mode !== 'retained')
        return Promise.reject({
          code: 'ARGUMENT_INVALID',
          message: 'an unknown consumer mode is not a mode',
        });
      const recorded = listener.acceptedSpecs.get(acceptSpec.requestId);
      if (recorded !== undefined) {
        if (
          recorded.consumerMode !== mode ||
          recorded.deadlineMs !== acceptSpec.deadlineMs
        )
          return Promise.reject({
            code: 'REQUEST_CONFLICT',
            message: 'the accepted requestId was reused with new parameters',
          });
        const replay = listener.accepted.get(acceptSpec.requestId);
        if (replay !== undefined) return Promise.resolve(replay);
      } else if (mode !== undefined && mode !== listener.consumerMode) {
        return Promise.reject({
          code: 'CONSUMER_MODE_CONFLICT',
          message: 'the listener fixed a different consumer mode',
        });
      }
      return new Promise<PipeConnection>((resolve, reject) => {
        listener.pending.set(acceptSpec.requestId, { resolve, reject });
        if (recorded === undefined)
          listener.acceptedSpecs.set(acceptSpec.requestId, {
            consumerMode: mode,
            deadlineMs: acceptSpec.deadlineMs,
          });
        const client = listener.clients.shift();
        if (client !== undefined)
          completeAccept(listener, acceptSpec.requestId, client);
      });
    },
    close: async (): Promise<PipeListenerCloseResult> => {
      for (const pending of listener.pending.values()) {
        pending.reject({ code: 'ENDPOINT_CLOSED', message: 'listener closed' });
      }
      listener.pending.clear();
      return { closed: true, pending: [], pendingCleanup: [] };
    },
  };
}

function connectPipe(spec: {
  requestId: RequestId;
  endpoint: FileEndpoint;
  consumerMode?: ConsumerMode;
}): PipeConnection {
  const key =
    spec.endpoint.kind === 'local'
      ? spec.endpoint.name
      : spec.endpoint.kind +
        ':' +
        ('path' in spec.endpoint ? spec.endpoint.path : '');
  const listener = world.listeners.get(key);
  if (listener === undefined) {
    throw {
      code: 'ENDPOINT_MISSING',
      message: 'no listener owns this endpoint',
    };
  }
  const client: StubPipeEndpoint = {
    endpointId: world.nextId('ep.client'),
    streamNumber: world.nextStream(),
    consumerMode: spec.consumerMode ?? listener.consumerMode,
    endpoint: spec.endpoint,
    closed: false,
    inbound: directionBuffer(),
    outbound: directionBuffer(),
  };
  world.pipes.set(client.endpointId, client);
  const pendingRequest = [...listener.pending.keys()][0];
  if (pendingRequest !== undefined) {
    completeAccept(listener, pendingRequest, client);
  } else {
    listener.clients.push(client);
  }
  return pipeConnection(client, client, spec.requestId);
}

function fileSource(
  requestId: RequestId,
  path: string,
  mode: ConsumerMode,
): FileSource {
  const endpointId = world.nextId('ep.file');
  const stream = world.streamRef(
    'file-source',
    'out',
    world.nextStream(),
    'bytes',
    null,
    endpointId,
  );
  const content = Buffer.from(`source:${path}`);
  const descriptor: EndpointDescriptor = {
    endpointId,
    requestId,
    owner: OWNER,
    workerIncarnation: INCARNATION,
    state: 'ready',
    kind: 'file-source',
    listenerId: null,
    endpoint: { kind: 'windows-pipe', path },
    streams: [stream],
    consumerMode: mode,
    retainedRange: { start: 0, end: content.length },
    capture: null,
    createdAt: iso(7),
    deadlineAt: iso(1800),
    counters: {
      accepted: content.length,
      written: 0,
      peerRead: null,
      retained: content.length,
      discarded: 0,
    },
    error: null,
  };
  const source: FileSource = {
    endpoint: descriptor,
    path,
    stream,
    consumerMode: mode,
    readRetained: async (spec) =>
      retainedPage(
        content,
        spec.cursor,
        spec.maxBytes,
        spec.decoder,
        spec.render,
        stream.streamNumber,
        'out',
      ),
    cancel: async () => undefined,
    close: async () => undefined,
    ref: () => ({ kind: 'file-source', source }),
  };
  return source;
}

function fileSink(
  requestId: RequestId,
  path: string,
  mode: ConsumerMode,
): FileSink {
  const endpointId = world.nextId('ep.file');
  const stream = world.streamRef(
    'file-sink',
    'in',
    world.nextStream(),
    'bytes',
    null,
    endpointId,
  );
  const descriptor: EndpointDescriptor = {
    endpointId,
    requestId,
    owner: OWNER,
    workerIncarnation: INCARNATION,
    state: 'ready',
    kind: 'file-sink',
    listenerId: null,
    endpoint: { kind: 'windows-pipe', path },
    streams: [stream],
    consumerMode: mode,
    retainedRange: { start: 0, end: 0 },
    committed: null,
    capture: null,
    createdAt: iso(8),
    deadlineAt: iso(1800),
    counters: {
      accepted: 0,
      written: 0,
      peerRead: null,
      retained: 0,
      discarded: 0,
    },
    error: null,
  };
  const sink: FileSink = {
    endpoint: descriptor,
    path,
    stream,
    cancel: async () => undefined,
    close: async () => ({ committed: true, bytes: 0 }),
    ref: () => ({ kind: 'file-sink', sink }),
  };
  return sink;
}

export const developmentStub: DevelopmentStub = {
  bridge: {
    io: {
      newRequestId: () => world.nextRequestId(),
      endpointRef: (stream) => ({ kind: 'stream', stream }),
      spawn: async (spec) =>
        spawnOperation(
          spec.requestId,
          spec,
          spec.mode === 'terminal' ? 'terminal' : 'process',
        ),
      pipeline: async (spec) =>
        pipelineOperation(spec.requestId, { kind: 'pipeline', ...spec }),
      shell: async () => unavailable('io.shell'),
      cmdFile: async () => unavailable('io.cmdFile'),
      copy: async (spec) =>
        copyOperation(spec.requestId, { kind: 'copy', ...spec }),
      pipe: {
        listen: async (spec) => createListener(spec),
        connect: async (spec) => connectPipe(spec),
      },
      file: {
        source: async (spec) =>
          fileSource(spec.requestId, spec.path, spec.consumerMode ?? 'live'),
        sink: async (spec) =>
          fileSink(spec.requestId, spec.path, spec.consumerMode ?? 'live'),
      },
    },
    desktop: {
      acquire: async () => unavailable('desktop.acquire'),
      renew: async () => unavailable('desktop.renew'),
      status: async () => unavailable('desktop.status'),
      release: async () => unavailable('desktop.release'),
      handoff: async () => unavailable('desktop.handoff'),
      pause: async () => unavailable('desktop.pause'),
      withLease: async () => unavailable('desktop.withLease'),
    },
    process: {
      tree: async () => unavailable('io.process.tree'),
    },
  },
  io_run: async (input) => {
    const checked = checkHandle(input.session, true);
    if (!checked.ok) return failure(checked.error);
    try {
      if (input.spec.kind === 'pipeline') {
        pipelineOperation(input.requestId, input.spec);
      } else if (input.spec.kind === 'spawn') {
        spawnOperation(
          input.requestId,
          input.spec,
          input.spec.mode === 'terminal' ? 'terminal' : 'process',
        );
      } else if (input.spec.kind === 'copy') {
        copyOperation(input.requestId, input.spec);
      } else {
        unavailable('io_run');
      }
      const record = world.operations.get(input.requestId);
      if (record === undefined)
        throw { code: 'INTERNAL', message: 'operation missing' };
      const status = world.operationStatus(record);
      const run: RunResult = {
        operation: world.operationRef(record),
        status,
        output: {
          streams: status.streams.map((stream) => ({
            name: stream.stream.media === 'terminal' ? 'terminal' : 'stdout',
            cursor: 0,
            text: record.content.toString('utf8'),
            encoding: 'utf8',
            truncated: false,
            disposition: 'complete',
            gaps: null,
            render: 'raw',
            renderedText: null,
            timingCoverage: timing(),
            ...(stream.artifact === null ? {} : { artifact: stream.artifact }),
          })),
          budget: { bytes: record.content.length, estimatedTokens: 1 },
        },
      };
      return success(run);
    } catch (error) {
      return failure({
        code: 'INTERNAL',
        phase: 'admission',
        message: error instanceof Error ? error.message : 'stub run failed',
        retryable: false,
      });
    }
  },
  io_lookup: async (input) => {
    if (!isRequestId(input.requestId)) {
      return failure({
        code: 'ARGUMENT_INVALID',
        phase: 'lookup',
        message: 'requestId is not a supported canonical identity.',
        retryable: false,
      });
    }
    const record = world.lookups.get(input.requestId);
    if (record?.lookupKind === 'endpoint') {
      const pipe = world.pipes.get(record.endpoint.endpointId);
      if (pipe !== undefined) {
        return success({
          lookupKind: 'endpoint',
          endpoint: world.endpointDescriptor(pipe, input.requestId, true),
        });
      }
    }
    return success(
      record ?? {
        lookupKind: 'unknown-or-expired',
        requestId: input.requestId,
      },
    );
  },
  io_list: async (input) => {
    const checked = checkHandle(input.session, false);
    if (!checked.ok) return failure(checked.error);
    const operations = [...world.operations.values()].map((op) =>
      world.operationStatus(op),
    );
    const endpoints = [...world.pipes.values()].map((pipe) =>
      world.endpointDescriptor(pipe, world.nextRequestId(), true),
    );
    return success({ operations, endpoints, nextCursor: null });
  },
  session_list: async (input) => {
    const session = world.session();
    const sessions =
      session.state === 'closed' && input?.includeClosed !== true
        ? []
        : [session];
    const page: SessionPage = { sessions, nextCursor: null };
    return success(page);
  },
  session_resume: async (input) => {
    const checked = checkResume(input.session);
    if (!checked.ok) return failure(checked.error);
    return success(checked.descriptor);
  },
  io_artifact_read: async (input) => {
    const stored = world.artifacts.get(input.receipt);
    if (stored === undefined) {
      return failure({
        code: 'ARTIFACT_NOT_FOUND',
        phase: 'artifact',
        message: 'no such artifact receipt',
        retryable: false,
      });
    }
    const cursor =
      typeof input.cursor === 'string'
        ? Number(input.cursor)
        : (input.cursor ?? 0);
    const page = retainedPage(
      stored.payload,
      cursor,
      input.maxBytes,
      input.decoder,
      input.render,
      0,
      'out',
    );
    return success({ ...page, artifact: stored.receipt });
  },
  io_artifact_export: async (input) => {
    const stored = world.artifacts.get(input.receipt);
    if (stored === undefined) {
      return failure({
        code: 'ARTIFACT_NOT_FOUND',
        phase: 'artifact',
        message: 'no such artifact receipt',
        retryable: false,
      });
    }
    return success({
      receiptId: input.receipt,
      localPath: input.destination,
      bytes: stored.payload.length,
      digest: stored.receipt.digest,
    });
  },
  initialSessionHandle: () => world.initialSessionHandle(),
  reset: () => {
    world.sequence = 0;
    world.streamNumber = 0;
    world.generation = 1;
    world.state = 'open';
    world.listeners.clear();
    world.pipes.clear();
    world.operations.clear();
    world.lookups.clear();
    world.artifacts.clear();
    world.pendingCleanup.clear();
  },
  simulateLostReset: () => {
    world.generation += 1;
    world.state = 'open';
  },
  simulateLostClose: () => {
    world.state = 'closed';
  },
  loseResetReply: () => {
    world.generation += 1;
    world.state = 'open';
  },
  loseCloseReply: () => {
    world.state = 'closed';
  },
  setPendingCleanup: (endpointId: string, pending: boolean) => {
    if (pending) world.pendingCleanup.add(endpointId);
    else world.pendingCleanup.delete(endpointId);
  },
  operationCount: () => world.operations.size,
};

export const developmentStubBridge: NodeReplBridge = developmentStub.bridge;
export const developmentStubTools: RecipeToolClient = developmentStub;
