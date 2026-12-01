import type { AdmissionService } from './admission-types.js';
import type {
  ManagedIoHostContext,
  ManagedIoMethod,
} from './kernel-io-contract.js';
import { operationToolHandlers } from './operation-tools.js';
import { createPipeKernelDispatcher } from './pipe-kernel-bridge.js';
import type { PipeEndpointRegistry } from './pipe-registry.js';
import type {
  ManagedOperationBroker,
  OperationRegistry,
} from './operations.js';
import { failure, success } from './response.js';
import type {
  CopySpec,
  LimitSet,
  OperationRef,
  OperationStreams,
  SpawnSpec,
  StreamRef,
  ToolResult,
} from './types.js';

export interface ManagedIoCellContext {
  readonly session: string;
  /** Host-owned execution/generation fence; never supplied by the kernel. */
  readonly isActive: () => boolean;
  /**
   * Host-owned completion of the originating evaluation, distinct from the
   * per-call dispatch signal. Cell lifetime is refused without it.
   */
  readonly completion: AbortSignal;
  readonly onOperation: (operation: OperationRef) => void;
}

function object(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function exact(value: unknown): value is number {
  return Number.isSafeInteger(value) && (value as number) >= 0;
}

/**
 * An input offset in either form the MCP surface takes. The handler parses it
 * and answers an out-of-range value with the same STREAM_OFFSET_OVERFLOW.
 */
function offsetInput(value: unknown): value is number | string {
  return typeof value === 'number' || typeof value === 'string';
}

function terminalGeometry(value: unknown): value is number {
  return (
    typeof value === 'number' &&
    Number.isSafeInteger(value) &&
    value >= 1 &&
    value <= 1000
  );
}

/** Explicit terminal refs from one status projection; never a process alias. */
function terminalStreamsFromStatus(
  status: import('./types.js').OperationStatus,
): Extract<OperationStreams, { kind: 'terminal' }> | { kind: 'none' } {
  const input = status.streams.find(
    (item) =>
      item.stream.kind === 'terminal-input' && item.stream.direction === 'in',
  )?.stream;
  const output = status.streams.find(
    (item) =>
      item.stream.kind === 'terminal-output' && item.stream.direction === 'out',
  )?.stream;
  return input === undefined || output === undefined
    ? { kind: 'none' }
    : { kind: 'terminal', input, output };
}

/** Rebuild the public pipeline stream view from one status projection. */
function pipelineStreamsFromStatus(
  status: import('./types.js').OperationStatus,
): Extract<OperationStreams, { kind: 'pipeline' }> {
  const stdin =
    status.streams.find((item) => item.stream.direction === 'in')?.stream ??
    null;
  const stdout =
    status.streams.find(
      (item) =>
        item.stream.direction === 'out' &&
        item.stream.kind === 'process-stdout',
    )?.stream ?? null;
  const stderr: Array<{ stageIndex: number; stream: StreamRef }> = [];
  for (const item of status.streams) {
    if (
      item.stream.direction !== 'out' ||
      item.stream.kind !== 'process-stderr'
    )
      continue;
    // Only an explicit stage identity maps; a missing one is never guessed.
    if (
      typeof item.stageIndex !== 'number' ||
      !Number.isSafeInteger(item.stageIndex) ||
      item.stageIndex < 0
    )
      continue;
    stderr.push({ stageIndex: item.stageIndex, stream: item.stream });
  }
  stderr.sort((left, right) => left.stageIndex - right.stageIndex);
  return {
    kind: 'pipeline',
    stdin,
    stdout,
    stderr,
    stages: [...status.stages],
  };
}

/** One dispatcher over the existing broker; no separate admission or ownership. */
export function createManagedIoContext(
  services: {
    registry: OperationRegistry;
    broker: ManagedOperationBroker;
    admission: AdmissionService;
    limits: LimitSet;
    pipes?: PipeEndpointRegistry;
    /**
     * Kernel-bridge byte accounting for diagnostics: the encoded size of each
     * admitted managed-I/O request is held from dispatch until its reply.
     */
    meter?: KernelBridgeMeter;
  },
  cell: ManagedIoCellContext,
): ManagedIoHostContext {
  const { registry, broker, limits } = services;
  const handlers = operationToolHandlers({ registry, broker });
  const dispatchPipe =
    services.pipes === undefined
      ? null
      : createPipeKernelDispatcher({ pipes: services.pipes, registry, limits });
  const trackedStarts = new Set<string>();
  const referenceLimit = Math.max(
    1,
    Math.min(
      limits.records.paginationMax,
      Math.floor(limits.managed.resultMaxBytes / 4096),
    ),
  );
  const descriptor = () => registry.describe(cell.session);
  const invalid = (message: string) =>
    failure(
      {
        code: 'ARGUMENT_INVALID',
        phase: 'admission',
        message,
        retryable: false,
      },
      descriptor(),
    );
  const unavailable = (message: string) =>
    failure(
      {
        code: 'CAPABILITY_UNAVAILABLE',
        phase: 'admission',
        message,
        retryable: false,
      },
      descriptor(),
    );

  async function dispatch(
    method: ManagedIoMethod,
    payload: unknown,
    signal: AbortSignal,
  ): Promise<ToolResult<unknown>> {
    if (
      signal.aborted ||
      !cell.isActive() ||
      (method === 'ready' && cell.completion.aborted)
    ) {
      return failure(
        {
          code: 'SESSION_RESET',
          phase: 'admission',
          message: 'The originating execution is no longer active.',
          retryable: false,
        },
        descriptor(),
      );
    }
    if (!object(payload))
      return invalid('Managed I/O arguments must be an object.');
    if (
      (method.startsWith('pipe') && method !== 'pipeline') ||
      method === 'listenerClose'
    )
      return dispatchPipe === null
        ? unavailable('Pipe transport is not connected.')
        : dispatchPipe(method, payload, cell.session);
    if (method === 'fileSource' || method === 'fileSink') {
      if (
        typeof payload['requestId'] !== 'string' ||
        typeof payload['path'] !== 'string' ||
        (payload['deadlineMs'] !== undefined &&
          !exact(payload['deadlineMs'])) ||
        (payload['overwrite'] !== undefined &&
          typeof payload['overwrite'] !== 'boolean') ||
        (payload['consumerMode'] !== undefined &&
          payload['consumerMode'] !== 'live' &&
          payload['consumerMode'] !== 'retained')
      )
        return invalid(
          'A file endpoint needs a requestId, path and bounded options.',
        );
      const result = await broker.endpointCreate({
        session: cell.session,
        requestId: payload['requestId'],
        spec: {
          kind: method === 'fileSource' ? 'file-source' : 'file-sink',
          path: payload['path'],
          ...(payload['overwrite'] === undefined
            ? {}
            : { overwrite: payload['overwrite'] }),
        },
        ...(payload['deadlineMs'] === undefined
          ? {}
          : { deadlineMs: payload['deadlineMs'] as number }),
        ...(payload['consumerMode'] === undefined
          ? {}
          : { consumerMode: payload['consumerMode'] }),
        waitMs: limits.operations.runWaitMaxMs,
      });
      return result.ok
        ? success(result.value, descriptor())
        : failure(result.error, descriptor());
    }
    if (
      method === 'endpointStatus' ||
      method === 'endpointRead' ||
      method === 'endpointClose'
    ) {
      if (
        typeof payload['endpointId'] !== 'string' ||
        payload['endpointId'].length === 0 ||
        payload['endpointId'].length > 256
      )
        return invalid('An endpoint identity is required.');
      const address = {
        session: cell.session,
        endpointId: payload['endpointId'],
      };
      let owned = broker.endpointStatus(address);
      if (!owned.ok) return failure(owned.error, descriptor());
      if (method === 'endpointStatus') {
        if (owned.value.state === 'opening') {
          await new Promise((resolve) =>
            setTimeout(resolve, limits.operations.runWaitDefaultMs),
          );
          owned = broker.endpointStatus(address);
        }
        return owned.ok
          ? success(owned.value, descriptor())
          : failure(owned.error, descriptor());
      }
      if (method === 'endpointClose') {
        if (
          (payload['cancel'] !== undefined &&
            typeof payload['cancel'] !== 'boolean') ||
          (payload['drainDeadlineMs'] !== undefined &&
            !exact(payload['drainDeadlineMs']))
        )
          return invalid('Endpoint close options must be bounded.');
        const result = await broker.endpointClose({
          ...address,
          ...(payload['cancel'] === undefined
            ? {}
            : { cancel: payload['cancel'] }),
          ...(payload['drainDeadlineMs'] === undefined
            ? {}
            : { drainDeadlineMs: payload['drainDeadlineMs'] as number }),
        });
        return result.ok
          ? success(result.value, descriptor())
          : failure(result.error, descriptor());
      }
      const stream = owned.value.streams.find(
        (item) => item.direction === 'out',
      );
      if (stream === undefined)
        return invalid('The endpoint has no readable direction.');
      if (
        !exact(payload['cursor']) ||
        !exact(payload['maxBytes']) ||
        payload['maxBytes'] === 0 ||
        payload['maxBytes'] > limits.bytes.ioReadMaxBytes
      )
        return invalid(
          'The read cursor and bounded maxBytes must be exact counts.',
        );
      const decoder = payload['decoder'];
      if (
        decoder !== 'utf-8' &&
        decoder !== 'utf-8-lossy' &&
        decoder !== 'utf-16le' &&
        decoder !== 'system-codepage' &&
        decoder !== 'bytes'
      )
        return invalid('A retained-read decoder is required.');
      const render = payload['render'];
      if (render !== undefined && render !== 'raw' && render !== 'lines')
        return invalid('render must be raw or lines.');
      if (
        payload['gapCursor'] !== undefined &&
        typeof payload['gapCursor'] !== 'string'
      )
        return invalid('gapCursor must be a string.');
      const read = await handlers.io_read({
        session: cell.session,
        selector: {
          endpointId: address.endpointId,
          streamNumber: stream.streamNumber,
          direction: 'out',
        },
        cursor: payload['cursor'],
        maxBytes: payload['maxBytes'],
        decoder,
        ...(render === undefined ? {} : { render }),
        ...(payload['gapCursor'] === undefined
          ? {}
          : { gapCursor: payload['gapCursor'] as string }),
      });
      if (!read.ok) return read;
      const refreshed = broker.endpointStatus(address);
      return success(
        {
          ...read.result,
          retainedEnd: refreshed.ok
            ? (refreshed.value.retainedRange?.end ?? read.result.cursor)
            : read.result.cursor,
        },
        descriptor(),
      );
    }
    if (
      method === 'spawn' ||
      method === 'copy' ||
      method === 'shell' ||
      method === 'cmdFile' ||
      method === 'pipeline'
    ) {
      const kind = method === 'cmdFile' ? 'cmd-file' : method;
      if (
        (payload['kind'] !== undefined && payload['kind'] !== kind) ||
        typeof payload['requestId'] !== 'string'
      )
        return invalid(
          `${method} requires its specification and durable requestId.`,
        );
      const { requestId, ...spec } = payload;
      if (!trackedStarts.has(requestId)) {
        if (trackedStarts.size >= referenceLimit) {
          // Retained request lookup still precedes a fresh-call capacity refusal.
          if ((await services.admission.lookup(requestId)) === null)
            return failure(
              {
                code: 'CAPACITY_EXCEEDED',
                phase: 'admission',
                message:
                  'The current cell has filled its bounded operation-reference result. Start another cell to create more operations.',
                retryable: false,
                dimension: 'managed.resultMaxBytes',
              },
              descriptor(),
            );
        } else trackedStarts.add(requestId);
      }
      if (signal.aborted || !cell.isActive())
        return failure(
          {
            code: 'SESSION_RESET',
            phase: 'admission',
            message:
              'The originating execution ended before operation dispatch.',
            retryable: false,
          },
          descriptor(),
        );
      const operationSpec =
        method === 'copy'
          ? { ...(spec as unknown as CopySpec), kind: 'copy' as const }
          : method === 'shell'
            ? {
                ...(spec as unknown as import('./types.js').ShellSpec),
                kind: 'shell' as const,
              }
            : method === 'cmdFile'
              ? {
                  ...(spec as unknown as import('./types.js').CmdFileSpec),
                  kind: 'cmd-file' as const,
                }
              : method === 'pipeline'
                ? {
                    ...(spec as unknown as import('./types.js').PipelineSpec),
                    kind: 'pipeline' as const,
                  }
                : { ...(spec as unknown as SpawnSpec), kind: 'spawn' as const };
      const result = await broker.run({
        session: cell.session,
        requestId,
        spec: operationSpec,
        waitMs: limits.operations.runWaitDefaultMs,
        origin: {
          isActive: () => !signal.aborted && cell.isActive(),
          completion: cell.completion,
          onOperation: (operation) => {
            if (trackedStarts.has(requestId)) cell.onOperation(operation);
          },
        },
      });
      if (!result.ok) return failure(result.error, descriptor());
      const streams = result.value.status.streams;
      const source = streams.find(
        (item) => item.stream.direction === 'out',
      )?.stream;
      const sink = streams.find(
        (item) => item.stream.direction === 'in',
      )?.stream;
      const view: OperationStreams =
        method === 'copy'
          ? source && sink
            ? { kind: 'copy', source, sink }
            : { kind: 'none' }
          : method === 'pipeline'
            ? pipelineStreamsFromStatus(result.value.status)
            : method === 'spawn' &&
                (spec as unknown as SpawnSpec).mode === 'terminal'
              ? terminalStreamsFromStatus(result.value.status)
              : {
                  kind: 'process',
                  stdin:
                    streams.find(
                      (stream) => stream.stream.kind === 'process-stdin',
                    )?.stream ?? null,
                  stdout:
                    streams.find(
                      (stream) => stream.stream.kind === 'process-stdout',
                    )?.stream ?? null,
                  stderr:
                    streams.find(
                      (stream) => stream.stream.kind === 'process-stderr',
                    )?.stream ?? null,
                };
      return success(
        {
          operationId: result.value.operation.operationId,
          requestId,
          streams: view,
        },
        descriptor(),
      );
    }
    const operation = payload['operation'];
    if (
      typeof operation !== 'string' ||
      operation.length === 0 ||
      operation.length > 256
    )
      return invalid('An operation identity is required.');
    const address = { session: cell.session, operation };
    if (method === 'status') return handlers.io_status(address);
    if (method === 'artifacts') {
      const status = await handlers.io_status(address);
      return status.ok
        ? success(status.result.artifacts, descriptor())
        : status;
    }
    if (method === 'cancel') {
      const graceful = payload['gracefulMs'];
      if (
        graceful !== undefined &&
        (!exact(graceful) || graceful > limits.cancellation.cleanupObjectiveMs)
      )
        return invalid(
          'gracefulMs must be an exact non-negative count within the cleanup objective.',
        );
      return handlers.io_cancel({
        ...address,
        ...(graceful === undefined ? {} : { gracefulMs: graceful }),
      });
    }
    if (method === 'extendDeadline') {
      if (!exact(payload['totalMsFromAdmission']))
        return invalid(
          'totalMsFromAdmission must be an exact non-negative count.',
        );
      return handlers.io_deadline_extend({
        ...address,
        totalMsFromAdmission: payload['totalMsFromAdmission'],
      });
    }
    if (method === 'wait' || method === 'ready') {
      const timeout = payload['timeoutMs'];
      const version = payload['afterVersion'];
      if (
        (timeout !== undefined && !exact(timeout)) ||
        (version !== undefined && !exact(version))
      )
        return invalid(
          'Wait duration and version must be exact non-negative counts.',
        );
      const current = broker.status(address);
      if (!current.ok) return failure(current.error, descriptor());
      if (method === 'ready') {
        const inactive = () =>
          signal.aborted || cell.completion.aborted || !cell.isActive();
        const reset = () =>
          failure(
            {
              code: 'SESSION_RESET',
              phase: 'admission',
              message: 'The originating execution is no longer active.',
              retryable: false,
            },
            descriptor(),
          );
        const maxWaitMs = Math.min(
          limits.operations.runWaitDefaultMs,
          limits.operations.runWaitMaxMs,
        );
        let status = current.value;
        for (;;) {
          if (inactive()) return reset();
          if (
            status.startedAt === null &&
            status.terminal !== null &&
            status.terminalCause?.kind === 'launch-failure' &&
            status.terminalCause.error.certainty === 'uncertain'
          )
            return failure(status.terminalCause.error, descriptor());
          if (status.startedAt !== null || status.terminal !== null)
            return success(
              { launched: status.startedAt !== null, status },
              descriptor(),
            );
          let interrupt!: () => void;
          const interrupted = new Promise<null>((resolve) => {
            interrupt = () => resolve(null);
          });
          signal.addEventListener('abort', interrupt, { once: true });
          cell.completion.addEventListener('abort', interrupt, { once: true });
          try {
            if (inactive()) return reset();
            const observed = await Promise.race([
              broker.wait({
                ...address,
                maxWaitMs,
                afterVersion: status.version,
              }),
              interrupted,
            ]);
            if (observed === null || inactive()) return reset();
            if (!observed.ok) return failure(observed.error, descriptor());
            status = observed.value.status;
          } finally {
            signal.removeEventListener('abort', interrupt);
            cell.completion.removeEventListener('abort', interrupt);
          }
          // A configuration that disables broker long-polls must still yield.
          if (
            maxWaitMs === 0 &&
            status.startedAt === null &&
            status.terminal === null
          )
            await new Promise<void>((resolve) => setTimeout(resolve, 1));
        }
      }
      if (current.value.terminal !== null)
        return success({ status: current.value, done: true }, descriptor());
      const wait = await broker.wait({
        ...address,
        maxWaitMs: Math.min(
          (timeout as number | undefined) ?? limits.operations.runWaitDefaultMs,
          limits.operations.runWaitMaxMs,
        ),
        ...(version === undefined ? {} : { afterVersion: version as number }),
      });
      if (!wait.ok) return failure(wait.error, descriptor());
      const status = wait.value.status;
      return success({ status, done: status.terminal !== null }, descriptor());
    }
    if (method === 'resize') {
      // Resize addresses only the operation, not a stream; it is dispatched
      // before the stream-required branch under the same cell fence.
      if (signal.aborted || !cell.isActive())
        return failure(
          {
            code: 'SESSION_RESET',
            phase: 'admission',
            message: 'The originating execution ended before resize dispatch.',
            retryable: false,
          },
          descriptor(),
        );
      const cols = payload['cols'];
      const rows = payload['rows'];
      if (!terminalGeometry(cols) || !terminalGeometry(rows))
        return invalid(
          'resize requires exact cols and rows from 1 through 1000.',
        );
      const result = await handlers.io_resize({
        session: cell.session,
        operation,
        cols,
        rows,
      });
      return result.ok
        ? success(result.result, descriptor())
        : failure(result.error, descriptor());
    }
    const stream = payload['stream'];
    if (
      !object(stream) ||
      stream['operationId'] !== operation ||
      !exact(stream['streamNumber']) ||
      (stream['direction'] !== 'in' && stream['direction'] !== 'out')
    )
      return invalid('The stream must belong to the addressed operation.');
    const owned = broker.status(address);
    if (!owned.ok) return failure(owned.error, descriptor());
    const supplied = stream as unknown as StreamRef;
    const match = owned.value.streams.find(
      (item) =>
        item.stream.streamNumber === supplied.streamNumber &&
        item.stream.direction === supplied.direction &&
        item.stream.workerIncarnation === supplied.workerIncarnation &&
        object(supplied.owner) &&
        item.stream.owner.hostId === supplied.owner.hostId &&
        item.stream.owner.brokerInstance === supplied.owner.brokerInstance &&
        item.stream.owner.sessionId === supplied.owner.sessionId &&
        item.stream.owner.generation === supplied.owner.generation,
    );
    if (match === undefined)
      return invalid('The stream identity does not match the owned operation.');
    const selector = {
      operation,
      streamNumber: supplied.streamNumber,
      direction: supplied.direction,
    };
    if (method === 'write') {
      if (
        typeof payload['writeId'] !== 'string' ||
        !offsetInput(payload['offset']) ||
        typeof payload['data'] !== 'string' ||
        payload['encoding'] !== 'base64' ||
        payload['data'].length > Math.ceil(limits.bytes.ioWriteMaxBytes / 3) * 4
      )
        return invalid(
          'write requires a bounded base64 payload, writeId and exact offset.',
        );
      return handlers.io_write({
        session: cell.session,
        selector,
        writeId: payload['writeId'],
        offset: payload['offset'],
        data: payload['data'],
        encoding: 'base64',
      });
    }
    if (method === 'closeStdin') {
      if (!offsetInput(payload['finalOffset']))
        return invalid('finalOffset must be an exact non-negative count.');
      return handlers.io_close_stdin({
        session: cell.session,
        selector,
        finalOffset: payload['finalOffset'],
      });
    }
    if (method === 'readRetained') {
      if (
        !exact(payload['cursor']) ||
        !exact(payload['maxBytes']) ||
        payload['maxBytes'] === 0 ||
        payload['maxBytes'] > limits.bytes.ioReadMaxBytes
      )
        return invalid(
          'The read cursor and bounded maxBytes must be exact counts.',
        );
      const decoder = payload['decoder'];
      if (
        decoder !== 'utf-8' &&
        decoder !== 'utf-8-lossy' &&
        decoder !== 'utf-16le' &&
        decoder !== 'system-codepage' &&
        decoder !== 'bytes'
      )
        return invalid('A supported retained-read decoder is required.');
      const render = payload['render'];
      if (render !== undefined && render !== 'raw' && render !== 'lines')
        return invalid('render must be raw or lines.');
      if (
        payload['gapCursor'] !== undefined &&
        typeof payload['gapCursor'] !== 'string'
      )
        return invalid('gapCursor must be a string.');
      return handlers.io_read({
        session: cell.session,
        selector,
        cursor: payload['cursor'],
        maxBytes: payload['maxBytes'],
        decoder,
        ...(render === undefined ? {} : { render }),
        ...(payload['gapCursor'] === undefined
          ? {}
          : { gapCursor: payload['gapCursor'] as string }),
      });
    }
    return unavailable('This managed I/O method is not implemented.');
  }

  return {
    retryTimestamp: services.admission.retryTimestamp(),
    limits: {
      requestMaxBytes: limits.bytes.ioControlFrameMax,
      replyMaxBytes: limits.managed.resultMaxBytes,
      writeMaxBytes: limits.bytes.ioWriteMaxBytes,
      readMaxBytes: limits.bytes.ioReadMaxBytes,
      pendingMax: Math.min(64, limits.operations.activePerSession),
    },
    dispatch: async (method, payload, signal) => {
      const held = Buffer.byteLength(JSON.stringify(payload ?? null), 'utf8');
      services.meter?.hold(held);
      try {
        return await dispatch(method, payload, signal);
      } catch (cause) {
        return failure(
          {
            code: 'INTERNAL',
            phase: 'running',
            message:
              cause instanceof Error
                ? cause.message
                : 'Managed I/O dispatch failed.',
            retryable: false,
            certainty: 'uncertain',
          },
          descriptor(),
        );
      } finally {
        services.meter?.release(held);
      }
    },
  };
}

/** Bytes held by managed-I/O requests that crossed the kernel bridge. */
export class KernelBridgeMeter {
  private heldBytes = 0;

  hold(bytes: number): void {
    this.heldBytes += bytes;
  }

  release(bytes: number): void {
    this.heldBytes = Math.max(0, this.heldBytes - bytes);
  }

  get held(): number {
    return this.heldBytes;
  }
}
