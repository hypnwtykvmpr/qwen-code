import type { ManagedIoMethod } from './kernel-io-contract.js';
import type { OperationRegistry } from './operations.js';
import type { PipeEndpointRegistry } from './pipe-registry.js';
import type { DuplexEndpoint } from './pipe-contract.js';
import { closePipeListener, projectPipeClose } from './pipe-results.js';
import { failure, success } from './response.js';
import type { ConsumerMode, LimitSet, ToolResult } from './types.js';

function exact(value: unknown): value is number {
  return Number.isSafeInteger(value) && (value as number) >= 0;
}

function identity(value: unknown): value is string {
  return (
    typeof value === 'string' &&
    value.length > 0 &&
    value.length <= 256 &&
    !value.includes('\0')
  );
}

function object(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

/** JSON-only dispatch; native handles never enter the kernel's realm. */
export function createPipeKernelDispatcher(services: {
  pipes: PipeEndpointRegistry;
  registry: OperationRegistry;
  limits: LimitSet;
}) {
  const { pipes, registry, limits } = services;
  return async function dispatch(
    method: ManagedIoMethod,
    payload: Record<string, unknown>,
    session: string,
  ): Promise<ToolResult<unknown>> {
    const descriptor = () => registry.describe(session);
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
    if (
      payload['deadlineMs'] !== undefined &&
      (!exact(payload['deadlineMs']) || payload['deadlineMs'] === 0)
    )
      return invalid('deadlineMs must be a positive exact count.');
    if (
      payload['drainDeadlineMs'] !== undefined &&
      !exact(payload['drainDeadlineMs'])
    )
      return invalid('drainDeadlineMs must be an exact non-negative count.');
    const deadline = payload['deadlineMs'] as number | undefined;
    const drain = payload['drainDeadlineMs'] as number | undefined;
    if (
      method === 'pipeListen' ||
      method === 'pipeConnect' ||
      method === 'pipeAccept'
    ) {
      if (!identity(payload['requestId']))
        return invalid('A bounded durable requestId is required.');
      const mode = payload['consumerMode'];
      if (mode !== undefined && mode !== 'live' && mode !== 'retained')
        return invalid('consumerMode must be live or retained.');
      const common = {
        session,
        requestId: payload['requestId'],
        waitMs: limits.operations.runWaitDefaultMs,
        ...(deadline === undefined ? {} : { deadlineMs: deadline }),
        ...(mode === undefined ? {} : { consumerMode: mode as ConsumerMode }),
      };
      if (method === 'pipeAccept') {
        if (!identity(payload['listenerId']))
          return invalid('A bounded listener identity is required.');
        return pipes.accept({ ...common, listenerId: payload['listenerId'] });
      }
      const endpoint = payload['endpoint'];
      if (!object(endpoint))
        return invalid('An explicit endpoint kind is required.');
      if (endpoint['kind'] === 'fifo') {
        const direction = endpoint['direction'];
        if (direction !== 'read' && direction !== 'write')
          return invalid('A one-way endpoint needs a read or write direction.');
        if (
          typeof endpoint['path'] !== 'string' ||
          endpoint['path'].length === 0 ||
          endpoint['path'].includes('\0')
        )
          return invalid('A one-way endpoint needs a nonempty path.');
      }
      if (
        endpoint['kind'] !== 'local' &&
        endpoint['kind'] !== 'fifo' &&
        endpoint['kind'] !== 'windows-pipe' &&
        endpoint['kind'] !== 'unix-socket'
      )
        return invalid('The endpoint kind is unsupported.');
      const explicit =
        endpoint['kind'] === 'windows-pipe' ||
        endpoint['kind'] === 'unix-socket';
      if (explicit && endpoint['kind'] !== pipes.hostDuplexKind()) {
        // platforms.md:72: an explicit kind requests exact semantics on this
        // host; a foreign path is never reinterpreted as a local named pipe.
        return failure(
          {
            code: 'ENDPOINT_UNSUPPORTED',
            phase: 'admission',
            message: `the ${endpoint['kind']} endpoint kind is not provided by this host`,
            retryable: false,
            capability: 'io.pipe.local-duplex',
            certainty: 'proved',
          },
          descriptor(),
        );
      }
      const target =
        endpoint['kind'] === 'local' ? endpoint['name'] : endpoint['path'];
      if (
        typeof target !== 'string' ||
        target.length === 0 ||
        target.includes('\0')
      )
        return invalid('The endpoint needs a nonempty name or path.');
      const input = {
        ...common,
        endpoint: endpoint as unknown as DuplexEndpoint,
      };
      return method === 'pipeListen'
        ? pipes.listen(input)
        : pipes.connect(input);
    }
    if (method === 'listenerClose') {
      if (!identity(payload['listenerId']))
        return invalid('A bounded listener identity is required.');
      if (
        payload['closeConnections'] !== undefined &&
        typeof payload['closeConnections'] !== 'boolean'
      )
        return invalid('closeConnections must be boolean.');
      const closed = await closePipeListener(pipes, {
        session,
        listenerId: payload['listenerId'],
        ...(payload['closeConnections'] === undefined
          ? {}
          : { closeConnections: payload['closeConnections'] }),
        ...(drain === undefined ? {} : { drainDeadlineMs: drain }),
      });
      return closed.ok
        ? success(closed.result, descriptor())
        : failure(closed.error, descriptor());
    }
    if (!identity(payload['endpointId']))
      return invalid('A bounded endpoint identity is required.');
    const address = { session, endpointId: payload['endpointId'] };
    let owned = await pipes.status(address);
    if (!owned.ok) return owned;
    if (owned.result.kind !== 'pipe-connection' && method !== 'pipeStatus')
      return invalid('This method requires a pipe connection.');
    if (method === 'pipeStatus') {
      if (owned.result.state === 'opening') {
        await new Promise((resolve) =>
          setTimeout(resolve, limits.operations.runWaitDefaultMs),
        );
        owned = await pipes.status(address);
      }
      return owned;
    }
    if (method === 'pipeClose') {
      const direction = payload['direction'];
      if (direction !== undefined && direction !== 'in' && direction !== 'out')
        return invalid('direction must be in or out.');
      const closed = await pipes.closeConnection({
        ...address,
        ...(direction === undefined ? {} : { direction }),
        ...(drain === undefined ? {} : { drainDeadlineMs: drain }),
      });
      return closed.ok
        ? success(
            projectPipeClose(owned.result, closed.result, direction),
            descriptor(),
          )
        : closed;
    }
    const direction = method === 'pipeReadLive' ? 'out' : 'in';
    const stream = owned.result.streams.find(
      (item) => item.direction === direction,
    );
    if (!stream)
      return failure(
        {
          code: 'ENDPOINT_CLOSED',
          phase: 'lookup',
          message: 'The pipe direction is not open.',
          retryable: false,
        },
        descriptor(),
      );
    if (method === 'pipeShutdown') {
      if (!exact(payload['finalOffset']))
        return invalid('finalOffset must be an exact non-negative count.');
      return failure(
        {
          code: 'CAPABILITY_UNAVAILABLE',
          phase: 'write',
          message: 'Native half-close is not available on this connection.',
          retryable: false,
          capability: 'io.pipe.half-close',
          certainty: 'proved',
        },
        descriptor(),
      );
    }
    if (method === 'pipeReadLive') {
      if (
        !exact(payload['maxBytes']) ||
        payload['maxBytes'] === 0 ||
        payload['maxBytes'] > limits.bytes.ioReadMaxBytes
      )
        return invalid('maxBytes must be a bounded positive exact count.');
      const read = await pipes.readLive({
        ...address,
        streamNumber: stream.streamNumber,
        maxBytes: payload['maxBytes'],
        ...(deadline === undefined ? {} : { deadlineMs: deadline }),
      });
      return read.ok
        ? success(
            {
              data: Buffer.from(read.result.bytes).toString('base64'),
              encoding: 'base64',
              eof: read.result.eof,
              cursor: read.result.cursor,
            },
            descriptor(),
          )
        : read;
    }
    if (method === 'pipeWrite') {
      const data = payload['data'];
      if (
        !identity(payload['writeId']) ||
        !exact(payload['offset']) ||
        typeof data !== 'string' ||
        data.length > Math.ceil(limits.bytes.ioWriteMaxBytes / 3) * 4 ||
        !/^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/.test(
          data,
        )
      )
        return invalid(
          'write requires bounded base64 data, writeId and an exact offset.',
        );
      const bytes = Buffer.from(data, 'base64');
      if (
        bytes.length > limits.bytes.ioWriteMaxBytes ||
        bytes.toString('base64') !== data
      )
        return invalid('The write payload is not canonical bounded base64.');
      return pipes.write({
        ...address,
        streamNumber: stream.streamNumber,
        direction: 'in',
        writeId: payload['writeId'],
        offset: payload['offset'],
        bytes,
      });
    }
    return invalid('Unknown pipe method.');
  };
}
