import type { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { z } from 'zod';

import type {
  OperationError,
  PipeListenerCloseResult,
  ToolResult,
} from './types.js';
import type {
  PipeEndpointRegistry,
  PipeSessionRegistry,
} from './pipe-registry.js';
import { failure, responseMetadata, success } from './response.js';
import { formatToolResult } from './mcp-response.js';
import { closePipeListener } from './pipe-results.js';
import {
  EXACT_U64_OVERFLOW,
  isExactU64Overflow,
  parseExactU64Input,
} from './validation.js';

export interface PipeToolServices {
  readonly pipes: PipeEndpointRegistry;
  readonly registry: PipeSessionRegistry;
}

function toolError(
  code: OperationError['code'],
  phase: OperationError['phase'],
  message: string,
  extra: Partial<OperationError> = {},
): OperationError {
  return { code, phase, message, retryable: false, ...extra };
}

const listenerClose = z.object({
  session: z.string().min(1),
  listener: z.string().min(1).max(256),
  closeConnections: z.boolean().optional(),
  drainDeadlineMs: z
    .number()
    .int()
    .nonnegative()
    .max(Number.MAX_SAFE_INTEGER)
    .optional(),
});

const acceptInput = z.object({
  session: z.string().min(1),
  listener: z.string().min(1).max(256),
  requestId: z.string().min(1).max(256),
  deadlineMs: z
    .number()
    .int()
    .positive()
    .max(Number.MAX_SAFE_INTEGER)
    .optional(),
  consumerMode: z.enum(['live', 'retained']).optional(),
});

const shutdownInput = z.object({
  session: z.string().min(1),
  selector: z.object({
    endpointId: z.string().min(1).max(256),
    streamNumber: z.number().int().positive().max(Number.MAX_SAFE_INTEGER),
    direction: z.enum(['in', 'out']),
  }),
  finalOffset: z.union([z.number(), z.string().max(32)]),
});

export interface PipeToolHandlers {
  readonly io_pipe_accept: (
    input: z.infer<typeof acceptInput>,
  ) => Promise<ToolResult<unknown>>;
  readonly io_listener_close: (
    input: z.infer<typeof listenerClose>,
  ) => Promise<ToolResult<PipeListenerCloseResult>>;
  readonly io_stream_shutdown: (
    input: z.infer<typeof shutdownInput>,
  ) => Promise<ToolResult<unknown>>;
}

export function pipeToolHandlers(services: PipeToolServices): PipeToolHandlers {
  const raw: PipeToolHandlers = {
    io_pipe_accept: async (input) => {
      const accepted = await services.pipes.accept({
        session: input.session,
        listenerId: input.listener,
        requestId: input.requestId,
        ...(input.deadlineMs === undefined
          ? {}
          : { deadlineMs: input.deadlineMs }),
        ...(input.consumerMode === undefined
          ? {}
          : { consumerMode: input.consumerMode }),
      });
      if (!accepted.ok) return failure(accepted.error);
      const descriptor = accepted.result;
      if (descriptor.state === 'failed' || descriptor.state === 'closed') {
        return failure(
          descriptor.error ??
            toolError(
              'ENDPOINT_CLOSED',
              'admission',
              'the connection is not available',
              {
                certainty: 'proved',
              },
            ),
        );
      }
      if (descriptor.state !== 'ready' || descriptor.streams.length !== 2) {
        return failure(
          toolError(
            'DEADLINE_EXPIRED',
            'admission',
            `the connection is not accepted yet: requestId ${input.requestId}, endpointId ${descriptor.endpointId}`,
            {
              retryable: true,
              certainty: 'uncertain',
              requestId: input.requestId,
              endpointId: descriptor.endpointId,
            },
          ),
        );
      }
      const readable = descriptor.streams.find(
        (stream) => stream.direction === 'out',
      );
      const writable = descriptor.streams.find(
        (stream) => stream.direction === 'in',
      );
      if (
        readable === undefined ||
        writable === undefined ||
        readable.streamNumber !== writable.streamNumber
      ) {
        return failure(
          toolError(
            'ENDPOINT_BROKEN',
            'launch',
            'the connection identity is inconsistent',
            {
              certainty: 'uncertain',
            },
          ),
        );
      }
      return success({
        requestId: input.requestId,
        endpoint: descriptor,
        listenerId: input.listener,
        streamNumber: readable.streamNumber,
        readable,
        writable,
        peer: null,
      });
    },
    io_listener_close: (input) =>
      closePipeListener(services.pipes, {
        session: input.session,
        listenerId: input.listener,
        ...(input.closeConnections === undefined
          ? {}
          : { closeConnections: input.closeConnections }),
        ...(input.drainDeadlineMs === undefined
          ? {}
          : { drainDeadlineMs: input.drainDeadlineMs }),
      }),
    io_stream_shutdown: async (input) => {
      const finalOffset = parseExactU64Input(input.finalOffset);
      if (finalOffset === null)
        return failure(
          isExactU64Overflow(input.finalOffset)
            ? toolError(
                EXACT_U64_OVERFLOW,
                'write',
                'finalOffset exceeds the exact unsigned 64-bit input range.',
                { dimension: 'finalOffset' },
              )
            : toolError(
                'ARGUMENT_INVALID',
                'write',
                'finalOffset must be a safe exact non-negative count.',
              ),
        );
      if (input.selector.direction !== 'in') {
        return failure(
          toolError(
            'ARGUMENT_INVALID',
            'write',
            'io_stream_shutdown addresses the input direction only',
          ),
        );
      }
      const status = await services.pipes.status({
        session: input.session,
        endpointId: input.selector.endpointId,
      });
      if (!status.ok) return failure(status.error);
      const stream = status.result.streams.find(
        (candidate) =>
          candidate.streamNumber === input.selector.streamNumber &&
          candidate.direction === 'in',
      );
      if (stream === undefined) {
        return failure(
          toolError(
            'ENDPOINT_UNSUPPORTED',
            'write',
            'the selector does not belong to this endpoint',
          ),
        );
      }
      return failure(
        toolError(
          'CAPABILITY_UNAVAILABLE',
          'write',
          'native half-close is not advertised for pipes',
          { capability: 'io.pipe.half-close', certainty: 'proved' },
        ),
      );
    },
  };
  const finish = <T>(
    session: string,
    result: ToolResult<T>,
  ): ToolResult<T> => ({
    ...result,
    response: responseMetadata(services.registry.describe(session)),
  });
  async function observe<T>(
    session: string,
    run: () => Promise<ToolResult<T>>,
  ): Promise<ToolResult<T>> {
    try {
      return finish(session, await run());
    } catch (cause) {
      return finish(
        session,
        failure(
          toolError(
            'INTERNAL',
            'running',
            cause instanceof Error ? cause.message : 'Pipe control failed.',
            { certainty: 'uncertain' },
          ),
        ),
      );
    }
  }
  return {
    io_pipe_accept: (input) =>
      observe(input.session, () => raw['io_pipe_accept'](input)),
    io_listener_close: (input) =>
      observe(input.session, () => raw['io_listener_close'](input)),
    io_stream_shutdown: (input) =>
      observe(input.session, () => raw['io_stream_shutdown'](input)),
  };
}

export function registerPipeTools(
  server: McpServer,
  services: PipeToolServices,
): void {
  const handlers = pipeToolHandlers(services);
  const withSession = <T>(_session: string, result: ToolResult<T>) =>
    formatToolResult(result);

  server.registerTool(
    'io_pipe_accept',
    {
      title: 'Accept a pipe connection',
      description:
        'Accept one connection from an owned pipe listener and return its duplex stream identity.',
      inputSchema: acceptInput.shape,
    },
    async (input) =>
      withSession(input.session, await handlers['io_pipe_accept'](input)),
  );

  server.registerTool(
    'io_listener_close',
    {
      title: 'Close a pipe listener',
      description:
        'Close a listener without closing delivered connections unless requested.',
      inputSchema: listenerClose.shape,
    },
    async (input) =>
      withSession(input.session, await handlers['io_listener_close'](input)),
  );

  server.registerTool(
    'io_stream_shutdown',
    {
      title: 'Shut down a pipe write direction',
      description:
        'Request native half-close support; M1 reports it unsupported with no side effect.',
      inputSchema: shutdownInput.shape,
    },
    async (input) =>
      withSession(input.session, await handlers['io_stream_shutdown'](input)),
  );
}
