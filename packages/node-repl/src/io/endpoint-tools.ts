import type { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { z } from 'zod';
import type {
  ManagedOperationBroker,
  OperationRegistry,
} from './operations.js';
import { formatToolResult } from './mcp-response.js';
import { failure, success } from './response.js';
import type { PipeEndpointRegistry } from './pipe-registry.js';
import { projectPipeClose } from './pipe-results.js';
import type { StreamTarget } from './types.js';
import { isStreamTarget } from './validation.js';

/** Endpoint close stays addressable when the owning JavaScript cell is busy. */
export function registerEndpointTools(
  server: McpServer,
  services: {
    broker: ManagedOperationBroker;
    registry: OperationRegistry;
    pipes?: PipeEndpointRegistry;
  },
): void {
  const selector = z.union([
    z
      .object({
        endpointId: z.string().min(1).max(256),
        streamNumber: z.number().int().positive().max(Number.MAX_SAFE_INTEGER),
        direction: z.enum(['in', 'out']),
      })
      .strict(),
    z
      .object({
        operation: z.string().min(1).max(256),
        streamNumber: z.number().int().positive().max(Number.MAX_SAFE_INTEGER),
        direction: z.enum(['in', 'out']),
      })
      .strict(),
  ]);
  server.registerTool(
    'io_stream_close',
    {
      title: 'Close an owned stream',
      description:
        'Close a managed endpoint or terminal direction and observe bounded cleanup independently of the JavaScript kernel. Omitted direction closes the whole terminal pair.',
      inputSchema: {
        session: z.string().min(1),
        target: z.discriminatedUnion('kind', [
          z.object({
            kind: z.literal('endpoint'),
            endpointId: z.string().min(1).max(256),
          }),
          z.object({ kind: z.literal('stream'), selector }),
        ]),
        direction: z.enum(['in', 'out']).optional(),
        drainDeadlineMs: z
          .number()
          .int()
          .nonnegative()
          .max(Number.MAX_SAFE_INTEGER)
          .optional(),
      },
    },
    async (input) => {
      const session = services.registry.describe(input.session);
      const fail = (
        code: 'CAPABILITY_UNAVAILABLE' | 'ARGUMENT_INVALID',
        message: string,
      ) =>
        formatToolResult(
          failure({ code, phase: 'close', message, retryable: false }, session),
        );
      // api.md:806 and ACCEPTANCE BYT-12: the close API takes the shared
      // StreamTarget, and the shared validator is its acceptance contract.
      const target: StreamTarget = input.target;
      if (!isStreamTarget(target))
        return fail(
          'ARGUMENT_INVALID',
          'The close target is neither a stream selector nor an endpoint.',
        );
      if (target.kind === 'stream' && 'operation' in target.selector) {
        if (
          input.direction !== undefined &&
          input.direction !== target.selector.direction
        )
          return fail(
            'ARGUMENT_INVALID',
            'The close direction disagrees with the stream selector.',
          );
        try {
          const result = await services.broker.closeTerminal({
            session: input.session,
            selector: target.selector,
            ...(input.direction === undefined
              ? {}
              : { direction: input.direction }),
            ...(input.drainDeadlineMs === undefined
              ? {}
              : { drainDeadlineMs: input.drainDeadlineMs }),
          });
          const descriptor = services.registry.describe(input.session);
          return formatToolResult(
            result.ok
              ? success(result.value, descriptor)
              : failure(result.error, descriptor),
          );
        } catch (cause) {
          return formatToolResult(
            failure(
              {
                code: 'INTERNAL',
                phase: 'close',
                retryable: false,
                certainty: 'uncertain',
                message:
                  cause instanceof Error
                    ? cause.message
                    : 'Terminal close failed.',
              },
              services.registry.describe(input.session),
            ),
          );
        }
      }
      const endpointId =
        target.kind === 'endpoint'
          ? target.endpointId
          : (target.selector as { endpointId: string }).endpointId;
      const current = services.broker.endpointStatus({
        session: input.session,
        endpointId,
      });
      if (!current.ok) return formatToolResult(failure(current.error, session));
      const selected = target.kind === 'stream' ? target.selector : null;
      if (
        selected !== null &&
        !current.value.streams.some(
          (stream) =>
            stream.streamNumber === selected.streamNumber &&
            stream.direction === selected.direction,
        )
      )
        return fail(
          'ARGUMENT_INVALID',
          'The stream selector does not match this endpoint.',
        );
      if (
        selected !== null &&
        input.direction !== undefined &&
        input.direction !== selected.direction
      )
        return fail(
          'ARGUMENT_INVALID',
          'The close direction disagrees with the stream selector.',
        );
      if (
        input.direction !== undefined &&
        current.value.streams.length > 0 &&
        !current.value.streams.some(
          (stream) => stream.direction === input.direction,
        )
      )
        return fail('ARGUMENT_INVALID', 'The endpoint has no such direction.');
      if (current.value.kind === 'pipe-connection') {
        if (services.pipes === undefined)
          return fail(
            'CAPABILITY_UNAVAILABLE',
            'The pipe registry is not connected.',
          );
        try {
          const result = await services.pipes.closeConnection({
            session: input.session,
            endpointId,
            ...(input.direction === undefined
              ? {}
              : { direction: input.direction }),
            ...(input.drainDeadlineMs === undefined
              ? {}
              : { drainDeadlineMs: input.drainDeadlineMs }),
          });
          return formatToolResult(
            result.ok
              ? success(
                  projectPipeClose(
                    current.value,
                    result.result,
                    input.direction,
                  ),
                  services.registry.describe(input.session),
                )
              : failure(
                  result.error,
                  services.registry.describe(input.session),
                ),
          );
        } catch (cause) {
          return formatToolResult(
            failure(
              {
                code: 'INTERNAL',
                phase: 'close',
                retryable: false,
                certainty: 'uncertain',
                message:
                  cause instanceof Error ? cause.message : 'Pipe close failed.',
              },
              services.registry.describe(input.session),
            ),
          );
        }
      }
      if (current.value.kind === 'pipe-listener')
        return fail(
          'ARGUMENT_INVALID',
          'Use io_listener_close for a listener.',
        );
      const closed = await services.broker.endpointClose({
        session: input.session,
        endpointId,
        ...(input.drainDeadlineMs === undefined
          ? {}
          : { drainDeadlineMs: input.drainDeadlineMs }),
      });
      return formatToolResult(
        closed.ok
          ? success(
              {
                closed: closed.value.closed,
                closedDirections: closed.value.closed
                  ? current.value.streams.map((item) => item.direction)
                  : [],
                disposition: closed.value.disposition,
              },
              session,
            )
          : failure(closed.error, session),
      );
    },
  );
}
