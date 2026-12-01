/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */
import { z } from 'zod';
import type { DrainController } from './drain-contract.js';
import type { DrainControlRequest } from './drain-control-transport.js';
import {
  DRAIN_TOOL_INPUTS,
  formatDrainResult,
  invokeDrainControl,
} from './drain-tools.js';
import { failure, success } from './response.js';
import { isRequestId } from './validation.js';

const empty = z.object({}).strict();
const lookupInput = z
  .object({ requestId: z.string().max(256).refine(isRequestId) })
  .strict();

/** Local control and MCP invoke the very same controller and input schemas. */
export function createDrainControlDispatcher(input: {
  readonly controller: DrainController;
  readonly resultMaxBytes: number;
  readonly installationId: string;
  readonly brokerInstance: string;
  readonly retryTimestamp: () => number;
}) {
  return async (request: DrainControlRequest) => {
    const invalid = () =>
      formatDrainResult(
        failure({
          code: 'ARGUMENT_INVALID',
          phase: 'drain',
          message: 'Invalid broker control method or arguments.',
          retryable: false,
          certainty: 'proved',
        }),
        input.resultMaxBytes,
        undefined,
        request.id,
      );
    const invoke = (run: Parameters<typeof invokeDrainControl>[0]) =>
      invokeDrainControl(run, input.resultMaxBytes, request.id);
    switch (request.method) {
      case 'capabilities':
        if (!empty.safeParse(request.params).success) return invalid();
        return formatDrainResult(
          success({
            retryTimestamp: input.retryTimestamp(),
            installationId: input.installationId,
            brokerInstance: input.brokerInstance,
          }),
          input.resultMaxBytes,
          undefined,
          request.id,
        );
      case 'io_lookup': {
        const parsed = lookupInput.safeParse(request.params);
        if (!parsed.success) return invalid();
        const drain = input.controller.lookup(parsed.data.requestId);
        return formatDrainResult(
          success(
            drain === null
              ? {
                  lookupKind: 'unknown-or-expired',
                  requestId: parsed.data.requestId,
                }
              : { lookupKind: 'drain', drain },
          ),
          input.resultMaxBytes,
          drain?.drainId,
          request.id,
        );
      }
      case 'drain_begin': {
        const parsed = DRAIN_TOOL_INPUTS.drain_begin.safeParse(request.params);
        return parsed.success
          ? invoke(() => input.controller.begin(parsed.data))
          : invalid();
      }
      case 'drain_status': {
        const parsed = DRAIN_TOOL_INPUTS.drain_status.safeParse(request.params);
        return parsed.success
          ? invoke(() => input.controller.status(parsed.data))
          : invalid();
      }
      case 'drain_abort': {
        const parsed = DRAIN_TOOL_INPUTS.drain_abort.safeParse(request.params);
        return parsed.success
          ? invoke(() => input.controller.abort(parsed.data))
          : invalid();
      }
      case 'drain_finish': {
        const parsed = DRAIN_TOOL_INPUTS.drain_finish.safeParse(request.params);
        return parsed.success
          ? invoke(() => input.controller.finish(parsed.data))
          : invalid();
      }
      case 'drain_resume': {
        const parsed = DRAIN_TOOL_INPUTS.drain_resume.safeParse(request.params);
        return parsed.success
          ? invoke(() => input.controller.resume(parsed.data))
          : invalid();
      }
      default:
        return invalid();
    }
  };
}
