/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Materialized from api.md section 9.6 (first half), Dropped-reply lookup.
 *
 * A lost start reply is recovered by request ID, a syntactically valid unknown
 * ID yields exactly one successful miss, and a malformed ID keeps its
 * structural error. Nothing here replays the action.
 */

import type {
  IoSpec,
  NodeReplBridge,
  PipelineSpec,
} from '../../../src/io/types.js';
import type { RecipeFixtures } from './fixtures.js';
import type { RecipeToolClient } from './tools.js';

export async function droppedLookupRecipe(
  nodeRepl: NodeReplBridge,
  tools: RecipeToolClient,
  fixtures: RecipeFixtures,
): Promise<void> {
  const spec: PipelineSpec = {
    stages: [{ program: fixtures.fixture('producer'), args: [] }],
    stdin: 'closed',
    completion: 'strict',
    output: { capture: 'artifact' },
  };
  const requestId = nodeRepl.io.newRequestId();
  const runSpec: IoSpec = { kind: 'pipeline', ...spec };
  const run = await tools.io_run({
    session: fixtures.session,
    requestId,
    spec: runSpec,
    waitMs: 200,
  });
  if (!run.ok) throw run.error;

  // The caller did not observe the reply; the retained record is authoritative.
  const recovered = await tools.io_lookup({ requestId });
  if (!recovered.ok) throw recovered.error;
  if (recovered.result.lookupKind !== 'operation') {
    throw new Error('a retained start did not resolve to its operation record');
  }
  if (
    recovered.result.operation.operationId !== run.result.operation.operationId
  ) {
    throw new Error('lookup resolved a different operation');
  }
  if (
    recovered.result.operation.requestId !== requestId ||
    recovered.result.operation.terminal !== 'succeeded'
  ) {
    throw new Error('lookup returned an inconsistent operation record');
  }

  const missId = nodeRepl.io.newRequestId();
  const miss = await tools.io_lookup({ requestId: missId });
  if (!miss.ok) throw miss.error;
  if (miss.result.lookupKind !== 'unknown-or-expired') {
    throw new Error('a missing record must return the missing outcome');
  }
  if (miss.result.requestId !== missId) {
    throw new Error('the missing outcome did not echo its request ID');
  }

  const malformed = await tools.io_lookup({ requestId: 'not-a-request-id' });
  if (malformed.ok || malformed.error.code !== 'ARGUMENT_INVALID') {
    throw new Error('a malformed request ID lost its structural error');
  }
}
