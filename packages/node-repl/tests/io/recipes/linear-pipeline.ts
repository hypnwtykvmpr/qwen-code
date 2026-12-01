/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Materialized from api.md section 9.1, Linear byte pipeline.
 *
 * Development compile and run fixture: it uses the declared `io_run` handler
 * shape and canonical result types. It proves no native or hub behavior.
 */

import type {
  IoSpec,
  NodeReplBridge,
  PipelineSpec,
} from '../../../src/io/types.js';
import type { RecipeFixtures } from './fixtures.js';
import type { RecipeToolClient } from './tools.js';

export async function linearPipelineRecipe(
  nodeRepl: NodeReplBridge,
  tools: RecipeToolClient,
  fixtures: RecipeFixtures,
): Promise<void> {
  const spec: PipelineSpec = {
    stages: [
      { program: fixtures.fixture('producer'), args: ['--bytes', '1048576'] },
      { program: fixtures.fixture('transform'), args: [] },
    ],
    stdin: 'closed',
    completion: 'strict',
    output: { capture: 'artifact', digest: 'sha-256' },
  };
  const requestId = nodeRepl.io.newRequestId();
  const runSpec: IoSpec = { kind: 'pipeline', ...spec };
  const reply = await tools.io_run({
    session: fixtures.session,
    requestId,
    spec: runSpec,
    waitMs: 200,
  });
  if (!reply.ok) throw reply.error;
  const { operation, status, output } = reply.result;
  if (operation.requestId !== requestId) {
    throw new Error('pipeline reply named another request');
  }
  if (status.stages.length !== spec.stages.length) {
    throw new Error('pipeline status lost a stage');
  }
  if (status.terminal !== 'succeeded') {
    throw new Error('pipeline did not complete');
  }
  const stdout = status.streams.find(
    (stream) => stream.stream.direction === 'out',
  );
  if (stdout === undefined || stdout.artifact === null) {
    throw new Error('pipeline stdout carried no artifact');
  }
  if (stdout.artifact.origin.kind !== 'operation') {
    throw new Error('operation artifact used the wrong provenance branch');
  }
  if (
    stdout.artifact.origin.operationId !== operation.operationId ||
    stdout.artifact.origin.name !== 'stdout'
  ) {
    throw new Error(
      'operation artifact origin does not match its producing stream',
    );
  }
  if (output === undefined || output.streams.length === 0) {
    throw new Error('pipeline output view is empty');
  }
  if (
    spec.stages[0]?.program !== fixtures.fixture('producer') ||
    spec.stages[1]?.program !== fixtures.fixture('transform')
  ) {
    throw new Error(
      'pipeline stages did not use the runtime-resolved fixture paths',
    );
  }
}
