/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Materialized from api.md section 9.7, Post-reset artifact read and export.
 *
 * Artifacts remain readable by receipt after a lost reset without a live
 * session or the old generation. Export copies to a runtime-resolved user sink
 * and leaves the original receipt readable.
 */

import type {
  IoSpec,
  NodeReplBridge,
  PipelineSpec,
} from '../../../src/io/types.js';
import type { RecipeFixtures } from './fixtures.js';
import type { RecoveryScenario } from './lost-inventory.js';
import type { RecipeToolClient } from './tools.js';

export async function postResetArtifactRecipe(
  nodeRepl: NodeReplBridge,
  tools: RecipeToolClient,
  fixtures: RecipeFixtures,
  scenario: RecoveryScenario,
): Promise<void> {
  const spec: PipelineSpec = {
    stages: [{ program: fixtures.fixture('producer'), args: [] }],
    stdin: 'closed',
    completion: 'strict',
    output: { capture: 'artifact', digest: 'sha-256' },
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
  const artifact = run.result.status.streams.find(
    (stream) => stream.artifact !== null,
  )?.artifact;
  if (artifact === undefined || artifact === null) {
    throw new Error('the pipeline produced no artifact receipt');
  }
  if (artifact.origin.kind !== 'operation') {
    throw new Error('the operation artifact used the wrong origin branch');
  }
  if (artifact.digest === null || artifact.digest.algorithm !== 'sha-256') {
    throw new Error('the artifact receipt has no digest');
  }

  scenario.loseResetReply();

  const read = await tools.io_artifact_read({
    receipt: artifact.receiptId,
    cursor: 0,
    maxBytes: 64,
    decoder: 'utf-8-lossy',
  });
  if (!read.ok) throw read.error;
  if (read.result.artifact.receiptId !== artifact.receiptId) {
    throw new Error('the artifact read returned another receipt');
  }
  if (typeof read.result.data !== 'string' || read.result.data.length === 0) {
    throw new Error('post-reset artifact read returned no data');
  }

  const destination = fixtures.fixture('export.bin');
  const exported = await tools.io_artifact_export({
    receipt: artifact.receiptId,
    destination,
    overwrite: false,
    digest: 'sha-256',
  });
  if (!exported.ok) throw exported.error;
  if (exported.result.localPath !== destination) {
    throw new Error('export did not target the runtime-resolved destination');
  }
  if (exported.result.bytes !== artifact.byteRange.end) {
    throw new Error('export byte count disagrees with the receipt range');
  }
  if (
    exported.result.digest === null ||
    exported.result.digest.hex !== artifact.digest.hex
  ) {
    throw new Error('export digest disagrees with the receipt digest');
  }

  // The original receipt remains readable after export.
  const again = await tools.io_artifact_read({
    receipt: artifact.receiptId,
    cursor: 0,
    maxBytes: 64,
    decoder: 'utf-8-lossy',
  });
  if (!again.ok || again.result.data !== read.result.data) {
    throw new Error('export consumed the original artifact');
  }
}
