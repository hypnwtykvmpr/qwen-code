/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Materialized from api.md section 9.4, File plus lossless preview tee.
 *
 * This is a development compile fixture. It uses only declared bridge methods
 * and proves no native or hub behavior; the development stub never runs it.
 */

import type { NodeReplBridge } from '../../../src/io/types.js';
import type { RecipeFixtures } from './fixtures.js';

export async function previewTeeRecipe(
  nodeRepl: NodeReplBridge,
  fixtures: RecipeFixtures,
): Promise<void> {
  const op = await nodeRepl.io.spawn({
    requestId: nodeRepl.io.newRequestId(),
    program: fixtures.fixture('producer'),
    args: [],
    mode: 'bytes',
    output: {
      capture: 'auto',
      previewBytes: 8192,
      tee: [
        { sink: 'file', path: fixtures.fixture('full.bin'), overwrite: false },
      ],
      digest: 'sha-256',
      lineTimestamps: 'observed',
    },
  });
  if (op.streams.kind !== 'process' || !op.streams.stdout) {
    throw new Error('expected process stdout');
  }
  const first = await op.readRetained({
    stream: op.streams.stdout,
    cursor: 0,
    maxBytes: 8192,
    decoder: 'utf-8-lossy',
  });
  const snapshot = await op.status();
  const annotated = await op.readRetained({
    stream: op.streams.stdout,
    cursor: 0,
    maxBytes: 8192,
    decoder: 'utf-8-lossy',
    render: 'lines',
  });
  if (typeof annotated.renderedText !== 'string' || annotated.data !== '') {
    throw new Error(
      'a lines render always returns decoded text and an empty data member',
    );
  }
  void first;
  void snapshot;
}
