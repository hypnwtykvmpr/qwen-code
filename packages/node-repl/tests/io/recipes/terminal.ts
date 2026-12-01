/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Materialized from api.md section 9.5, Terminal input, resize, and retained
 * output.
 *
 * This is a development compile fixture. It uses only declared bridge methods
 * and proves no native or hub behavior; the development stub never runs it.
 */

import type { NodeReplBridge } from '../../../src/io/types.js';
import type { RecipeFixtures } from './fixtures.js';

export async function terminalRecipe(
  nodeRepl: NodeReplBridge,
  fixtures: RecipeFixtures,
): Promise<void> {
  const term = await nodeRepl.io.spawn({
    requestId: nodeRepl.io.newRequestId(),
    program: fixtures.fixture('echo-tty'),
    args: [],
    mode: 'terminal',
    terminal: { cols: 80, rows: 24 },
    output: { capture: 'artifact' },
  });
  const ready = await term.ready();
  if (!ready.launched) {
    throw new Error('terminal failed to launch');
  }
  if (term.streams.kind !== 'terminal') {
    throw new Error('expected terminal streams');
  }
  await term.resize({ cols: 120, rows: 40 });
  await term.write({
    stream: term.streams.input,
    writeId: 't1',
    offset: 0,
    bytes: new TextEncoder().encode('hello\r'),
  });
  await term.write({
    stream: term.streams.input,
    writeId: 't2',
    offset: 6,
    bytes: new TextEncoder().encode('exit\r'),
  });

  let snapshot = await term.status();
  let stillRunning = false;
  while (!snapshot.terminal) {
    const next = await term.wait({
      timeoutMs: 1000,
      afterVersion: snapshot.version,
    });
    snapshot = next.status;
    if (!next.done && !snapshot.terminal) {
      stillRunning = true;
      break;
    }
  }
  const seen = await term.readRetained({
    stream: term.streams.output,
    cursor: 0,
    maxBytes: 8192,
    decoder: 'utf-8-lossy',
  });
  if (stillRunning) {
    // Session-owned: keep the handle and poll, or cancel explicitly. No completion is claimed.
  }
  void seen;
}
